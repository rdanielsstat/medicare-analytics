"""
scripts/monthly.py: run the monthly AWS batch end to end, from your Mac or
from GitHub Actions (.github/workflows/monthly.yml).

    uv run python scripts/monthly.py all --month 2026-08   # what `make aws-monthly` runs

Subcommands (each also has a make target, see the Makefile):
    preflight  check everything that has broken a run before; changes nothing
    up         tofu apply the ephemeral stack (infra/)
    wait       wait until the EC2 instance has bootstrapped Airflow
    run        trigger the pipeline DAG via the REST API, wait, fetch raw data
    fetch      copy raw parquet from the staging bucket to data/raw/enrollment
    down       fetch, tofu destroy, purge the dashboard bucket, verify
    verify     confirm nothing is left but what infra/persistent keeps
    purge      delete everything in the dashboard bucket except what it keeps
    all        preflight, up, wait, run, and ALWAYS down (even on error/Ctrl-C);
               with --if-new it stops early when the dashboard is up to date
    sync-raw   add raw parquet saved by GitHub Actions runs to data/raw/enrollment
    readme     set the README's "Pipeline last run" line (`all` does this itself
               after a successful run; the workflow then commits it)

Every invocation writes its full output (including all tofu output) to
logs/aws-runs/<timestamp>-<command>[-<month>].log and prints the path at the
end. The screen shows a condensed view; the log file has everything.

Between runs AWS holds only what infra/persistent manages: the dashboard
bucket with the three export CSVs and the OpenTofu state (tfstate/), and the
IAM role GitHub Actions assumes. The local folder data/raw/enrollment is the
master copy of the raw data: this script only ever adds files to it, never
deletes or overwrites them.
"""
from __future__ import annotations

import argparse
import csv
import io
import ipaddress
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from zoneinfo import ZoneInfo
from pathlib import Path

import boto3
import requests

ROOT = Path(__file__).resolve().parent.parent
INFRA = ROOT / "infra"
PERSISTENT = INFRA / "persistent"
TFVARS = INFRA / "terraform.tfvars"
MASTER_DIR = ROOT / "data" / "raw" / "enrollment"

PROJECT = "medicare-analytics"
REGION = "us-east-1"
DEFAULT_DASHBOARD_BUCKET = "medicare-analytics-raw-rdaniels"
EXPORT_KEYS = {
    "exports/mart_enrollment_national/enrollment_national.csv",
    "exports/mart_enrollment_by_state/enrollment_by_state.csv",
    "exports/mart_enrollment_by_county/enrollment_by_county.csv",
}
# The dashboard cannot start without these; the county file is optional (the
# county section waits for it), so a missing one only warns.
REQUIRED_EXPORT_KEYS = {
    "exports/mart_enrollment_national/enrollment_national.csv",
    "exports/mart_enrollment_by_state/enrollment_by_state.csv",
}
# OpenTofu state of both stacks (backend "s3" blocks in infra/ and
# infra/persistent/); kept like the CSVs
STATE_KEYS = {"tfstate/ephemeral.tfstate", "tfstate/persistent.tfstate"}
# OpenTofu's S3 lock (use_lockfile): it writes <state>.tflock to take the lock
# and deletes it to release it. The bucket's versioning is Suspended (it can
# never return to unversioned), so each release leaves a delete marker on the
# lock key. A marker there means "lock released"; purge removes it and the
# bucket's lifecycle rule would too. A lock object that exists means a run
# holds the lock.
LOCK_KEYS = {f"{key}.tflock" for key in STATE_KEYS}
# Persistent IAM from infra/persistent/iam_github.tf; survives every run
PERSISTENT_IAM_ROLES = {"medicare-analytics-github-actions"}
WORKFLOW = "monthly.yml"
PIPELINE_DAG = "medicare_enrollment_pipeline_redshift"
EXPORT_DAG = "medicare_dashboard_export"
LOG_DIR = ROOT / "logs" / "aws-runs"
README = ROOT / "README.md"
README_TZ = ZoneInfo("America/Los_Angeles")  # runners use UTC; the README date is Pacific
README_LINE = re.compile(r"^Pipeline last run: .*$", re.MULTILINE)
CMS_API_URL = "https://data.cms.gov/data-api/v1/dataset/d7fabe1e-d19b-4333-9eff-e80e0643f2fd/data"
MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
TOFU_MINOR = "1.12."
# Paths baked into the image or rendered into the EC2 bootstrap: uncommitted
# or unpushed changes here would not be what runs on EC2.
RUNTIME_PATHS = ["dags", "src", "medicare_dbt", "dbt_profiles", "Dockerfile.airflow",
                 "docker-compose.yml", "requirements-dbt.txt", ".dockerignore"]


# ---------------------------------------------------------------------------
# logging: everything to a file, a condensed view to the screen
# ---------------------------------------------------------------------------
LOG_FILE = None  # open file handle once start_log() has run


class _Tee:
    """sys.stdout/sys.stderr replacement that writes to the screen and the log file."""

    def __init__(self, stream):
        self.stream = stream

    def write(self, text: str) -> int:
        self.stream.write(text)
        self.stream.flush()
        if LOG_FILE:
            LOG_FILE.write(text)
            LOG_FILE.flush()
        return len(text)

    def flush(self) -> None:
        self.stream.flush()

    def isatty(self) -> bool:
        return False


def start_log(command: str, month: str | None) -> Path:
    global LOG_FILE
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    path = LOG_DIR / f"{datetime.now():%Y%m%d-%H%M%S}-{command}{'-' + month if month else ''}.log"
    LOG_FILE = open(path, "a", encoding="utf-8")
    sys.stdout = _Tee(sys.__stdout__)
    sys.stderr = _Tee(sys.__stderr__)
    return path


def log_file_only(text: str) -> None:
    if LOG_FILE:
        LOG_FILE.write(text)
        LOG_FILE.flush()


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def sh(cmd: list[str], cwd: Path = ROOT, check: bool = True, capture: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=cwd, check=check, text=True, capture_output=capture)


# tofu lines worth showing on screen; everything else (the long plan diff)
# goes to the log file only
_TOFU_SCREEN = re.compile(
    r"(Creating\.\.\.|Creation complete|Destroying\.\.\.|Destruction complete|Modifying\.\.\.|"
    r"Modifications complete|Still (creating|destroying)|^Plan:|Apply complete|Destroy complete|"
    r"Error|Warning|^[│╷╵]|No changes)"
)


def tofu(*args: str, cwd: Path = INFRA, capture: bool = True, check: bool = True) -> subprocess.CompletedProcess:
    cmd = ["tofu", f"-chdir={cwd}", *args]
    if capture:
        return sh(cmd, check=check)
    # Stream: full output to the log file, the important lines to the screen
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    try:
        for line in proc.stdout:
            log_file_only(line)
            if _TOFU_SCREEN.search(line):
                sys.__stdout__.write(line)
                sys.__stdout__.flush()
        rc = proc.wait()
    except BaseException:
        proc.wait()  # on Ctrl-C let tofu finish its own graceful stop before we continue
        raise
    if check and rc:
        raise subprocess.CalledProcessError(rc, cmd)
    return subprocess.CompletedProcess(cmd, rc)


def tofu_outputs(cwd: Path = INFRA) -> dict:
    """Outputs of a stack as {name: value}; {} if the stack has no state."""
    res = tofu("output", "-json", cwd=cwd, check=False)
    if res.returncode != 0 or not res.stdout.strip():
        return {}
    return {k: v["value"] for k, v in json.loads(res.stdout).items()}


def tofu_state(cwd: Path = INFRA) -> list[str]:
    res = tofu("state", "list", cwd=cwd, check=False)
    return [line for line in res.stdout.splitlines() if line.strip()] if res.returncode == 0 else []


def read_tfvars() -> dict[str, str]:
    """Minimal parser for `key = "value"` / `key = 123` lines."""
    values = {}
    for line in TFVARS.read_text().splitlines():
        m = re.match(r'\s*([A-Za-z0-9_]+)\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^#\s]+))', line)
        if m:
            values[m.group(1)] = m.group(2) if m.group(2) is not None else m.group(3)
    return values


def dashboard_bucket() -> str:
    return tofu_outputs(PERSISTENT).get("dashboard_bucket_name", DEFAULT_DASHBOARD_BUCKET)


def check_month(month: str) -> str:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month or ""):
        raise SystemExit(f"--month must look like YYYY-MM, got {month!r}")
    return month


def month_label(year: int, month_index: int) -> str:
    return f"{year}-{month_index + 1:02d}"


def cms_latest_month() -> str:
    resp = requests.get(CMS_API_URL, params={"filter[BENE_GEO_LVL]": "National", "size": 1000}, timeout=120)
    resp.raise_for_status()
    pairs = {(int(r["YEAR"]), MONTHS.index(r["MONTH"])) for r in resp.json() if r["MONTH"] in MONTHS}
    return month_label(*max(pairs))


def dashboard_latest_month(bucket: str) -> str | None:
    s3 = boto3.client("s3", region_name=REGION)
    try:
        body = s3.get_object(Bucket=bucket, Key="exports/mart_enrollment_national/enrollment_national.csv")["Body"]
    except s3.exceptions.NoSuchKey:
        return None
    rows = list(csv.DictReader(io.StringIO(body.read().decode())))
    return max(r["report_date"] for r in rows)[:7] if rows else None


def kept(key: str) -> bool:
    """Objects purge must never delete: the CSVs, the state, and a lock that is held."""
    return key in EXPORT_KEYS or key in STATE_KEYS or key in LOCK_KEYS


def master_months() -> list[str]:
    return sorted(p.parent.name for p in MASTER_DIR.glob("*/medicare_monthly_enrollment_*.parquet"))


# ---------------------------------------------------------------------------
# preflight
# ---------------------------------------------------------------------------
def preflight(month: str | None, force: bool = False) -> str:
    """Raise SystemExit listing every problem found. Returns the month to run."""
    problems: list[str] = []
    ok = lambda m: log(f"ok   {m}")  # noqa: E731

    # tools
    ver = sh(["tofu", "version", "-json"], check=False)
    tofu_ver = json.loads(ver.stdout).get("terraform_version", "?") if ver.returncode == 0 else "missing"
    if not tofu_ver.startswith(TOFU_MINOR):
        problems.append(f"OpenTofu {TOFU_MINOR}x required, found {tofu_ver}")
    else:
        ok(f"tofu {tofu_ver}")

    # AWS credentials
    try:
        arn = boto3.client("sts", region_name=REGION).get_caller_identity()["Arn"]
        ok(f"AWS credentials ({arn.split(':')[-1]})")
    except Exception as exc:  # noqa: BLE001
        problems.append(f"AWS credentials not usable: {exc}")

    # tfvars
    tfvars: dict[str, str] = {}
    if not TFVARS.exists():
        problems.append(f"{TFVARS.relative_to(ROOT)} missing (copy terraform.tfvars.example)")
    else:
        tfvars = read_tfvars()
        required = ["redshift_admin_username", "redshift_admin_password", "ssh_public_key_path",
                    "allowed_ssh_cidr", "airflow_admin_password"]
        missing = [k for k in required if not tfvars.get(k)]
        if missing:
            problems.append(f"terraform.tfvars is missing: {', '.join(missing)}")
        obsolete = [k for k in ("s3_raw_bucket_name", "ec2_key_pair_name") if k in tfvars]
        if obsolete:
            problems.append(f"terraform.tfvars has obsolete keys (remove them): {', '.join(obsolete)}")
        pw = tfvars.get("redshift_admin_password", "")
        if pw and not (8 <= len(pw) <= 64 and re.search(r"[A-Z]", pw) and re.search(r"[a-z]", pw)
                       and re.search(r"\d", pw) and not re.search(r"['\"\\/@\s]", pw)):
            problems.append("redshift_admin_password must be 8-64 chars with upper, lower and a digit, "
                            "and no ' \" \\ / @ or spaces")
        apw = tfvars.get("airflow_admin_password", "")
        if apw and (len(apw) < 8 or "'" in apw):
            problems.append("airflow_admin_password must be at least 8 chars with no single quotes")
        key = tfvars.get("ssh_public_key_path")
        if key:
            key_path = Path(key).expanduser()
            if not key_path.exists() or not key_path.read_text().startswith(("ssh-", "ecdsa-")):
                problems.append(f"ssh_public_key_path {key} is not a readable public key "
                                "(derive one with: ssh-keygen -y -f <your.pem> > <your.pub>)")
        cidr = tfvars.get("allowed_ssh_cidr")
        if cidr:
            try:
                my_ip = requests.get("https://checkip.amazonaws.com", timeout=15).text.strip()
                if ipaddress.ip_address(my_ip) not in ipaddress.ip_network(cidr, strict=False):
                    problems.append(f"your current IP {my_ip} is outside allowed_ssh_cidr {cidr}; "
                                    f"set allowed_ssh_cidr = \"{my_ip}/32\"")
                else:
                    ok(f"current IP {my_ip} is inside allowed_ssh_cidr")
            except Exception as exc:  # noqa: BLE001
                problems.append(f"could not check your public IP: {exc}")
        if not missing and not obsolete:
            ok("terraform.tfvars")

    # both stacks read their state from s3://<dashboard bucket>/tfstate/
    for stack in (PERSISTENT, INFRA):
        res = tofu("init", "-input=false", "-no-color", cwd=stack, check=False)
        if res.returncode != 0:
            rel = stack.relative_to(ROOT)
            hint = (f"run `tofu -chdir={rel} init -migrate-state` once to move local state to S3"
                    if "migrate" in res.stdout + res.stderr or "Backend" in res.stdout + res.stderr
                    else (res.stderr or res.stdout).strip()[-400:])
            problems.append(f"tofu init failed in {rel}: {hint}")

    # persistent stack owns the dashboard bucket
    if "aws_s3_bucket.dashboard" not in tofu_state(PERSISTENT):
        problems.append("dashboard bucket is not in the persistent stack's state: "
                        "run `make aws-persistent` once")
    else:
        ok("persistent stack manages the dashboard bucket")

    # clean slate: nothing left over from a previous run
    leftovers = verify(quiet=True)
    if leftovers:
        problems.append("AWS is not clean from the last run (run `make aws-down`):\n      - "
                        + "\n      - ".join(leftovers))
    else:
        ok("AWS is clean (only the dashboard bucket, its CSVs and state, and the GitHub Actions role)")

    # the EC2 instance clones from GitHub, so local code must be pushed
    ref = tfvars.get("git_ref", "main")
    dirty = sh(["git", "status", "--porcelain", "--", *RUNTIME_PATHS]).stdout.rstrip()
    if dirty:
        problems.append("uncommitted changes in files the EC2 instance runs (commit and push first):\n"
                        + "\n".join(f"      {line}" for line in dirty.splitlines()))
    fetched = sh(["git", "fetch", "-q", "origin", ref], check=False)
    if fetched.returncode != 0:
        problems.append(f"could not fetch origin/{ref}: {fetched.stderr.strip()}")
    else:
        head = sh(["git", "rev-parse", "HEAD"]).stdout.strip()
        remote = sh(["git", "rev-parse", "FETCH_HEAD"]).stdout.strip()
        if head != remote:
            problems.append(f"local HEAD {head[:8]} != origin/{ref} {remote[:8]}: "
                            "EC2 would run the GitHub version. Push (or pull) first.")
        elif not dirty:
            ok(f"code on origin/{ref} matches local HEAD {head[:8]}")

    # which month to run
    try:
        cms = cms_latest_month()
        dash = dashboard_latest_month(dashboard_bucket())
        local = master_months()
        log(f"info CMS latest published month: {cms}; dashboard has data through {dash}; "
            f"local master latest: {local[-1] if local else None}")
        if month is None:
            month = cms
        check_month(month)
        if month > cms:
            problems.append(f"--month {month} is not published by CMS yet (latest is {cms})")
        elif month != cms:
            problems.append(f"--month {month} is not the latest CMS month ({cms}); the API only "
                            "serves the latest snapshot, so the data would be labelled wrongly")
        if not force and dash and month <= dash:
            problems.append(f"dashboard already has data through {dash}; nothing new to run "
                            "(pass FORCE=1 to rerun anyway)")
        if not problems:
            ok(f"month to run: {month}")
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        problems.append(f"could not determine months: {exc}")

    if problems:
        raise SystemExit("PREFLIGHT FAILED:\n  - " + "\n  - ".join(problems))
    log("preflight passed")
    return month


# ---------------------------------------------------------------------------
# Airflow REST API v2 (token auth)
# ---------------------------------------------------------------------------
class Airflow:
    """Minimal Airflow 3 REST API client: logs in for a JWT and renews it on 401."""

    def __init__(self, url: str, password: str, user: str = "admin"):
        self.url, self.user, self.password, self.token = url.rstrip("/"), user, password, None

    def _login(self) -> None:
        resp = requests.post(f"{self.url}/auth/token", json={"username": self.user, "password": self.password},
                             timeout=30)
        resp.raise_for_status()
        self.token = resp.json()["access_token"]

    def request(self, method: str, path: str, **kwargs) -> requests.Response:
        for attempt in (1, 2):
            if not self.token:
                self._login()
            resp = requests.request(method, f"{self.url}/api/v2{path}", timeout=60,
                                    headers={"Authorization": f"Bearer {self.token}"}, **kwargs)
            if resp.status_code == 401 and attempt == 1:
                self.token = None
                continue
            return resp
        return resp

    def get(self, path: str, **kwargs) -> dict:
        resp = self.request("GET", path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    def health(self) -> dict:
        return requests.get(f"{self.url}/api/v2/monitor/health", timeout=10).json()

    def task_log(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> list[str]:
        """Task log as plain lines (the v2 endpoint returns structured JSON events)."""
        data = self.get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}",
                        params={"full_content": "true"})
        lines = []
        for event in data.get("content", []):
            if isinstance(event, str):
                lines.append(event)
                continue
            text = str(event.get("event", ""))
            for err in event.get("error_detail") or []:
                text += f"\n  {err.get('exc_type')}: {err.get('exc_value')}"
            lines.append(f"{event.get('level', ''):<7} {text}" if event.get("level") else text)
        return lines


# ---------------------------------------------------------------------------
# up / wait
# ---------------------------------------------------------------------------
def up() -> None:
    log("tofu apply (ephemeral stack)")
    tofu("init", "-input=false", "-no-color", capture=False)
    tofu("apply", "-auto-approve", "-input=false", "-no-color", capture=False)


def console_output(instance_id: str) -> str:
    ec2 = boto3.client("ec2", region_name=REGION)
    try:  # boto3 already base64-decodes Output
        return ec2.get_console_output(InstanceId=instance_id, Latest=True).get("Output", "") or ""
    except Exception:  # noqa: BLE001
        return ""


def wait_ready(timeout_min: int = 30) -> None:
    out = tofu_outputs()
    if not out:
        raise SystemExit("ephemeral stack has no outputs: run `make aws-up` first")
    url, instance = out["airflow_ui_url"], out["ec2_instance_id"]
    api = Airflow(url, out["airflow_admin_password"])
    log(f"waiting for Airflow at {url} (instance {instance}); bootstrap takes ~10 min")
    deadline = time.monotonic() + timeout_min * 60
    while time.monotonic() < deadline:
        try:
            health = api.health()
            ready = all(health[c]["status"] == "healthy" for c in ("metadatabase", "scheduler", "dag_processor"))
            if ready and api.request("GET", f"/dags/{PIPELINE_DAG}").status_code == 200:
                log("Airflow is up and the pipeline DAG is loaded")
                return
        except (requests.RequestException, KeyError, ValueError):
            pass
        if "MEDICARE_BOOTSTRAP_FAILED" in console_output(instance):
            break
        time.sleep(20)
    tail = "\n".join(console_output(instance).splitlines()[-40:])
    raise SystemExit(f"EC2 bootstrap did not finish. Last console output:\n{tail}")


# ---------------------------------------------------------------------------
# run
# ---------------------------------------------------------------------------
def run(month: str, timeout_h: float = 6) -> None:
    out = tofu_outputs()
    url = out["airflow_ui_url"]
    api = Airflow(url, out["airflow_admin_password"])
    runs = f"/dags/{PIPELINE_DAG}/dagRuns"
    run_id = f"monthly__{month}__{datetime.now(UTC):%Y%m%dT%H%M%S}"
    resp = api.request("POST", runs, json={"dag_run_id": run_id, "logical_date": None,
                                           "conf": {"release_month": month}})
    resp.raise_for_status()
    log(f"triggered {PIPELINE_DAG} run {run_id}; watch it at {url}")

    seen: dict[str, str] = {}
    tis: list[dict] = []
    deadline = time.monotonic() + timeout_h * 3600
    state = "queued"
    while time.monotonic() < deadline:
        time.sleep(30)
        try:
            state = api.get(f"{runs}/{run_id}")["state"]
            tis = api.get(f"{runs}/{run_id}/taskInstances")["task_instances"]
        except (requests.RequestException, KeyError, ValueError) as exc:
            log(f"(poll error, retrying: {exc})")
            continue
        for ti in tis:
            if ti["state"] and seen.get(ti["task_id"]) != ti["state"]:
                seen[ti["task_id"]] = ti["state"]
                log(f"  {ti['task_id']}: {ti['state']}")
        if state in ("success", "failed"):
            break
    if state != "success":
        for task, st in seen.items():
            if st == "failed":
                tri = max([1] + [t["try_number"] for t in tis if t["task_id"] == task])
                try:
                    lines = api.task_log(PIPELINE_DAG, run_id, task, tri)
                    log(f"--- last lines of {task} log ---\n" + "\n".join(lines[-40:]))
                except (requests.RequestException, KeyError, ValueError) as exc:
                    log(f"(could not read the {task} log: {exc})")
        if seen.get("export_dashboard") == "failed":
            # That task only triggers and waits for the export DAG; the real
            # error is in the export DAG's own log.
            report_export(api, failed_logs=True)
        raise SystemExit(f"pipeline run {run_id} ended in state {state!r}")
    log("pipeline succeeded")
    report_export(api)

    # Independent check from this machine: the dashboard data really has the new month
    latest = dashboard_latest_month(dashboard_bucket())
    if latest != month:
        raise SystemExit(f"dashboard CSV runs through {latest}, expected {month}: the export did not update it")
    log(f"dashboard CSV now runs through {latest}")
    fetch(strict=True)


def report_export(api: Airflow, failed_logs: bool = False) -> None:
    """Show the export DAG's run (it is triggered by the pipeline's last task).
    With failed_logs, print the end of each failed task's log as well."""
    runs = f"/dags/{EXPORT_DAG}/dagRuns"
    try:
        found = api.get(runs, params={"order_by": "-run_after", "limit": 1})["dag_runs"]
        if not found:
            log(f"{EXPORT_DAG}: no run found")
            return
        run_id, state = found[0]["dag_run_id"], found[0]["state"]
        log(f"{EXPORT_DAG} run {run_id}: {state}")
        for ti in api.get(f"{runs}/{run_id}/taskInstances")["task_instances"]:
            log(f"  {ti['task_id']}: {ti['state']}")
            lines = api.task_log(EXPORT_DAG, run_id, ti["task_id"], max(1, ti["try_number"]))
            for line in lines:
                if "Exported" in line:
                    log("    " + line.split(None, 1)[-1].strip())
            if failed_logs and ti["state"] == "failed":
                log(f"--- last lines of {EXPORT_DAG}.{ti['task_id']} log ---\n" + "\n".join(lines[-40:]))
    except (requests.RequestException, KeyError, ValueError) as exc:
        log(f"(could not read {EXPORT_DAG} details: {exc})")


# ---------------------------------------------------------------------------
# fetch raw data into the local master folder (add-only)
# ---------------------------------------------------------------------------
def fetch(strict: bool = False) -> list[str]:
    """Copy every staged raw parquet missing locally. Never overwrites or deletes."""
    bucket = tofu_outputs().get("staging_bucket_name")
    if not bucket:
        log("fetch: no ephemeral stack, nothing to fetch")
        return []
    s3 = boto3.client("s3", region_name=REGION)
    failures = []
    try:
        objects = s3.list_objects_v2(Bucket=bucket, Prefix="enrollment/").get("Contents", [])
    except s3.exceptions.NoSuchBucket:
        return []
    for obj in objects:
        m = re.fullmatch(r"enrollment/(\d{4}-\d{2})/(medicare_monthly_enrollment_\d{4}-\d{2}\.parquet)", obj["Key"])
        if not m:
            continue
        dest = MASTER_DIR / m.group(1) / m.group(2)
        if dest.exists():
            if dest.stat().st_size == obj["Size"]:
                log(f"fetch: {dest.relative_to(ROOT)} already present")
                continue
            dest = dest.with_name(f"{dest.stem}.fetched-{datetime.now():%Y%m%dT%H%M%S}.parquet")
            log(f"fetch: local copy differs in size; keeping it and saving the new one as {dest.name}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".parquet.part")
        for attempt in range(1, 4):
            try:
                s3.download_file(bucket, obj["Key"], str(tmp))
                tmp.rename(dest)
                log(f"fetch: saved {dest.relative_to(ROOT)} ({obj['Size'] / 1e6:.0f} MB)")
                break
            except Exception as exc:  # noqa: BLE001
                log(f"fetch: attempt {attempt} for {obj['Key']} failed: {exc}")
                tmp.unlink(missing_ok=True)
                time.sleep(5 * attempt)
        else:
            failures.append(obj["Key"])
    if failures and strict:
        raise SystemExit(f"fetch failed for: {failures}")
    return failures


def sync_raw() -> list[str]:
    """Add raw parquet saved by GitHub Actions runs (artifacts named
    raw-enrollment-*) to the master folder. Never overwrites or deletes."""
    import tempfile
    import zipfile

    listing = sh(["gh", "api", "--paginate", "repos/{owner}/{repo}/actions/artifacts?per_page=100",
                  "--jq", '.artifacts[] | select(.name | startswith("raw-enrollment-")) '
                          '| select(.expired | not) | "\\(.id) \\(.name)"'], check=False)
    if listing.returncode != 0:
        raise SystemExit(f"gh could not list artifacts (is gh installed and logged in?): {listing.stderr.strip()}")
    added = []
    for line in listing.stdout.split("\n"):
        if not line.strip():
            continue
        art_id, name = line.split(" ", 1)
        with tempfile.TemporaryDirectory() as tmp:
            zpath = Path(tmp) / "artifact.zip"
            with zpath.open("wb") as fh:
                dl = subprocess.run(["gh", "api", f"repos/{{owner}}/{{repo}}/actions/artifacts/{art_id}/zip"],
                                    cwd=ROOT, stdout=fh, stderr=subprocess.PIPE, text=False)
            if dl.returncode != 0:
                log(f"sync-raw: could not download {name}: {dl.stderr.decode().strip()}")
                continue
            with zipfile.ZipFile(zpath) as zf:
                for member in zf.namelist():
                    m = re.search(r"medicare_monthly_enrollment_(\d{4}-\d{2})\.parquet$", member)
                    if not m:
                        continue
                    dest = MASTER_DIR / m.group(1) / Path(member).name
                    if dest.exists():
                        log(f"sync-raw: {dest.relative_to(ROOT)} already present ({name})")
                        continue
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    part = dest.with_suffix(".parquet.part")
                    with zf.open(member) as src, part.open("wb") as out:
                        shutil.copyfileobj(src, out)
                    part.rename(dest)
                    added.append(m.group(1))
                    log(f"sync-raw: saved {dest.relative_to(ROOT)} from {name}")
    log(f"sync-raw: {len(added)} new month(s) added" + (f": {', '.join(added)}" if added else ""))
    return added


def update_readme(month: str, completed: str | None = None) -> None:
    """Rewrite the README's "Pipeline last run" line, e.g.
    'Pipeline last run: December 14, 2026 (data through August 2026)'."""
    done = datetime.strptime(completed, "%Y-%m-%d") if completed else datetime.now(README_TZ)
    data = datetime.strptime(check_month(month), "%Y-%m")
    line = f"Pipeline last run: {done:%B} {done.day}, {done.year} (data through {data:%B %Y})"
    text = README.read_text()
    if len(README_LINE.findall(text)) != 1:
        raise SystemExit("README.md needs exactly one line starting with 'Pipeline last run:'")
    README.write_text(README_LINE.sub(line, text))
    log(f"README: {line}")


def record_success(month: str) -> None:
    """Update the README and, on GitHub Actions, tell later steps the run succeeded."""
    completed = datetime.now(README_TZ).strftime("%Y-%m-%d")
    update_readme(month, completed)
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a") as fh:
            fh.write(f"month={month}\ncompleted={completed}\n")


def nothing_new() -> bool:
    """True when the dashboard already has CMS's latest month (scheduled runs stop here)."""
    cms, dash = cms_latest_month(), dashboard_latest_month(dashboard_bucket())
    if dash and cms <= dash:
        log(f"CMS latest month is {cms} and the dashboard already has it; nothing to do")
        return True
    log(f"CMS has {cms}; dashboard has {dash}: running")
    return False


# ---------------------------------------------------------------------------
# down / purge / verify
# ---------------------------------------------------------------------------
def purge_dashboard_bucket() -> None:
    """Delete everything in the dashboard bucket except the current CSVs and the tofu state."""
    bucket = dashboard_bucket()
    assert bucket == DEFAULT_DASHBOARD_BUCKET or bucket.startswith(f"{PROJECT}-"), bucket
    s3 = boto3.client("s3", region_name=REGION)
    doomed = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for v in page.get("Versions", []):
            if not (v["IsLatest"] and kept(v["Key"])):
                doomed.append({"Key": v["Key"], "VersionId": v["VersionId"]})
        for d in page.get("DeleteMarkers", []):
            doomed.append({"Key": d["Key"], "VersionId": d["VersionId"]})
    for i in range(0, len(doomed), 1000):
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": doomed[i:i + 1000], "Quiet": True})
        if resp.get("Errors"):
            raise SystemExit(f"purge errors: {resp['Errors'][:5]}")
    log(f"purge: removed {len(doomed)} object versions/delete markers from s3://{bucket}")


_EC2_DESCRIBE = {  # ARN resource type -> (describe call, id parameter, result key)
    "instance": ("describe_instances", "InstanceIds", "Reservations"),
    "volume": ("describe_volumes", "VolumeIds", "Volumes"),
    "vpc": ("describe_vpcs", "VpcIds", "Vpcs"),
    "subnet": ("describe_subnets", "SubnetIds", "Subnets"),
    "security-group": ("describe_security_groups", "GroupIds", "SecurityGroups"),
    "internet-gateway": ("describe_internet_gateways", "InternetGatewayIds", "InternetGateways"),
    "route-table": ("describe_route_tables", "RouteTableIds", "RouteTables"),
    "elastic-ip": ("describe_addresses", "AllocationIds", "Addresses"),
    "key-pair": ("describe_key_pairs", "KeyPairIds", "KeyPairs"),
    "network-interface": ("describe_network_interfaces", "NetworkInterfaceIds", "NetworkInterfaces"),
}


def still_exists(arn: str) -> bool:
    """Ask the owning service whether a resource the tagging API lists is really still there."""
    from botocore.exceptions import ClientError

    parts = arn.split(":", 5)
    service, resource = parts[2], parts[5]
    try:
        if service == "ec2":
            rtype, rid = resource.split("/", 1)
            if rtype not in _EC2_DESCRIBE:
                return True  # unknown type: report it rather than guess
            call, param, key = _EC2_DESCRIBE[rtype]
            found = getattr(boto3.client("ec2", region_name=REGION), call)(**{param: [rid]})[key]
            if rtype == "instance":
                states = [i["State"]["Name"] for r in found for i in r["Instances"]]
                return any(st != "terminated" for st in states)
            return bool(found)
        if service == "s3":
            boto3.client("s3", region_name=REGION).head_bucket(Bucket=resource)
            return True
        if service == "iam" and resource.startswith("role/"):
            boto3.client("iam").get_role(RoleName=resource.split("/")[-1])
            return True
        if service == "redshift-serverless":
            # Listed by UUID; the explicit name-based checks above already cover these
            rs = boto3.client("redshift-serverless", region_name=REGION)
            return any(w["workgroupArn"] == arn for w in rs.list_workgroups()["workgroups"]) or \
                any(n["namespaceArn"] == arn for n in rs.list_namespaces()["namespaces"])
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if "NotFound" in code or code in ("404", "NoSuchBucket", "NoSuchEntity", "InvalidKeyPair.NotFound"):
            return False
        raise
    return True


def verify(quiet: bool = False) -> list[str]:
    """Return a list of everything that should not exist between runs."""
    problems: list[str] = []
    ec2 = boto3.client("ec2", region_name=REGION)
    tag = [{"Name": "tag:Project", "Values": [PROJECT]}]

    if tofu_state(INFRA):
        problems.append(f"ephemeral tofu state is not empty: {tofu_state(INFRA)}")
    for r in ec2.describe_instances(Filters=tag + [{"Name": "instance-state-name",
                                                    "Values": ["pending", "running", "stopping", "stopped"]}]
                                    )["Reservations"]:
        problems += [f"EC2 instance {i['InstanceId']} ({i['State']['Name']})" for i in r["Instances"]]
    problems += [f"Elastic IP {a['PublicIp']}" for a in ec2.describe_addresses(Filters=tag)["Addresses"]]
    problems += [f"EBS volume {v['VolumeId']}" for v in ec2.describe_volumes(Filters=tag)["Volumes"]]
    problems += [f"key pair {k['KeyName']}" for k in ec2.describe_key_pairs()["KeyPairs"]
                 if k["KeyName"].startswith(PROJECT)]
    problems += [f"VPC {v['VpcId']}" for v in ec2.describe_vpcs(Filters=tag)["Vpcs"]]
    problems += [f"security group {g['GroupName']}" for g in ec2.describe_security_groups()["SecurityGroups"]
                 if g["GroupName"].startswith(PROJECT)]

    rs = boto3.client("redshift-serverless", region_name=REGION)
    problems += [f"Redshift workgroup {w['workgroupName']}" for w in rs.list_workgroups()["workgroups"]
                 if w["workgroupName"].startswith(PROJECT)]
    problems += [f"Redshift namespace {n['namespaceName']}" for n in rs.list_namespaces()["namespaces"]
                 if n["namespaceName"].startswith(PROJECT)]
    problems += [f"Redshift snapshot {s['snapshotName']}" for s in rs.list_snapshots().get("snapshots", [])
                 if s.get("namespaceName", "").startswith(PROJECT)]

    iam = boto3.client("iam")
    for page in iam.get_paginator("list_roles").paginate():
        problems += [f"IAM role {r['RoleName']}" for r in page["Roles"]
                     if r["RoleName"].startswith(PROJECT) and r["RoleName"] not in PERSISTENT_IAM_ROLES]
    for page in iam.get_paginator("list_instance_profiles").paginate():
        problems += [f"IAM instance profile {p['InstanceProfileName']}" for p in page["InstanceProfiles"]
                     if p["InstanceProfileName"].startswith(PROJECT)]

    bucket = dashboard_bucket()
    s3 = boto3.client("s3", region_name=REGION)
    problems += [f"S3 bucket {b['Name']}" for b in s3.list_buckets()["Buckets"]
                 if b["Name"].startswith(f"{PROJECT}-") and b["Name"] != bucket]
    status = s3.get_bucket_versioning(Bucket=bucket).get("Status", "Disabled")
    if status == "Enabled":
        problems.append(f"versioning is Enabled on s3://{bucket} (expected Suspended)")
    current, extra, versioned, markers = set(), [], set(), []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for v in page.get("Versions", []):
            versioned.add(v["Key"])
            if v["IsLatest"] and kept(v["Key"]):
                current.add(v["Key"])
            else:
                extra.append(v["Key"])
        markers += page.get("DeleteMarkers", [])
    released = 0
    for d in markers:
        # A released lock: the only thing under a lock key is its delete marker
        if d["Key"] in LOCK_KEYS and d["IsLatest"] and d["Key"] not in versioned:
            released += 1
        else:
            extra.append(d["Key"])
    held = sorted(current & LOCK_KEYS)
    if held:
        problems.append(f"OpenTofu lock held ({', '.join(held)}): another run is in progress "
                        "(check the Actions tab), or one crashed (then: tofu force-unlock)")
    if extra:
        problems.append(f"s3://{bucket} holds {len(extra)} object versions/markers beyond the export CSVs "
                        f"and tofu state, e.g. {sorted(set(extra))[:3]}")
    if released and not quiet:
        log(f"note: {released} released OpenTofu lock marker(s) in s3://{bucket}; the next purge removes them")
    for key in REQUIRED_EXPORT_KEYS - current:
        problems.append(f"s3://{bucket}/{key} is MISSING: the dashboard will break")
    if not quiet:
        for key in EXPORT_KEYS - REQUIRED_EXPORT_KEYS - current:
            log(f"note: s3://{bucket}/{key} is not there yet; the next run creates it")

    # catch-all: anything else still tagged with the project. The tagging API
    # keeps listing deleted resources for up to an hour, so each hit is checked
    # against the service itself before it counts.
    tagging = boto3.client("resourcegroupstaggingapi", region_name=REGION)
    for page in tagging.get_paginator("get_resources").paginate(TagFilters=[{"Key": "Project", "Values": [PROJECT]}]):
        for res in page["ResourceTagMappingList"]:
            arn = res["ResourceARN"]
            persistent = any(t["Key"] == "Lifecycle" and t["Value"] == "persistent" for t in res.get("Tags", []))
            if persistent or arn == f"arn:aws:s3:::{bucket}" or any(arn.split("/")[-1] in p for p in problems):
                continue
            if still_exists(arn):
                problems.append(f"tagged resource {arn}")

    if not quiet:
        if problems:
            log("VERIFY FAILED, still present:\n  - " + "\n  - ".join(problems))
        else:
            csvs = len(current & EXPORT_KEYS)
            log(f"verify: clean. Only s3://{bucket} ({csvs} export CSVs and the tofu state) "
                "and the GitHub Actions role remain.")
    return problems


def down(force: bool = False) -> None:
    """Fetch raw data, destroy the ephemeral stack, purge the bucket, verify."""
    failures = fetch()
    if failures and not force:
        raise SystemExit(f"NOT destroying: could not copy {failures} to {MASTER_DIR}. "
                         "Fix and rerun `make aws-down`, or `make aws-down DESTROY_ANYWAY=1` to destroy anyway.")
    log("tofu destroy (ephemeral stack)")
    tofu("init", "-input=false", "-no-color", capture=False)
    for attempt in (1, 2):
        res = tofu("destroy", "-auto-approve", "-input=false", "-no-color", capture=False, check=False)
        if res.returncode == 0:
            break
        log(f"tofu destroy attempt {attempt} failed; retrying")
        time.sleep(30)
    else:
        raise SystemExit("tofu destroy failed twice: run `make aws-down` again and read the error")
    purge_dashboard_bucket()
    for _ in range(6):  # tagging API lags deletes by a minute or two
        problems = verify(quiet=True)
        if not problems:
            break
        time.sleep(30)
    if verify():
        raise SystemExit("teardown incomplete; see the list above")


# ---------------------------------------------------------------------------
# entry point
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["preflight", "up", "wait", "run", "fetch", "down", "verify",
                                            "purge", "all", "sync-raw", "readme"])
    parser.add_argument("--month", help="release month YYYY-MM (default: latest published by CMS)")
    parser.add_argument("--completed", help="readme: run completion date YYYY-MM-DD (default: today)")
    parser.add_argument("--force", action="store_true",
                        help="preflight/all: allow rerunning a month the dashboard already has")
    parser.add_argument("--if-new", action="store_true",
                        help="all: exit quietly (success) when the dashboard already has the latest CMS month")
    parser.add_argument("--destroy-even-if-fetch-fails", action="store_true",
                        help="down/all: destroy even if the raw parquet could not be saved locally")
    args = parser.parse_args()

    # Make SIGTERM/SIGHUP behave like Ctrl-C so `all` still tears down
    def _interrupt(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")
    signal.signal(signal.SIGTERM, _interrupt)
    signal.signal(signal.SIGHUP, _interrupt)

    cmd = args.command
    log_path = start_log(cmd, args.month)
    log(f"log file: {log_path.relative_to(ROOT)}")
    try:
        dispatch(cmd, args)
    except SystemExit as exc:
        if exc.code not in (0, None):
            if not isinstance(exc.code, int):
                print(exc.code, file=sys.stderr)
            log(f"FAILED. Full log: {log_path}")
            raise SystemExit(1) from None
        log(f"Full log: {log_path}")
    except BaseException:
        import traceback
        traceback.print_exc()
        log(f"FAILED. Full log: {log_path}")
        raise SystemExit(1) from None
    else:
        log(f"Full log: {log_path}")


def dispatch(cmd: str, args: argparse.Namespace) -> None:
    if cmd == "preflight":
        preflight(args.month, args.force)
    elif cmd == "up":
        up()
    elif cmd == "wait":
        wait_ready()
    elif cmd == "run":
        run(check_month(args.month))
    elif cmd == "fetch":
        fetch(strict=True)
    elif cmd == "purge":
        purge_dashboard_bucket()
    elif cmd == "verify":
        if verify():
            raise SystemExit("verify found leftovers")
    elif cmd == "down":
        down(args.destroy_even_if_fetch_fails)
    elif cmd == "sync-raw":
        sync_raw()
    elif cmd == "readme":
        update_readme(args.month or dashboard_latest_month(dashboard_bucket()), args.completed)
    elif cmd == "all":
        if args.if_new and not args.force and nothing_new():
            return
        month = preflight(args.month, args.force)
        try:
            up()
            wait_ready()
            run(month)
            log(f"run for {month} complete; tearing down")
        finally:
            # No exceptions: whatever happened above, tear everything down.
            down(args.destroy_even_if_fetch_fails)
        # Only reached when the run and the teardown both succeeded
        record_success(month)
        log("ALL DONE: dashboard updated, raw data saved locally, AWS torn down and verified")


if __name__ == "__main__":
    main()
