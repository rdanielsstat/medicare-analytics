"""
scripts/monthly.py: run the monthly AWS batch end to end from your Mac.

    uv run python scripts/monthly.py all --month 2026-08   # what `make aws-monthly` runs

Subcommands (each also has a make target, see the Makefile):
    preflight  check everything that has broken a run before; changes nothing
    up         tofu apply the ephemeral stack (infra/)
    wait       wait until the EC2 instance has bootstrapped Airflow
    run        trigger the pipeline DAG via the REST API, wait, fetch raw data
    fetch      copy raw parquet from the staging bucket to data/raw/enrollment
    down       fetch, tofu destroy, purge the dashboard bucket, verify
    verify     confirm nothing but the dashboard bucket and its 2 CSVs exists
    all        preflight, up, wait, run, and ALWAYS down (even on error/Ctrl-C)

The dashboard bucket (infra/persistent) is the only AWS resource that survives
a run, and it may contain only the two export CSVs. The local folder
data/raw/enrollment is the master copy of the raw data: this script only ever
adds files to it, never deletes or overwrites them.
"""
from __future__ import annotations

import argparse
import csv
import io
import ipaddress
import json
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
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
}
PIPELINE_DAG = "medicare_enrollment_pipeline_redshift"
CMS_API_URL = "https://data.cms.gov/data-api/v1/dataset/d7fabe1e-d19b-4333-9eff-e80e0643f2fd/data"
MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
TOFU_MINOR = "1.12."
# Paths baked into the image or rendered into the EC2 bootstrap: uncommitted
# or unpushed changes here would not be what runs on EC2.
RUNTIME_PATHS = ["dags", "src", "medicare_dbt", "dbt_profiles", "Dockerfile.airflow",
                 "docker-compose.yml", "requirements-dbt.txt", ".dockerignore"]


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def sh(cmd: list[str], cwd: Path = ROOT, check: bool = True, capture: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=cwd, check=check, text=True, capture_output=capture)


def tofu(*args: str, cwd: Path = INFRA, capture: bool = True, check: bool = True) -> subprocess.CompletedProcess:
    return sh(["tofu", f"-chdir={cwd}", *args], capture=capture, check=check)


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
        ok("AWS is clean (only the dashboard bucket and its 2 CSVs)")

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
# up / wait
# ---------------------------------------------------------------------------
def up() -> None:
    log("tofu apply (ephemeral stack)")
    tofu("init", "-input=false", capture=False)
    tofu("apply", "-auto-approve", "-input=false", capture=False)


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
    url, pw, instance = out["airflow_ui_url"], out["airflow_admin_password"], out["ec2_instance_id"]
    log(f"waiting for Airflow at {url} (instance {instance}); bootstrap takes ~10 min")
    deadline = time.monotonic() + timeout_min * 60
    while time.monotonic() < deadline:
        try:
            health = requests.get(f"{url}/health", timeout=10).json()
            dag = requests.get(f"{url}/api/v1/dags/{PIPELINE_DAG}", auth=("admin", pw), timeout=10)
            if (health["metadatabase"]["status"] == "healthy"
                    and health["scheduler"]["status"] == "healthy" and dag.status_code == 200):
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
    url, auth = out["airflow_ui_url"], ("admin", out["airflow_admin_password"])
    api = f"{url}/api/v1/dags/{PIPELINE_DAG}/dagRuns"
    run_id = f"monthly__{month}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    resp = requests.post(api, auth=auth, timeout=30,
                         json={"dag_run_id": run_id, "conf": {"release_month": month}})
    resp.raise_for_status()
    log(f"triggered {PIPELINE_DAG} run {run_id}; watch it at {url}")

    seen: dict[str, str] = {}
    tis: list[dict] = []
    deadline = time.monotonic() + timeout_h * 3600
    state = "queued"
    while time.monotonic() < deadline:
        time.sleep(30)
        try:
            state = requests.get(f"{api}/{run_id}", auth=auth, timeout=30).json()["state"]
            tis = requests.get(f"{api}/{run_id}/taskInstances", auth=auth, timeout=30).json()["task_instances"]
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
            if st in ("failed", "upstream_failed"):
                tri = max([1] + [t["try_number"] for t in tis if t["task_id"] == task])
                logs = requests.get(f"{api}/{run_id}/taskInstances/{task}/logs/{tri}", auth=auth, timeout=60,
                                    headers={"Accept": "text/plain"})
                log(f"--- last lines of {task} log ---\n" + "\n".join(logs.text.splitlines()[-40:]))
        raise SystemExit(f"pipeline run {run_id} ended in state {state!r}")
    log("pipeline succeeded")
    fetch(strict=True)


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


# ---------------------------------------------------------------------------
# down / purge / verify
# ---------------------------------------------------------------------------
def purge_dashboard_bucket() -> None:
    """Delete everything in the dashboard bucket except the current 2 CSVs."""
    bucket = dashboard_bucket()
    assert bucket == DEFAULT_DASHBOARD_BUCKET or bucket.startswith(f"{PROJECT}-"), bucket
    s3 = boto3.client("s3", region_name=REGION)
    doomed = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for v in page.get("Versions", []):
            if not (v["IsLatest"] and v["Key"] in EXPORT_KEYS):
                doomed.append({"Key": v["Key"], "VersionId": v["VersionId"]})
        for d in page.get("DeleteMarkers", []):
            doomed.append({"Key": d["Key"], "VersionId": d["VersionId"]})
    for i in range(0, len(doomed), 1000):
        resp = s3.delete_objects(Bucket=bucket, Delete={"Objects": doomed[i:i + 1000], "Quiet": True})
        if resp.get("Errors"):
            raise SystemExit(f"purge errors: {resp['Errors'][:5]}")
    log(f"purge: removed {len(doomed)} object versions/delete markers from s3://{bucket}")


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
        problems += [f"IAM role {r['RoleName']}" for r in page["Roles"] if r["RoleName"].startswith(PROJECT)]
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
    current, extra = set(), 0
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for v in page.get("Versions", []):
            if v["IsLatest"] and v["Key"] in EXPORT_KEYS:
                current.add(v["Key"])
            else:
                extra += 1
        extra += len(page.get("DeleteMarkers", []))
    if extra:
        problems.append(f"s3://{bucket} holds {extra} object versions/markers beyond the 2 export CSVs")
    for key in EXPORT_KEYS - current:
        problems.append(f"s3://{bucket}/{key} is MISSING: the dashboard will break")

    # catch-all: anything else still tagged with the project
    tagging = boto3.client("resourcegroupstaggingapi", region_name=REGION)
    for page in tagging.get_paginator("get_resources").paginate(TagFilters=[{"Key": "Project", "Values": [PROJECT]}]):
        for res in page["ResourceTagMappingList"]:
            arn = res["ResourceARN"]
            if arn != f"arn:aws:s3:::{bucket}" and not any(arn.split("/")[-1] in p for p in problems):
                problems.append(f"tagged resource {arn}")

    if not quiet:
        if problems:
            log("VERIFY FAILED, still present:\n  - " + "\n  - ".join(problems))
        else:
            log(f"verify: clean. Only s3://{bucket} with {len(current)} export CSVs remains.")
    return problems


def down(force: bool = False) -> None:
    """Fetch raw data, destroy the ephemeral stack, purge the bucket, verify."""
    failures = fetch()
    if failures and not force:
        raise SystemExit(f"NOT destroying: could not copy {failures} to {MASTER_DIR}. "
                         "Fix and rerun `make aws-down`, or `make aws-down DESTROY_ANYWAY=1` to destroy anyway.")
    log("tofu destroy (ephemeral stack)")
    tofu("init", "-input=false", capture=False)
    for attempt in (1, 2):
        res = tofu("destroy", "-auto-approve", "-input=false", capture=False, check=False)
        if res.returncode == 0:
            break
        log(f"tofu destroy attempt {attempt} failed; retrying")
        time.sleep(30)
    else:
        raise SystemExit("tofu destroy failed twice: run `make aws-down` again and read the error")
    purge_dashboard_bucket()
    for attempt in range(6):  # tagging API lags deletes by a minute or two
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
                                            "purge", "all"])
    parser.add_argument("--month", help="release month YYYY-MM (default: latest published by CMS)")
    parser.add_argument("--force", action="store_true",
                        help="preflight/all: allow rerunning a month the dashboard already has")
    parser.add_argument("--destroy-even-if-fetch-fails", action="store_true",
                        help="down/all: destroy even if the raw parquet could not be saved locally")
    args = parser.parse_args()

    # Make SIGTERM/SIGHUP behave like Ctrl-C so `all` still tears down
    def _interrupt(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")
    signal.signal(signal.SIGTERM, _interrupt)
    signal.signal(signal.SIGHUP, _interrupt)

    cmd = args.command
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
        sys.exit(1 if verify() else 0)
    elif cmd == "down":
        down(args.destroy_even_if_fetch_fails)
    elif cmd == "all":
        month = preflight(args.month, args.force)
        try:
            up()
            wait_ready()
            run(month)
            log(f"run for {month} complete; tearing down")
        finally:
            # No exceptions: whatever happened above, tear everything down.
            down(args.destroy_even_if_fetch_fails)
        log("ALL DONE: dashboard updated, raw data saved locally, AWS torn down and verified")


if __name__ == "__main__":
    main()
