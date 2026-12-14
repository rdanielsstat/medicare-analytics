"""
src/ingestion/cms_enrollment.py

Shared code for the CMS Medicare Monthly Enrollment dataset, used by both
pipeline DAGs (local Postgres and AWS Redshift), CI and the command line:

    download_parquet()   fetch the full dataset from the CMS API into one parquet file
    validate_parquet()   check row count, exact column order and the latest month
    table_ddl()          CREATE TABLE statement for Postgres or Redshift
    load_postgres()      full reload of a parquet file into Postgres with COPY

Dataset:          https://data.cms.gov/summary-statistics-on-beneficiary-enrollment/medicare-and-medicaid-reports/medicare-monthly-enrollment
Data dictionary:  https://data.cms.gov/resources/medicare-monthly-enrollment-data-dictionary

Command line (from the repository root):
    uv run python -m src.ingestion.cms_enrollment latest
    uv run python -m src.ingestion.cms_enrollment download --release-month 2026-08
    uv run python -m src.ingestion.cms_enrollment validate --release-month 2026-08
"""
from __future__ import annotations

import argparse
import io
import json
import logging
import os
from pathlib import Path

import pandas as pd
import requests

logger = logging.getLogger(__name__)

API_URL = "https://data.cms.gov/data-api/v1/dataset/d7fabe1e-d19b-4333-9eff-e80e0643f2fd/data"
NUMERIC_COLS = [
    "TOT_BENES",
    "ORGNL_MDCR_BENES",
    "MA_AND_OTH_BENES",
    "AGED_TOT_BENES",
    "AGED_ESRD_BENES",
    "AGED_NO_ESRD_BENES",
    "DSBLD_TOT_BENES",
    "DSBLD_ESRD_AND_ESRD_ONLY_BENES",
    "DSBLD_NO_ESRD_BENES",
    "MALE_TOT_BENES",
    "FEMALE_TOT_BENES",
    "WHITE_TOT_BENES",
    "BLACK_TOT_BENES",
    "API_TOT_BENES",
    "HSPNC_TOT_BENES",
    "NATIND_TOT_BENES",
    "OTHR_TOT_BENES",
    "AGE_LT_25_BENES",
    "AGE_25_TO_44_BENES",
    "AGE_45_TO_64_BENES",
    "AGE_65_TO_69_BENES",
    "AGE_70_TO_74_BENES",
    "AGE_75_TO_79_BENES",
    "AGE_80_TO_84_BENES",
    "AGE_85_TO_89_BENES",
    "AGE_90_TO_94_BENES",
    "AGE_GT_94_BENES",
    "DUAL_TOT_BENES",
    "FULL_DUAL_TOT_BENES",
    "PART_DUAL_TOT_BENES",
    "NODUAL_TOT_BENES",
    "QMB_ONLY_BENES",
    "QMB_PLUS_BENES",
    "SLMB_ONLY_BENES",
    "SLMB_PLUS_BENES",
    "QDWI_QI_BENES",
    "OTHR_FULL_DUAL_MDCD_BENES",
    "A_B_TOT_BENES",
    "A_B_ORGNL_MDCR_BENES",
    "A_B_MA_AND_OTH_BENES",
    "A_TOT_BENES",
    "A_ORGNL_MDCR_BENES",
    "A_MA_AND_OTH_BENES",
    "B_TOT_BENES",
    "B_ORGNL_MDCR_BENES",
    "B_MA_AND_OTH_BENES",
    "PRSCRPTN_DRUG_TOT_BENES",
    "PRSCRPTN_DRUG_PDP_BENES",
    "PRSCRPTN_DRUG_MAPD_BENES",
    "PRSCRPTN_DRUG_DEEMED_ELIGIBLE_FULL_LIS_BENES",
    "PRSCRPTN_DRUG_FULL_LIS_BENES",
    "PRSCRPTN_DRUG_PARTIAL_LIS_BENES",
    "PRSCRPTN_DRUG_NO_LIS_BENES",
]

# Text columns and their Redshift widths, in the order CMS publishes them
TEXT_COL_TYPES = {
    "YEAR": "VARCHAR(10)",
    "MONTH": "VARCHAR(10)",
    "BENE_GEO_LVL": "VARCHAR(50)",
    "BENE_STATE_ABRVTN": "VARCHAR(2)",
    "BENE_STATE_DESC": "VARCHAR(100)",
    "BENE_COUNTY_DESC": "VARCHAR(100)",
    "BENE_FIPS_CD": "VARCHAR(5)",
}

# The single source of truth for column order. Redshift COPY from parquet maps
# columns by POSITION, not name, so the parquet file and the table DDL must
# both follow this list exactly. download_parquet() writes it in this order and
# validate_parquet() fails if anything differs.
EXPECTED_COLUMNS = list(TEXT_COL_TYPES) + NUMERIC_COLS

MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]

DEFAULT_DATA_DIR = Path("data/raw/enrollment")
MIN_EXPECTED_ROWS = 100_000


# -----------------------------
# Download
# -----------------------------
def download_parquet(
    release_month: str,
    data_dir: Path | str = DEFAULT_DATA_DIR,
    force: bool = False,
    page_size: int = 1000,
    workers: int = 4,
) -> Path:
    """Fetch the full dataset from the CMS API and save it as
    <data_dir>/<release_month>/medicare_monthly_enrollment_<release_month>.parquet.

    Pages are fetched by several worker threads at once and appended in order
    to a .jsonl checkpoint, so a retried task resumes where the last attempt
    stopped instead of starting over. Conversion to parquet is done in chunks
    to keep memory use flat. Returns the parquet path; an existing file is
    reused unless force=True.
    """
    import time
    from concurrent.futures import ThreadPoolExecutor

    import pyarrow as pa
    import pyarrow.parquet as pq
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry


    out_dir = Path(data_dir) / release_month
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"medicare_monthly_enrollment_{release_month}.parquet"
    partial_path = out_dir / f"medicare_monthly_enrollment_{release_month}.jsonl"

    if out_path.exists() and not force:
        logger.info("File already exists at %s, skipping download.", out_path)
        return out_path

    if force and partial_path.exists():
        partial_path.unlink()

    # Resume from checkpoint without loading the file into memory
    start_offset = 0
    if partial_path.exists():
        with open(partial_path, "rb+") as f:
            size = f.seek(0, os.SEEK_END)
            if size:
                f.seek(size - 1)
                if f.read(1) != b"\n":
                    # Drop a trailing half-written line: cut after the last newline
                    keep = 0
                    pos = size
                    block = 1 << 20
                    while pos > 0:
                        begin = max(0, pos - block)
                        f.seek(begin)
                        idx = f.read(pos - begin).rfind(b"\n")
                        if idx != -1:
                            keep = begin + idx + 1
                            break
                        pos = begin
                    f.truncate(keep)
        with open(partial_path, "rb") as f:
            start_offset = sum(1 for _ in f)
        logger.info("Resuming from offset %d", start_offset)

    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=["GET"],
    )
    session.mount("https://", HTTPAdapter(max_retries=retry, pool_maxsize=workers))

    def fetch_page(page_offset: int) -> list:
        response = session.get(
            API_URL,
            params={"offset": page_offset, "size": page_size},
            timeout=(10, 180),  # connect, read
        )
        response.raise_for_status()
        return response.json()

    started = time.monotonic()
    fetched = 0
    pages = 0
    short_page_seen = False
    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        with open(partial_path, "a") as f:
            pending = {}  # offset -> future, always `workers` requests in flight
            next_submit = start_offset
            next_write = start_offset
            while True:
                while len(pending) < workers:
                    pending[next_submit] = pool.submit(fetch_page, next_submit)
                    next_submit += page_size

                # Block on the oldest page so rows are always written in order
                page = pending.pop(next_write).result()

                if not page:
                    break
                if short_page_seen:
                    raise RuntimeError(
                        "API returned a short page before the end of the data. "
                        "Retry with a smaller page_size."
                    )
                if len(page) < page_size:
                    short_page_seen = True  # fine if the next page is empty

                for row in page:
                    f.write(json.dumps(row) + "\n")
                f.flush()
                fetched += len(page)
                next_write += page_size
                pages += 1
                if pages % 25 == 0:
                    elapsed = time.monotonic() - started
                    logger.info(
                        "Fetched %d rows total (%.0f rows/min this run)",
                        start_offset + fetched,
                        fetched / elapsed * 60,
                    )
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    # Convert in chunks so memory use stays flat regardless of row count.
    # dtype=False keeps values as strings (preserves leading zeros in FIPS codes).
    tmp_path = out_path.with_suffix(".parquet.tmp")
    writer = None
    schema = None
    total_rows = 0
    try:
        reader = pd.read_json(
            partial_path, lines=True, chunksize=50_000, dtype=False, convert_dates=False
        )
        for chunk in reader:
            if writer is None:
                # Fail on schema drift instead of loading shifted columns
                missing = sorted(set(EXPECTED_COLUMNS) - set(chunk.columns))
                extra = sorted(set(chunk.columns) - set(EXPECTED_COLUMNS))
                if missing or extra:
                    raise ValueError(
                        f"CMS API columns changed. Missing: {missing}. Unexpected: {extra}. "
                        "Update EXPECTED_COLUMNS, the Redshift table and dbt models together."
                    )
            chunk = chunk.reindex(columns=EXPECTED_COLUMNS)
            numeric = NUMERIC_COLS
            text = list(TEXT_COL_TYPES)
            chunk[numeric] = chunk[numeric].apply(pd.to_numeric, errors="coerce")
            chunk[text] = chunk[text].astype("string")

            table = pa.Table.from_pandas(chunk, preserve_index=False)
            if writer is None:
                schema = table.schema
                writer = pq.ParquetWriter(tmp_path, schema, compression="snappy")
            else:
                table = table.cast(schema)
            writer.write_table(table)
            total_rows += len(chunk)
    finally:
        if writer is not None:
            writer.close()

    # Rename only after a complete write, so a crash never leaves a partial
    # parquet that the "already exists" check would mistake for a good one.
    os.replace(tmp_path, out_path)
    partial_path.unlink()
    logger.info("Saved %d rows to %s", total_rows, out_path)
    return out_path


# -----------------------------
# Validation
# -----------------------------
def latest_national_month(parquet_path: Path | str) -> str:
    """Latest month (YYYY-MM) that has a national monthly row in the file."""
    import pyarrow.parquet as pq

    t = pq.read_table(parquet_path, columns=["YEAR", "MONTH", "BENE_GEO_LVL"])
    months = {
        (int(y), MONTH_NAMES.index(m) + 1)
        for y, m, g in zip(t["YEAR"].to_pylist(), t["MONTH"].to_pylist(), t["BENE_GEO_LVL"].to_pylist(), strict=True)
        if g == "National" and m in MONTH_NAMES
    }
    year, month = max(months)
    return f"{year}-{month:02d}"


def validate_parquet(parquet_path: Path | str, release_month: str) -> dict:
    """Check the parquet before loading: row count, exact column order, and that
    the data really is the release_month it is labelled with. Raises ValueError."""
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(parquet_path)

    n_rows = pf.metadata.num_rows
    if n_rows < MIN_EXPECTED_ROWS:
        raise ValueError(
            f"Row count too low: {n_rows:,}, expected at least {MIN_EXPECTED_ROWS:,}. "
            "Possible incomplete download."
        )

    # COPY maps by position: the file must match EXPECTED_COLUMNS exactly
    actual = pf.schema_arrow.names
    if actual != EXPECTED_COLUMNS:
        diffs = [f"#{i}: expected {e!r}, got {a!r}"
                 for i, (e, a) in enumerate(zip(EXPECTED_COLUMNS, actual, strict=False)) if e != a]
        raise ValueError(
            f"Parquet columns do not match EXPECTED_COLUMNS ({len(actual)} vs {len(EXPECTED_COLUMNS)} "
            f"columns). First differences: {diffs[:5]}"
        )

    # The latest national month in the data must be the month we are labelling it
    latest = latest_national_month(parquet_path)
    if latest != release_month:
        raise ValueError(
            f"Downloaded data runs through {latest}, but this run is release_month={release_month}. "
            "CMS has either not published that month yet or already published a newer one; "
            f"rerun with release_month={latest}."
        )

    logger.info("Validation passed: %d rows, %d columns, data through %s", n_rows, len(actual), latest)
    return {"rows": n_rows, "columns": len(actual), "latest_month": latest}


# -----------------------------
# Warehouse loading
# -----------------------------
def table_ddl(schema: str, table: str, dialect: str = "postgres") -> str:
    """CREATE TABLE IF NOT EXISTS for the raw table, generated from
    EXPECTED_COLUMNS so the table can never drift from the file. Raw counts
    stay DOUBLE PRECISION to match the parquet (CMS suppresses small counts,
    which arrive as nulls); dbt staging casts them to BIGINT."""
    columns = ",\n    ".join(
        f"{col.lower():<45} {TEXT_COL_TYPES.get(col, 'DOUBLE PRECISION')}" for col in EXPECTED_COLUMNS
    )
    ddl = f"CREATE TABLE IF NOT EXISTS {schema}.{table} (\n    {columns}\n)"
    if dialect == "redshift":
        ddl += "\nDISTKEY (bene_state_abrvtn)\nSORTKEY (year, month, bene_state_abrvtn)"
    elif dialect != "postgres":
        raise ValueError(f"unknown dialect {dialect!r}")
    return ddl + ";"


def load_postgres(conn, parquet_path: Path | str, schema: str = "public",
                  table: str = "medicare_monthly_enrollment", batch_rows: int = 100_000) -> int:
    """Full reload of a parquet file into Postgres: create the table if needed,
    truncate it, then stream the file in with COPY, all in one transaction.
    `conn` is a psycopg2 or psycopg 3 connection (Airflow 3's PostgresHook
    returns psycopg 3 when it is installed). Returns the number of rows loaded."""
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(parquet_path)
    if pf.schema_arrow.names != EXPECTED_COLUMNS:
        raise ValueError("Parquet columns do not match EXPECTED_COLUMNS; run validate_parquet first")

    columns = ", ".join(c.lower() for c in EXPECTED_COLUMNS)
    copy_sql = f"COPY {schema}.{table} ({columns}) FROM STDIN WITH (FORMAT csv, NULL '')"
    loaded = 0
    with conn:  # commits on success, rolls back on error
        with conn.cursor() as cur:
            cur.execute(table_ddl(schema, table, "postgres"))
            cur.execute(f"TRUNCATE TABLE {schema}.{table};")
            for batch in pf.iter_batches(batch_size=batch_rows):
                buf = io.StringIO()
                batch.to_pandas().to_csv(buf, index=False, header=False)
                buf.seek(0)
                if hasattr(cur, "copy_expert"):  # psycopg2
                    cur.copy_expert(copy_sql, buf)
                else:  # psycopg 3
                    with cur.copy(copy_sql) as copy:
                        copy.write(buf.getvalue())
                loaded += batch.num_rows
            cur.execute(f"SELECT COUNT(*) FROM {schema}.{table};")
            in_table = cur.fetchone()[0]
    if in_table != loaded:
        raise RuntimeError(f"Row count mismatch after load: table={in_table}, parquet={loaded}")
    logger.info("Loaded %d rows into %s.%s", loaded, schema, table)
    return loaded


# -----------------------------
# Latest published month
# -----------------------------
def cms_latest_month(timeout: int = 60) -> str:
    """Latest month (YYYY-MM) CMS has published, from the API's newest national rows."""
    resp = requests.get(
        API_URL,
        params={"filter[BENE_GEO_LVL]": "National", "size": 5000},
        timeout=timeout,
    )
    resp.raise_for_status()
    months = {
        (int(r["YEAR"]), MONTH_NAMES.index(r["MONTH"]) + 1)
        for r in resp.json() if r.get("MONTH") in MONTH_NAMES
    }
    year, month = max(months)
    return f"{year}-{month:02d}"


# -----------------------------
# Command line
# -----------------------------
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-8s  %(message)s",
                        datefmt="%H:%M:%S")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("latest", help="print the latest month CMS has published")
    for name in ("download", "validate"):
        p = sub.add_parser(name)
        p.add_argument("--release-month", help="YYYY-MM (default: latest published)")
        p.add_argument("--data-dir", default=str(DEFAULT_DATA_DIR))
        if name == "download":
            p.add_argument("--force", action="store_true", help="download again even if the file exists")
    args = parser.parse_args()

    if args.command == "latest":
        print(cms_latest_month())
        return
    month = args.release_month or cms_latest_month()
    path = Path(args.data_dir) / month / f"medicare_monthly_enrollment_{month}.parquet"
    if args.command == "download":
        path = download_parquet(month, args.data_dir, force=args.force)
    print(validate_parquet(path, month))


if __name__ == "__main__":
    main()
