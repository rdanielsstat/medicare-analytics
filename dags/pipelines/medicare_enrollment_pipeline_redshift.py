"""
dags/medicare_enrollment_pipeline_redshift.py

End-to-end Medicare Monthly Enrollment pipeline for AWS:
    1. download_from_api     — fetch the dataset from the CMS API, save as parquet
    2. validate_raw_data     — row count, exact column order, latest month
    3. upload_to_s3          — upload parquet to the ephemeral S3 staging bucket
    4. load_s3_to_redshift   — COPY from S3 into Redshift Serverless
    5. run_dbt_transforms    — refresh dbt staging + mart models (Redshift target)
    6. run_dbt_tests         — dbt data tests against Redshift
    7. validate_mart         — assert mart has expected row count
    8. export_dashboard      — trigger medicare_dashboard_export and wait for it

Trigger: Manual only (no schedule). Normally started from your Mac with
    make aws-run MONTH=YYYY-MM
which calls the Airflow REST API with conf {"release_month": "YYYY-MM"}.

Airflow Variables (set as AIRFLOW_VAR_* env vars by docker-compose.yml; on EC2
their values come from tofu via infra/bootstrap.sh.tftpl):
    S3_STAGING_BUCKET      — ephemeral bucket for the raw parquet (required)
    REDSHIFT_IAM_ROLE      — ARN of the IAM role Redshift uses to read S3 (required)
    REDSHIFT_WORKGROUP     — Redshift Serverless workgroup name
    REDSHIFT_DATABASE      — Redshift database name
    AWS_REGION             — AWS region (default: us-east-1)
dbt reads REDSHIFT_HOST / REDSHIFT_ADMIN_USER / REDSHIFT_ADMIN_PASSWORD env vars.

Download, validation and the table DDL are shared with the local pipeline in
src/ingestion/cms_enrollment.py.
"""
from __future__ import annotations

import sys
# Make src/ importable inside the Airflow container
sys.path.insert(0, "/opt/airflow")

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

import boto3
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Variable

from src.ingestion.cms_enrollment import download_parquet, table_ddl, validate_parquet

logger = logging.getLogger(__name__)

# -----------------------------
# Config
# -----------------------------
TARGET_TABLE = "medicare_monthly_enrollment"
TARGET_SCHEMA = "public"
DBT_SCHEMA = "dbt_medicare"
DATA_DIR = Path("/opt/airflow/data/raw/enrollment")
DBT_PROJECT_DIR = "/opt/airflow/dbt/medicare_dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt/profiles"

def get_var(key: str, default: str = "") -> str:
    """Read from Airflow Variables with environment variable fallback."""
    try:
        return Variable.get(key)
    except Exception:
        return os.environ.get(key, default)


def require_var(key: str) -> str:
    """Like get_var, but fail loudly instead of continuing with an empty value."""
    value = get_var(key)
    if not value:
        raise ValueError(f"Airflow Variable {key} is not set (expected env var AIRFLOW_VAR_{key}).")
    return value


# -----------------------------
# Task functions
# -----------------------------
def download_from_api(**context) -> str:
    """Fetch the dataset from the CMS API into a parquet file on the instance."""
    conf = context["dag_run"].conf
    release_month = conf.get("release_month")
    if not release_month:
        raise ValueError("release_month must be passed in dag_run config, e.g. {'release_month': '2026-08'}")
    path = download_parquet(
        release_month,
        DATA_DIR,
        force=conf.get("force", False),
        page_size=int(conf.get("page_size", 1000)),
        workers=int(conf.get("workers", 4)),
    )
    context["ti"].xcom_push(key="parquet_path", value=str(path))
    return str(path)


def validate_raw_data(**context) -> None:
    """Row count, exact column order (COPY maps parquet columns by position),
    and that the data really is the run's release_month."""
    parquet_path = context["ti"].xcom_pull(task_ids="download_from_api", key="parquet_path")
    validate_parquet(parquet_path, context["dag_run"].conf["release_month"])


def upload_to_s3(**context) -> str:
    """Upload parquet file to the ephemeral S3 staging bucket. Skips if already uploaded."""
    parquet_path = Path(context["ti"].xcom_pull(task_ids="download_from_api", key="parquet_path"))
    s3_bucket = require_var("S3_STAGING_BUCKET")

    # Mirror local folder structure inside S3
    parts = parquet_path.parts
    enrollment_idx = parts.index("enrollment")
    s3_key = "/".join(parts[enrollment_idx:])
    s3_uri = f"s3://{s3_bucket}/{s3_key}"

    s3_client = boto3.client("s3")

    # Skip only if the same file is already there (a forced re-download replaces it)
    try:
        remote_size = s3_client.head_object(Bucket=s3_bucket, Key=s3_key)["ContentLength"]
    except s3_client.exceptions.ClientError as exc:
        if exc.response["Error"]["Code"] not in ("404", "NoSuchKey", "NotFound"):
            raise
        remote_size = None
    if remote_size == parquet_path.stat().st_size:
        logger.info("Same file already in S3, skipping upload: %s", s3_uri)
    else:
        logger.info("Uploading %s to %s", parquet_path, s3_uri)
        s3_client.upload_file(str(parquet_path), s3_bucket, s3_key)
        logger.info("Upload complete: %s", s3_uri)

    context["ti"].xcom_push(key="s3_uri", value=s3_uri)
    return s3_uri


def load_s3_to_redshift(**context) -> None:
    """Create table and COPY data from S3 into Redshift Serverless."""
    import time

    s3_uri = context["ti"].xcom_pull(task_ids="upload_to_s3", key="s3_uri")
    workgroup = get_var("REDSHIFT_WORKGROUP", "medicare-analytics-workgroup")
    database = get_var("REDSHIFT_DATABASE", "medicare_db")
    iam_role = require_var("REDSHIFT_IAM_ROLE")
    region = get_var("AWS_REGION", "us-east-1")

    client = boto3.client("redshift-data", region_name=region)

    def run_sql(sql: str) -> None:
        print(f"Running SQL against workgroup={workgroup}, database={database}")
        print(f"SQL: {sql[:200]}")  # first 200 chars
        response = client.execute_statement(
            WorkgroupName=workgroup,
            Database=database,
            Sql=sql,
        )
        statement_id = response["Id"]
        while True:
            desc = client.describe_statement(Id=statement_id)
            status = desc["Status"]
            if status == "FINISHED":
                break
            elif status in ("FAILED", "ABORTED"):
                raise RuntimeError(f"Redshift statement failed: {desc.get('Error')}")
            time.sleep(2)

    # DDL is generated from EXPECTED_COLUMNS, with DISTKEY/SORTKEY for Redshift
    run_sql(table_ddl(TARGET_SCHEMA, TARGET_TABLE, "redshift"))

    # Full reload: truncate first
    run_sql(f"TRUNCATE TABLE {TARGET_SCHEMA}.{TARGET_TABLE};")

    # COPY from S3
    run_sql(f"""
        COPY {TARGET_SCHEMA}.{TARGET_TABLE}
        FROM '{s3_uri}'
        IAM_ROLE '{iam_role}'
        FORMAT AS PARQUET;
    """)

    logger.info("COPY from S3 complete: %s → %s.%s", s3_uri, TARGET_SCHEMA, TARGET_TABLE)


def validate_mart(**context) -> None:
    """Assert the dbt mart has a reasonable number of national monthly rows."""
    import time

    workgroup = get_var("REDSHIFT_WORKGROUP", "medicare-analytics-workgroup")
    database = get_var("REDSHIFT_DATABASE", "medicare_db")
    region = get_var("AWS_REGION", "us-east-1")

    client = boto3.client("redshift-data", region_name=region)

    response = client.execute_statement(
        WorkgroupName=workgroup,
        Database=database,
        Sql=f"SELECT COUNT(*) FROM {DBT_SCHEMA}.mart_enrollment_national;",
    )
    statement_id = response["Id"]

    while True:
        desc = client.describe_statement(Id=statement_id)
        status = desc["Status"]
        if status == "FINISHED":
            break
        elif status in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift validation query failed: {desc.get('Error')}")
        time.sleep(2)

    result = client.get_statement_result(Id=statement_id)
    row_count = int(result["Records"][0][0]["longValue"])

    min_expected = 100
    assert row_count >= min_expected, (
        f"Mart row count too low: {row_count} — expected at least {min_expected}"
    )
    logger.info("Mart validation passed: %d rows", row_count)


# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id="medicare_enrollment_pipeline_redshift",
    description="End-to-end Medicare enrollment pipeline: CMS API → S3 → Redshift → dbt",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medicare", "enrollment", "pipeline", "redshift", "aws"],
) as dag:

    t1 = PythonOperator(
        task_id="download_from_api",
        python_callable=download_from_api,
        retries=3,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(hours=4),
    )

    t2 = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    t3 = PythonOperator(
        task_id="upload_to_s3",
        python_callable=upload_to_s3,
    )

    t4 = PythonOperator(
        task_id="load_s3_to_redshift",
        python_callable=load_s3_to_redshift,
    )

    # dbt packages are installed when the image is built (Dockerfile.airflow)
    t5 = BashOperator(
        task_id="run_dbt_transforms",
        bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --target prod",
    )

    t6 = BashOperator(
        task_id="run_dbt_tests",
        bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --target prod",
    )

    t7 = PythonOperator(
        task_id="validate_mart",
        python_callable=validate_mart,
    )

    # The export is the last step of the same run, so one trigger does it all
    # and the run only succeeds once the dashboard CSVs are written.
    t8 = TriggerDagRunOperator(
        task_id="export_dashboard",
        trigger_dag_id="medicare_dashboard_export",
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7 >> t8
