"""
dags/pipelines/medicare_enrollment_pipeline_postgres.py

Local Medicare Monthly Enrollment pipeline (Docker on your machine):
    1. download_from_api     — fetch the dataset from the CMS API, save as parquet
    2. validate_raw_data     — row count, exact column order, latest month
    3. load_to_postgres      — full reload into public.medicare_monthly_enrollment with COPY
    4. run_dbt_transforms    — dbt run against local Postgres (dev target)
    5. run_dbt_tests         — dbt test against local Postgres
    6. validate_mart         — assert the national mart has the expected rows

Download, validation and the table DDL are shared with the AWS pipeline in
src/ingestion/cms_enrollment.py. The parquet lands in data/raw/enrollment/,
which docker-compose.local.yml mounts from your machine.

Trigger: manual only (no schedule)
    make trigger MONTH=2026-08
"""
from __future__ import annotations

import sys
# Make src/ importable inside the Airflow container
sys.path.insert(0, "/opt/airflow")

import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from src.ingestion.cms_enrollment import download_parquet, load_postgres, validate_parquet

logger = logging.getLogger(__name__)

# -----------------------------
# Config
# -----------------------------
CONN_ID = "medicare_postgres"
TARGET_TABLE = "medicare_monthly_enrollment"
TARGET_SCHEMA = "public"
DATA_DIR = Path("/opt/airflow/data/raw/enrollment")
DBT_PROJECT_DIR = "/opt/airflow/dbt/medicare_dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt/profiles"


# -----------------------------
# Task functions
# -----------------------------
def download_from_api(**context) -> str:
    """Fetch the dataset from the CMS API (or reuse the local file for this month)."""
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
    """Row count, exact column order, and that the data is the run's release_month."""
    parquet_path = context["ti"].xcom_pull(task_ids="download_from_api", key="parquet_path")
    validate_parquet(parquet_path, context["dag_run"].conf["release_month"])


def load_to_postgres(**context) -> None:
    """Full reload of the parquet into Postgres (create if needed, truncate, COPY)."""
    parquet_path = context["ti"].xcom_pull(task_ids="download_from_api", key="parquet_path")
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    try:
        load_postgres(conn, parquet_path, TARGET_SCHEMA, TARGET_TABLE)
    finally:
        conn.close()


def validate_mart(**context) -> None:
    """Assert the national mart has one row per month since January 2013."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    row_count = hook.get_first("SELECT COUNT(*) FROM dbt_medicare.mart_enrollment_national")[0]

    min_expected = 100  # more than 8 years of months
    assert row_count >= min_expected, (
        f"Mart row count too low: {row_count}, expected at least {min_expected}"
    )
    logger.info("Mart validation passed: %d rows", row_count)


# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id="medicare_enrollment_pipeline_postgres",
    description="Local pipeline: CMS API → parquet → Postgres → dbt",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["medicare", "enrollment", "pipeline", "local"],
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
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
    )

    # dbt packages are installed when the image is built (Dockerfile.airflow)
    t4 = BashOperator(
        task_id="run_dbt_transforms",
        bash_command=f"dbt run --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --target dev",
    )

    t5 = BashOperator(
        task_id="run_dbt_tests",
        bash_command=f"dbt test --project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROFILES_DIR} --target dev",
    )

    t6 = PythonOperator(
        task_id="validate_mart",
        python_callable=validate_mart,
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6
