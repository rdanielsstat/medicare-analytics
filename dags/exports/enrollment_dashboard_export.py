"""
dags/exports/enrollment_dashboard_export.py

Exports the dashboard's three CSV files from the Redshift marts to the
persistent dashboard bucket. Triggered by the last task of
medicare_enrollment_pipeline_redshift; it has no schedule of its own.
"""
import logging
from datetime import datetime, timedelta

import pandas as pd
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Variable

logger = logging.getLogger(__name__)


def get_var(key, default=None):
    try:
        return Variable.get(key)
    except Exception:
        import os
        return os.getenv(key, default)


def field_value(field: dict):
    """Value of one Redshift Data API field. Checks keys explicitly so a real
    0 (or empty string) is kept instead of turning into a blank."""
    if field.get("isNull"):
        return None
    for key in ("stringValue", "longValue", "doubleValue", "booleanValue"):
        if key in field:
            return field[key]
    return None


def query_to_dataframe(client, workgroup: str, database: str, sql: str) -> pd.DataFrame:
    """Execute a Redshift Data API query and return results as a DataFrame."""
    import time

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
            raise RuntimeError(f"Query failed: {desc.get('Error')}")
        time.sleep(2)

    # Read every page of the result, not just the first
    columns: list[str] = []
    rows: list[list] = []
    kwargs = {"Id": statement_id}
    while True:
        page = client.get_statement_result(**kwargs)
        if not columns:
            columns = [col["name"] for col in page["ColumnMetadata"]]
        rows.extend([field_value(field) for field in record] for record in page["Records"])
        if not page.get("NextToken"):
            break
        kwargs["NextToken"] = page["NextToken"]
    return pd.DataFrame(rows, columns=columns)


def snapshot_dates(report_dates: pd.Series) -> list[str]:
    """The months the dashboard shows: the latest month of each year, plus the
    month a year before the latest one (for the year-over-year change).
    Worked out here rather than in SQL so the query is plain on any warehouse."""
    dates = pd.to_datetime(report_dates).drop_duplicates()
    keep = set(dates.groupby(dates.dt.year).max())
    keep.add(dates.max() - pd.DateOffset(years=1))
    return sorted(d.strftime("%Y-%m-%d") for d in keep)


def county_snapshot_sql(dates: list[str]) -> str:
    in_list = ", ".join(f"'{d}'" for d in dates)  # YYYY-MM-DD strings from snapshot_dates
    return (f"SELECT * FROM dbt_medicare.mart_enrollment_by_county "
            f"WHERE report_date IN ({in_list}) ORDER BY report_date, fips_code")


def upload_to_s3(s3_client, df: pd.DataFrame, bucket: str, key: str) -> None:
    """Upload a DataFrame to S3 as CSV."""
    import io
    buffer = io.StringIO()
    df.to_csv(buffer, index=False)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue(),
        ContentType="text/csv",
    )


def export_marts_to_s3(**context) -> None:
    """Export all dashboard marts from Redshift to S3 as CSV."""
    import boto3

    workgroup = get_var("REDSHIFT_WORKGROUP", "medicare-analytics-workgroup")
    database = get_var("REDSHIFT_DATABASE", "medicare_db")
    region = get_var("AWS_REGION", "us-east-1")
    bucket = get_var("S3_DASHBOARD_BUCKET")
    if not bucket:
        raise ValueError("Airflow Variable S3_DASHBOARD_BUCKET is not set (env var AIRFLOW_VAR_S3_DASHBOARD_BUCKET).")

    redshift = boto3.client("redshift-data", region_name=region)
    s3 = boto3.client("s3", region_name=region)

    exports = [
        {
            "sql": "SELECT * FROM dbt_medicare.mart_enrollment_national ORDER BY report_date",
            "key": "exports/mart_enrollment_national/enrollment_national.csv",
            "description": "national enrollment",
        },
        {
            "sql": "SELECT * FROM dbt_medicare.mart_enrollment_by_state ORDER BY report_date, state",
            "key": "exports/mart_enrollment_by_state/enrollment_by_state.csv",
            "description": "enrollment by state",
        },
        {
            # Only the months the dashboard shows (see snapshot_dates), taken
            # from the state export's dates. That keeps the file near 5 MB
            # instead of half a million rows.
            "sql": None,
            "key": "exports/mart_enrollment_by_county/enrollment_by_county.csv",
            "description": "enrollment by county",
        },
    ]

    by_state = None
    for export in exports:
        sql = export["sql"] or county_snapshot_sql(snapshot_dates(by_state["report_date"]))
        try:
            df = query_to_dataframe(redshift, workgroup, database, sql)
        except Exception as exc:
            raise RuntimeError(f"export of {export['description']} failed: {exc}") from exc
        if export["key"].endswith("enrollment_by_state.csv"):
            by_state = df
        if df.empty:
            # Never replace the dashboard's data with an empty file
            raise ValueError(f"{export['description']} query returned no rows; not overwriting {export['key']}")
        upload_to_s3(s3, df, bucket, export["key"])
        logger.info("Exported %d rows → s3://%s/%s", len(df), bucket, export["key"])


with DAG(
    dag_id="medicare_dashboard_export",
    description="Export the dashboard CSV files from the Redshift marts to S3",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # triggered by the export_dashboard task of medicare_enrollment_pipeline_redshift
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["medicare", "export", "dashboard"],
) as dag:

    t1 = PythonOperator(
        task_id="export_marts_to_s3",
        python_callable=export_marts_to_s3,
    )
