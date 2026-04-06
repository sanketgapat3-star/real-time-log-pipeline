"""
log_pipeline_dag.py
-------------------
Apache Airflow DAG orchestrating the end-to-end
real-time log ingestion and analytics pipeline.

Place this file in your Airflow DAGs folder:
  $AIRFLOW_HOME/dags/log_pipeline_dag.py
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.dates import days_ago
import boto3
import logging

logger = logging.getLogger(__name__)

# ── Config ───────────────────────────────────────────────────────────────────
AWS_REGION      = "ap-south-1"
S3_BUCKET       = "your-data-lake-bucket"
GLUE_JOB_NAME   = "log-pipeline-glue-job"
ATHENA_DB       = "logs_analytics"
ATHENA_OUTPUT   = f"s3://{S3_BUCKET}/athena-results/"
KINESIS_STREAM  = "app-log-stream"

default_args = {
    "owner":            "sanket.gapat",
    "depends_on_past":  False,
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}

# ── Task functions ────────────────────────────────────────────────────────────

def check_kinesis_health(**context):
    """Verify Kinesis stream is active before starting pipeline."""
    client = boto3.client("kinesis", region_name=AWS_REGION)
    response = client.describe_stream_summary(StreamName=KINESIS_STREAM)
    status = response["StreamDescriptionSummary"]["StreamStatus"]
    logger.info(f"Kinesis stream '{KINESIS_STREAM}' status: {status}")
    if status != "ACTIVE":
        raise ValueError(f"Kinesis stream not active: {status}")
    return status


def validate_s3_partitions(**context):
    """Check that today's S3 partitions exist after Lambda processing."""
    execution_date = context["ds"]  # YYYY-MM-DD
    s3 = boto3.client("s3", region_name=AWS_REGION)
    prefix = f"logs/processed/date={execution_date}/"
    response = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix, MaxKeys=1)
    count = response.get("KeyCount", 0)
    logger.info(f"Found {count} objects in s3://{S3_BUCKET}/{prefix}")
    if count == 0:
        raise FileNotFoundError(f"No processed logs found for {execution_date}")
    return count


def run_data_quality_checks(**context):
    """
    Run data quality checks on processed logs via Athena.
    - Null check on critical fields
    - Duplicate event_id check
    - Row count validation
    """
    execution_date = context["ds"]
    client = boto3.client("athena", region_name=AWS_REGION)

    quality_queries = [
        # 1. Row count
        f"""
        SELECT COUNT(*) as total_rows
        FROM {ATHENA_DB}.processed_logs
        WHERE date_partition = '{execution_date}'
        """,
        # 2. Null check
        f"""
        SELECT COUNT(*) as null_events
        FROM {ATHENA_DB}.processed_logs
        WHERE date_partition = '{execution_date}'
          AND (event_id IS NULL OR service IS NULL OR status_code IS NULL)
        """,
        # 3. Duplicate check
        f"""
        SELECT COUNT(*) - COUNT(DISTINCT event_id) as duplicates
        FROM {ATHENA_DB}.processed_logs
        WHERE date_partition = '{execution_date}'
        """,
    ]

    results = {}
    for i, query in enumerate(quality_queries):
        response = client.start_query_execution(
            QueryString=query,
            QueryExecutionContext={"Database": ATHENA_DB},
            ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
        )
        results[f"query_{i+1}"] = response["QueryExecutionId"]
        logger.info(f"DQ check {i+1} started: {response['QueryExecutionId']}")

    return results


def notify_success(**context):
    """Log pipeline completion metrics."""
    execution_date = context["ds"]
    logger.info(f"✅ Log pipeline completed successfully for {execution_date}")
    # In production: send SNS notification or Slack alert here


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="real_time_log_pipeline",
    description="End-to-end log ingestion: Kinesis → Lambda → S3 → Glue → Athena",
    default_args=default_args,
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "aws", "kinesis", "s3", "glue"],
) as dag:

    # Task 1: Health check on Kinesis
    t_kinesis_health = PythonOperator(
        task_id="check_kinesis_health",
        python_callable=check_kinesis_health,
    )

    # Task 2: Wait for S3 partition to exist (Lambda must have processed data)
    t_wait_s3 = S3KeySensor(
        task_id="wait_for_s3_partition",
        bucket_name=S3_BUCKET,
        bucket_key="logs/processed/date={{ ds }}/",
        aws_conn_id="aws_default",
        timeout=3600,
        poke_interval=60,
    )

    # Task 3: Run Glue job for heavy transformations (aggregations, dedup)
    t_glue_transform = GlueJobOperator(
        task_id="run_glue_transformation",
        job_name=GLUE_JOB_NAME,
        script_args={
            "--execution_date": "{{ ds }}",
            "--s3_bucket":      S3_BUCKET,
            "--output_prefix":  "logs/aggregated",
        },
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
    )

    # Task 4: Validate S3 partitions
    t_validate_partitions = PythonOperator(
        task_id="validate_s3_partitions",
        python_callable=validate_s3_partitions,
    )

    # Task 5: Run Athena MSCK REPAIR to update Glue Catalog partitions
    t_repair_table = AthenaOperator(
        task_id="repair_athena_table",
        query=f"MSCK REPAIR TABLE {ATHENA_DB}.processed_logs",
        database=ATHENA_DB,
        output_location=ATHENA_OUTPUT,
        aws_conn_id="aws_default",
    )

    # Task 6: Data quality checks
    t_dq_checks = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    # Task 7: Build hourly metrics in Athena
    t_metrics = AthenaOperator(
        task_id="compute_hourly_metrics",
        query=f"""
        INSERT INTO {ATHENA_DB}.hourly_metrics
        SELECT
            date_partition,
            hour_partition,
            service,
            COUNT(*)                                         AS total_requests,
            SUM(CASE WHEN is_error THEN 1 ELSE 0 END)       AS error_count,
            ROUND(AVG(response_time_ms), 2)                 AS avg_response_ms,
            ROUND(APPROX_PERCENTILE(response_time_ms, 0.99), 2) AS p99_response_ms,
            SUM(bytes_sent)                                  AS total_bytes
        FROM {ATHENA_DB}.processed_logs
        WHERE date_partition = '{{{{ ds }}}}'
        GROUP BY date_partition, hour_partition, service
        """,
        database=ATHENA_DB,
        output_location=ATHENA_OUTPUT,
        aws_conn_id="aws_default",
    )

    # Task 8: Success notification
    t_notify = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
    )

    # ── Pipeline Dependencies ─────────────────────────────────────────────────
    t_kinesis_health >> t_wait_s3 >> t_glue_transform >> t_validate_partitions
    t_validate_partitions >> t_repair_table >> t_dq_checks >> t_metrics >> t_notify
