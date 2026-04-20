"""
Lead-to-Inference Pipeline DAG
================================
End-to-end orchestration of:
  1. Raw lead data ingestion → Snowflake (S3 → Snowflake COPY INTO)
  2. dbt staging + mart transformations with data quality tests
  3. SageMaker batch transform triggered only after quality gate passes
  4. CloudWatch success metric emission
  5. Slack alerting via Apprise on any failure or SLA miss

Task dependency graph:
    check_source_data
          │
    load_raw_leads
          │
    dbt_stage_leads
          │
    dbt_build_marts
          │
    dbt_test_quality     ← quality gate: DAG halts here on test failure
          │
    trigger_sagemaker_transform
          │
    wait_for_transform
          │
    emit_success_metric
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.dates import days_ago

from utils.apprise_notifier import on_failure, on_sla_miss, on_success
from utils.dbt_runner import DbtOperator

log = logging.getLogger(__name__)

AWS_REGION       = "us-east-1"
DATA_BUCKET      = "lead-to-inference-data"
RAW_PREFIX       = "raw/leads/"
SAGEMAKER_MODEL  = "lead-scorer"
SAGEMAKER_ROLE   = "arn:aws:iam::{{ var.value.aws_account_id }}:role/lead-to-inference-sagemaker"
TRANSFORM_OUTPUT = f"s3://{DATA_BUCKET}/sagemaker/transform-output/"
TRANSFORM_INPUT  = f"s3://{DATA_BUCKET}/sagemaker/transform-input/"

# ── Default task args ─────────────────────────────────────────────────────────
default_args = {
    "owner":            "platform-team",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure,
    "email_on_failure": False,
    "email_on_retry":   False,
    "sla":              timedelta(hours=2),
}


# ── Helper functions ──────────────────────────────────────────────────────────

def _load_raw_leads(**context) -> dict:
    """
    Copy raw leads from the S3 landing zone into Snowflake RAW.LEADS
    using a Snowflake COPY INTO command executed via Snowflake Python connector.

    Credentials are fetched from Secrets Manager — never hardcoded.
    """
    import json
    import snowflake.connector

    sm   = boto3.client("secretsmanager", region_name=AWS_REGION)
    cred = json.loads(sm.get_secret_value(SecretId="lead-to-inference/snowflake")["SecretString"])

    execution_date = context["logical_date"].strftime("%Y/%m/%d")
    s3_path = f"s3://{DATA_BUCKET}/{RAW_PREFIX}{execution_date}/"

    conn = snowflake.connector.connect(
        account   = cred["account"],
        user      = cred["user"],
        password  = cred["password"],
        role      = cred["role"],
        warehouse = cred["warehouse"],
        database  = cred["database"],
        schema    = "RAW",
    )

    try:
        cur = conn.cursor()
        cur.execute(f"""
            COPY INTO RAW.LEADS
            FROM '{s3_path}'
            CREDENTIALS = (AWS_ROLE = '{SAGEMAKER_ROLE}')
            FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 EMPTY_FIELD_AS_NULL = TRUE)
            ON_ERROR = 'CONTINUE'
            PURGE = FALSE
        """)
        rows_loaded = cur.fetchone()[0]
        log.info("Loaded %d rows into RAW.LEADS", rows_loaded)
        return {"rows_loaded": rows_loaded}
    finally:
        conn.close()


def _trigger_sagemaker_transform(**context) -> str:
    """
    Start a SageMaker batch transform job.

    The job name encodes the logical date so each run is idempotent
    and traceable in the CloudWatch dashboard.
    """
    sm     = boto3.client("sagemaker", region_name=AWS_REGION)
    run_id = context["logical_date"].strftime("%Y%m%d%H%M")
    job_name = f"lead-scorer-{run_id}"

    sm.create_transform_job(
        TransformJobName   = job_name,
        ModelName          = SAGEMAKER_MODEL,
        MaxConcurrentTransforms = 4,
        MaxPayloadInMB     = 6,
        BatchStrategy      = "MultiRecord",
        TransformInput     = {
            "DataSource": {
                "S3DataSource": {
                    "S3DataType":             "S3Prefix",
                    "S3Uri":                  TRANSFORM_INPUT,
                }
            },
            "ContentType":  "text/csv",
            "SplitType":    "Line",
        },
        TransformOutput    = {
            "S3OutputPath": TRANSFORM_OUTPUT,
            "AssembleWith": "Line",
        },
        TransformResources = {
            "InstanceType":  "ml.m5.xlarge",
            "InstanceCount": 1,
        },
    )

    log.info("Started SageMaker transform job: %s", job_name)
    context["task_instance"].xcom_push(key="transform_job_name", value=job_name)
    return job_name


def _wait_for_transform(**context) -> None:
    """Poll SageMaker until the batch transform job completes or fails."""
    import time

    sm       = boto3.client("sagemaker", region_name=AWS_REGION)
    job_name = context["task_instance"].xcom_pull(
        task_ids="trigger_sagemaker_transform",
        key="transform_job_name",
    )

    while True:
        resp   = sm.describe_transform_job(TransformJobName=job_name)
        status = resp["TransformJobStatus"]

        if status == "Completed":
            log.info("Transform job %s completed successfully", job_name)
            return
        if status in ("Failed", "Stopped"):
            reason = resp.get("FailureReason", "unknown")
            raise RuntimeError(f"Transform job {job_name} ended with status {status}: {reason}")

        log.info("Transform job %s status: %s — polling in 30s", job_name, status)
        time.sleep(30)


def _emit_success_metric(**context) -> None:
    """Emit a CloudWatch custom metric recording a successful pipeline run."""
    cw = boto3.client("cloudwatch", region_name=AWS_REGION)
    cw.put_metric_data(
        Namespace="LeadToInference/Airflow",
        MetricData=[{
            "MetricName": "TaskSuccesses",
            "Dimensions": [{"Name": "DagId", "Value": context["dag"].dag_id}],
            "Value": 1,
            "Unit": "Count",
        }],
    )
    log.info("Emitted pipeline success metric to CloudWatch")


# ── DAG definition ────────────────────────────────────────────────────────────

with DAG(
    dag_id             = "lead_to_inference",
    description        = "Ingest raw leads → dbt transform → SageMaker batch inference",
    default_args       = default_args,
    schedule_interval  = "0 6 * * *",   # daily at 06:00 UTC
    start_date         = days_ago(1),
    catchup            = False,
    max_active_runs    = 1,
    tags               = ["lead-to-inference", "sagemaker", "dbt", "snowflake"],
    on_failure_callback = on_failure,
    sla_miss_callback   = on_sla_miss,
) as dag:

    # 1. Gate: verify source data arrived in S3 before doing anything
    check_source_data = S3KeySensor(
        task_id          = "check_source_data",
        bucket_name      = DATA_BUCKET,
        bucket_key       = RAW_PREFIX + "{{ logical_date.strftime('%Y/%m/%d') }}/",
        wildcard_match   = True,
        timeout          = 60 * 60 * 2,    # wait up to 2 hours
        poke_interval    = 60 * 5,
        mode             = "reschedule",    # free up the worker slot while waiting
        aws_conn_id      = "aws_default",
    )

    # 2. Load raw CSVs into Snowflake RAW layer
    load_raw_leads = PythonOperator(
        task_id         = "load_raw_leads",
        python_callable = _load_raw_leads,
    )

    # 3. dbt: staging models only
    dbt_stage = DbtOperator(
        task_id     = "dbt_stage_leads",
        command     = "run",
        select      = "path:models/staging",
    )

    # 4. dbt: mart models (depends on staging)
    dbt_marts = DbtOperator(
        task_id     = "dbt_build_marts",
        command     = "run",
        select      = "path:models/marts",
    )

    # 5. dbt: data quality gate — DAG halts if tests fail
    dbt_test = DbtOperator(
        task_id     = "dbt_test_quality",
        command     = "test",
        select      = "tag:leads",
        fail_fast   = True,
    )

    # 6. Trigger SageMaker batch transform
    trigger_transform = PythonOperator(
        task_id         = "trigger_sagemaker_transform",
        python_callable = _trigger_sagemaker_transform,
    )

    # 7. Poll until transform finishes
    wait_transform = PythonOperator(
        task_id         = "wait_for_transform",
        python_callable = _wait_for_transform,
        execution_timeout = timedelta(hours=3),
    )

    # 8. Emit success metric + optional Slack green signal
    emit_success = PythonOperator(
        task_id         = "emit_success_metric",
        python_callable = _emit_success_metric,
        on_success_callback = on_success,
    )

    # ── Dependency chain ─────────────────────────────────────────────────────
    (
        check_source_data
        >> load_raw_leads
        >> dbt_stage
        >> dbt_marts
        >> dbt_test
        >> trigger_transform
        >> wait_transform
        >> emit_success
    )
