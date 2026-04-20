"""
Apprise-based Slack alerting utility for Airflow.

Design pattern
--------------
Provides two callables that can be passed directly to DAG/task
on_failure_callback and sla_miss_callback hooks:

    from utils.apprise_notifier import on_failure, on_sla_miss

    with DAG(..., on_failure_callback=on_failure):
        ...

Credentials are pulled from AWS Secrets Manager at runtime — no
webhook URLs or tokens live in code or Airflow Variables.
"""

from __future__ import annotations

import json
import logging
from functools import lru_cache
from typing import TYPE_CHECKING

import apprise
import boto3
from botocore.exceptions import ClientError

if TYPE_CHECKING:
    from airflow.models import TaskInstance

log = logging.getLogger(__name__)

_SECRET_NAME = "lead-to-inference/slack"
_AWS_REGION   = "us-east-1"


@lru_cache(maxsize=1)
def _get_webhook_url() -> str:
    """Fetch Slack webhook URL from Secrets Manager (cached per process)."""
    client = boto3.client("secretsmanager", region_name=_AWS_REGION)
    try:
        payload = client.get_secret_value(SecretId=_SECRET_NAME)
        return json.loads(payload["SecretString"])["webhook_url"]
    except (ClientError, KeyError) as exc:
        log.error("Failed to retrieve Slack webhook from Secrets Manager: %s", exc)
        raise


def _send_notification(title: str, body: str, tag: str = "failure") -> None:
    """Send a single notification via Apprise to the configured Slack channel."""
    webhook_url = _get_webhook_url()
    apobj = apprise.Apprise()
    apobj.add(webhook_url)  # Apprise auto-detects Slack schema (slack://)

    success = apobj.notify(title=title, body=body, tag=tag)
    if not success:
        log.warning("Apprise notification delivery failed (non-fatal)")


# ── Public callbacks ──────────────────────────────────────────────────────────

def on_failure(context: dict) -> None:
    """
    Airflow on_failure_callback.

    Sends a Slack alert with task metadata when any task in the DAG fails.
    Attach to DAG-level for catch-all coverage, or individual tasks for
    task-specific messages.

    Usage:
        with DAG("my_dag", on_failure_callback=on_failure):
            ...
    """
    ti: TaskInstance = context["task_instance"]
    exception = context.get("exception", "unknown error")
    log_url = ti.log_url

    title = f":red_circle: Airflow Task Failed — {ti.dag_id}"
    body = (
        f"*DAG*: `{ti.dag_id}`\n"
        f"*Task*: `{ti.task_id}`\n"
        f"*Run ID*: `{ti.run_id}`\n"
        f"*Execution Date*: `{context['logical_date']}`\n"
        f"*Exception*: `{str(exception)[:300]}`\n"
        f"*Logs*: <{log_url}|View logs>"
    )

    _send_notification(title=title, body=body, tag="failure")
    _emit_cloudwatch_failure_metric(dag_id=ti.dag_id, task_id=ti.task_id)


def on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    """
    Airflow sla_miss_callback.

    Fires when a task exceeds its SLA window. Attach at DAG level.

    Usage:
        with DAG("my_dag", sla_miss_callback=on_sla_miss):
            ...
    """
    missed = ", ".join(f"`{t.task_id}`" for t in task_list)
    title = f":warning: SLA Miss — {dag.dag_id}"
    body = (
        f"*DAG*: `{dag.dag_id}`\n"
        f"*Missed tasks*: {missed}\n"
        f"*Blocking tasks*: {', '.join(f'`{t.task_id}`' for t in blocking_task_list) or 'none'}\n"
        f"Review the DAG schedule or increase the SLA window if this is expected."
    )

    _send_notification(title=title, body=body, tag="sla_miss")


def on_success(context: dict) -> None:
    """
    Optional on_success_callback for critical DAGs where a green signal is
    required (e.g., SLA-sensitive pipelines monitored by a client).
    """
    ti: TaskInstance = context["task_instance"]
    title = f":white_check_mark: Airflow DAG Succeeded — {ti.dag_id}"
    body = (
        f"*DAG*: `{ti.dag_id}`\n"
        f"*Run ID*: `{ti.run_id}`\n"
        f"*Execution Date*: `{context['logical_date']}`"
    )
    _send_notification(title=title, body=body, tag="success")


# ── CloudWatch custom metrics ─────────────────────────────────────────────────

def _emit_cloudwatch_failure_metric(dag_id: str, task_id: str) -> None:
    """Emit a custom CloudWatch metric for Airflow task failures.

    This feeds the 'TaskFailures' metric visible on the LeadToInference
    CloudWatch dashboard.
    """
    try:
        cw = boto3.client("cloudwatch", region_name=_AWS_REGION)
        cw.put_metric_data(
            Namespace="LeadToInference/Airflow",
            MetricData=[{
                "MetricName": "TaskFailures",
                "Dimensions": [
                    {"Name": "DagId",  "Value": dag_id},
                    {"Name": "TaskId", "Value": task_id},
                ],
                "Value": 1,
                "Unit": "Count",
            }],
        )
    except Exception as exc:
        log.warning("CloudWatch metric emission failed (non-fatal): %s", exc)
