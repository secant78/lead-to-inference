"""
dbt utility for Airflow.

Design pattern
--------------
Provides a thin DbtOperator wrapper around dbt-core CLI commands,
pulling Snowflake credentials from AWS Secrets Manager at runtime.

The operator writes a temporary profiles.yml scoped to the task pod
lifetime — no credentials on disk between runs.

Usage in a DAG:
    from utils.dbt_runner import DbtOperator

    dbt_build = DbtOperator(
        task_id="dbt_build",
        command="build",
        select="tag:leads",
        profiles_dir="/tmp/dbt_profiles",
    )
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Optional

import boto3
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

log = logging.getLogger(__name__)

_SECRET_NAME = "lead-to-inference/snowflake"
_AWS_REGION   = "us-east-1"
_DBT_PROJECT_DIR = Path("/opt/airflow/dbt")


def _fetch_snowflake_creds() -> dict:
    """Pull Snowflake credentials from Secrets Manager."""
    client = boto3.client("secretsmanager", region_name=_AWS_REGION)
    payload = client.get_secret_value(SecretId=_SECRET_NAME)
    return json.loads(payload["SecretString"])


def _write_profiles_yml(creds: dict, profiles_dir: str) -> str:
    """Write a temporary dbt profiles.yml and return its path."""
    Path(profiles_dir).mkdir(parents=True, exist_ok=True)
    profiles_path = Path(profiles_dir) / "profiles.yml"

    profiles_yml = f"""
leads_pipeline:
  target: prod
  outputs:
    prod:
      type: snowflake
      account:   "{creds['account']}"
      user:      "{creds['user']}"
      password:  "{creds['password']}"
      role:      "{creds['role']}"
      warehouse: "{creds['warehouse']}"
      database:  "{creds['database']}"
      schema:    "{creds['schema']}"
      threads:   4
      client_session_keep_alive: false
"""

    profiles_path.write_text(profiles_yml.strip())
    return str(profiles_path)


class DbtOperator(BaseOperator):
    """
    Executes a dbt CLI command in the task pod.

    Parameters
    ----------
    command     : dbt sub-command (build, run, test, seed, snapshot, etc.)
    select      : dbt node selector expression
    exclude     : dbt node exclusion expression
    profiles_dir: directory where the ephemeral profiles.yml is written
    vars        : dict of dbt --vars to pass at runtime
    fail_fast   : pass --fail-fast to dbt
    """

    template_fields = ("select", "exclude")
    ui_color = "#f0e4d4"

    @apply_defaults
    def __init__(
        self,
        command: str,
        select: Optional[str] = None,
        exclude: Optional[str] = None,
        profiles_dir: str = "/tmp/dbt_profiles",
        vars: Optional[dict] = None,
        fail_fast: bool = True,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.command     = command
        self.select      = select
        self.exclude     = exclude
        self.profiles_dir = profiles_dir
        self.vars        = vars or {}
        self.fail_fast   = fail_fast

    def execute(self, context):
        creds = _fetch_snowflake_creds()
        _write_profiles_yml(creds, self.profiles_dir)

        cmd = [
            "dbt", self.command,
            "--project-dir", str(_DBT_PROJECT_DIR),
            "--profiles-dir", self.profiles_dir,
        ]

        if self.select:
            cmd += ["--select", self.select]
        if self.exclude:
            cmd += ["--exclude", self.exclude]
        if self.vars:
            cmd += ["--vars", json.dumps(self.vars)]
        if self.fail_fast and self.command in ("build", "run", "test"):
            cmd.append("--fail-fast")

        log.info("Running: %s", " ".join(cmd))
        start = time.time()

        result = subprocess.run(
            cmd,
            capture_output=False,   # let Airflow capture stdout/stderr
            check=False,
        )

        duration = round(time.time() - start, 2)
        _emit_dbt_duration_metric(duration, self.command)

        if result.returncode != 0:
            raise RuntimeError(
                f"dbt {self.command} failed with exit code {result.returncode}"
            )

        log.info("dbt %s completed in %.1fs", self.command, duration)
        return {"dbt_command": self.command, "duration_seconds": duration}


def _emit_dbt_duration_metric(duration_seconds: float, command: str) -> None:
    """Emit dbt run duration to CloudWatch for the dashboard."""
    try:
        cw = boto3.client("cloudwatch", region_name=_AWS_REGION)
        cw.put_metric_data(
            Namespace="LeadToInference/Airflow",
            MetricData=[{
                "MetricName": "DbtRunDurationSeconds",
                "Dimensions": [{"Name": "Command", "Value": command}],
                "Value": duration_seconds,
                "Unit": "Seconds",
            }],
        )
    except Exception as exc:
        log.warning("CloudWatch metric emission failed (non-fatal): %s", exc)
