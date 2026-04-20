# Lead-to-Inference Platform

**Author:** Sean Cancino | [github.com/secant78](https://github.com/secant78)

End-to-end automated pipeline that ingests raw lead data, transforms it in Snowflake via dbt, and triggers a SageMaker batch inference job — all orchestrated by Apache Airflow on EKS with full GitOps deployment via Argo CD.

---

## Architecture Overview

```
S3 Landing Zone
      │  (S3KeySensor polls)
      ▼
Airflow on EKS  ──IRSA──►  AWS Secrets Manager
      │                     (Snowflake creds, Slack webhook)
      │
      ├─► COPY INTO ──────► Snowflake RAW.LEADS
      │
      ├─► dbt run (staging) ─► STAGING.STG_LEADS
      │
      ├─► dbt run (marts) ──► MARTS.LEADS_ENRICHED
      │
      ├─► dbt test ──────────► Quality Gate  (halts DAG on failure)
      │
      ├─► SageMaker Batch Transform  ◄── ECR inference image
      │         │
      │         └─► S3 predictions output
      │
      └─► CloudWatch custom metrics
                │
                └─► CloudWatch Dashboard (latency, success rate, dbt duration)

Slack ◄── Apprise ◄── on_failure_callback (any task)
```

**Deployment plane (Argo CD):**
```
GitHub repo (main)
      │
      ▼
Argo CD  ──sync──►  EKS: airflow namespace
                         argocd namespace
                         monitoring namespace
```

---

## Repository Structure

```
lead-to-inference/
├── terraform/
│   ├── eks/          — VPC, EKS cluster, IRSA roles, S3 data bucket, Argo CD Helm
│   ├── sagemaker/    — SageMaker model, endpoint, CloudWatch dashboard & alarms
│   └── secrets/      — Secrets Manager secrets + KMS CMK
├── helm/
│   └── airflow/      — Airflow community Helm chart values
├── dags/
│   ├── lead_to_inference_dag.py  — Main orchestration DAG
│   └── utils/
│       ├── apprise_notifier.py   — Slack alerting utility (Apprise + Secrets Manager)
│       └── dbt_runner.py         — dbt operator (Secrets Manager credential injection)
├── dbt/
│   ├── models/staging/           — stg_leads: clean + typecast raw data
│   ├── models/marts/             — leads_enriched: feature engineering for inference
│   └── tests/                    — assert_lead_quality: data quality gate
├── sagemaker/
│   └── model/inference.py        — SageMaker container entry point
├── argo-cd/
│   ├── namespaces.yaml
│   ├── application.yaml          — AppProject + ApplicationSet (staging + prod)
│   └── airflow-app.yaml          — Airflow Helm Application
└── scripts/bootstrap.sh          — One-time environment setup
```

---

## Utility Design Patterns

### 1. Apprise Alerting Utility (`dags/utils/apprise_notifier.py`)

**Purpose:** Decouple Slack notification logic from DAG code. Any DAG can import `on_failure` and attach it as a callback — no per-DAG boilerplate.

**Credential pattern:**
- Slack webhook URL lives in `Secrets Manager: lead-to-inference/slack`
- Fetched once per Airflow worker process via `@lru_cache` — no repeated API calls
- Zero credentials in DAG code, Airflow Variables, or environment variables

**Exported callables:**

| Callable | Hook | When to use |
|---|---|---|
| `on_failure` | `on_failure_callback` | Attach at DAG level for catch-all failure alerting |
| `on_sla_miss` | `sla_miss_callback` | Attach at DAG level for SLA breach alerts |
| `on_success` | `on_success_callback` | Attach to terminal task for client-facing green signals |

**CloudWatch integration:** `on_failure` also emits a `TaskFailures` custom metric to the `LeadToInference/Airflow` namespace, feeding the CloudWatch dashboard.

---

### 2. dbt Runner Utility (`dags/utils/dbt_runner.py`)

**Purpose:** Wrap dbt CLI invocations as first-class Airflow operators with automatic credential injection and CloudWatch metric emission.

**Credential pattern:**
- Snowflake credentials fetched from `Secrets Manager: lead-to-inference/snowflake` at task execution time
- A `profiles.yml` is written to an ephemeral `/tmp/dbt_profiles/` path scoped to the task pod — destroyed when the pod terminates
- No Snowflake passwords in environment variables or Airflow Connections

**`DbtOperator` parameters:**

| Parameter | Description | Example |
|---|---|---|
| `command` | dbt sub-command | `"build"`, `"run"`, `"test"` |
| `select` | Node selector | `"path:models/staging"`, `"tag:leads"` |
| `exclude` | Node exclusion | `"tag:slow"` |
| `vars` | Runtime dbt variables | `{"lookback_days": 7}` |
| `fail_fast` | Stop on first failure | `True` (default) |

**CloudWatch metric:** Emits `DbtRunDurationSeconds` to `LeadToInference/Airflow` after every execution, enabling the dashboard to track pipeline duration trends.

---

### 3. SageMaker Integration Point

The DAG integrates with SageMaker at two points:

**a) Batch Transform trigger (`trigger_sagemaker_transform` task)**
- Calls `sagemaker:CreateTransformJob` via Boto3 using the IRSA role (no long-lived AWS keys)
- Job name encodes `logical_date` for idempotency and CloudWatch traceability
- Input: `MARTS.LEADS_ENRICHED` unloaded to `s3://lead-to-inference-data/sagemaker/transform-input/`
- Output: scored leads written to `s3://lead-to-inference-data/sagemaker/transform-output/`

**b) Polling (`wait_for_transform` task)**
- Polls `DescribeTransformJob` every 30 seconds
- Raises `RuntimeError` on `Failed` or `Stopped` status, triggering the `on_failure` Slack alert
- Task has a 3-hour `execution_timeout` to prevent zombie tasks

**Data quality gate:** The `dbt_test_quality` task runs `dbt test --select tag:leads` including the custom singular test `assert_lead_quality.sql`. If any assertion fails, the DAG halts before touching SageMaker — preventing low-quality data from polluting inference results.

---

### 4. Security Pattern (Zero Hardcoded Credentials)

| Credential | Location | Access method |
|---|---|---|
| Snowflake password | `Secrets Manager: lead-to-inference/snowflake` | Boto3 in `dbt_runner.py` |
| Slack webhook | `Secrets Manager: lead-to-inference/slack` | Boto3 in `apprise_notifier.py` |
| Airflow fernet key | `Secrets Manager: lead-to-inference/airflow` | Helm `fernetKeySecretName` |
| Airflow metadata DB | `Secrets Manager: lead-to-inference/airflow` | Helm `data.metadataConnection` |
| AWS credentials | IRSA (EKS pod identity) | Automatic via EKS OIDC — no keys |

All secrets are encrypted with a customer-managed KMS key (`alias/lead-to-inference/secrets`) with 30-day deletion protection and automatic annual key rotation.

---

## Deployment

### Prerequisites
- AWS CLI configured with admin-level credentials
- Terraform >= 1.6
- kubectl, Helm 3
- An ECR repository with the inference container image

### First-time setup

```bash
chmod +x scripts/bootstrap.sh
./scripts/bootstrap.sh
```

The bootstrap script:
1. Creates S3 state bucket + DynamoDB lock table
2. Deploys Secrets Manager secrets (you fill in real values after)
3. Deploys EKS cluster (~15 min)
4. Configures kubectl
5. Patches IRSA ARN into Argo CD manifests
6. Applies Argo CD — which then deploys Airflow automatically

### Update secrets with real values

```bash
aws secretsmanager put-secret-value \
  --secret-id lead-to-inference/snowflake \
  --secret-string '{"account":"xyz.us-east-1","user":"svc_airflow","password":"...", ...}'

aws secretsmanager put-secret-value \
  --secret-id lead-to-inference/slack \
  --secret-string '{"webhook_url":"slack://tokenA/tokenB/tokenC"}'
```

### Deploy SageMaker endpoint

```bash
cd terraform/sagemaker
terraform init
terraform apply -var="inference_image_uri=<YOUR_ECR_URI>"
```

---

## DAG Schedule & SLA

| Property | Value |
|---|---|
| Schedule | Daily at 06:00 UTC |
| SLA | 2 hours (fires `on_sla_miss` → Slack) |
| Max active runs | 1 (prevents concurrent runs stomping Snowflake) |
| Retries | 2 per task, exponential backoff (5s base) |
| Catchup | Disabled |

---

## CloudWatch Dashboard: `LeadToInference`

| Widget | Metric | Namespace |
|---|---|---|
| SageMaker p50/p99 latency | `ModelLatency` | `AWS/SageMaker` |
| SageMaker invocations + 5XX errors | `Invocations`, `Invocation5XXErrors` | `AWS/SageMaker` |
| Airflow task success/failure rate | `TaskSuccesses`, `TaskFailures` | `LeadToInference/Airflow` |
| dbt run duration | `DbtRunDurationSeconds` | `LeadToInference/Airflow` |

**Alarms:**
- `sagemaker-endpoint-p99-latency` — fires if p99 > 500ms for 3 consecutive minutes
- `sagemaker-endpoint-invocation-errors` — fires if 5XX errors > 5 in 2 minutes

---

## Local Development

```bash
# Run dbt against a dev Snowflake target
cd dbt
dbt run --target dev --select path:models/staging

# Test the Apprise notifier locally
export AWS_PROFILE=dev
python -c "
from dags.utils.apprise_notifier import _send_notification
_send_notification('Test', 'Hello from local dev')
"

# Run DAG unit tests
pip install pytest apache-airflow
pytest tests/
```
