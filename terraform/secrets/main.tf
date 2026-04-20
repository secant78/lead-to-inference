terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.40" }
  }
  backend "s3" {
    bucket         = "lead-to-inference-tfstate"
    key            = "secrets/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "lead-to-inference-tflock"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
}

# ── KMS key — all secrets encrypted with a customer-managed key ───────────────
resource "aws_kms_key" "secrets" {
  description             = "CMK for lead-to-inference secrets"
  deletion_window_in_days = 30
  enable_key_rotation     = true
}

resource "aws_kms_alias" "secrets" {
  name          = "alias/lead-to-inference/secrets"
  target_key_id = aws_kms_key.secrets.key_id
}

# ── Snowflake credentials ─────────────────────────────────────────────────────
resource "aws_secretsmanager_secret" "snowflake" {
  name                    = "lead-to-inference/snowflake"
  description             = "Snowflake connection credentials for dbt and Airflow"
  kms_key_id              = aws_kms_key.secrets.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret_version" "snowflake" {
  secret_id = aws_secretsmanager_secret.snowflake.id
  # Populated out-of-band; placeholder prevents Terraform drift errors
  secret_string = jsonencode({
    account   = "REPLACE_ME"
    user      = "REPLACE_ME"
    password  = "REPLACE_ME"
    role      = "TRANSFORMER"
    warehouse = "COMPUTE_WH"
    database  = "LEADS_DB"
    schema    = "RAW"
  })

  lifecycle {
    ignore_changes = [secret_string]
  }
}

# ── Slack / Apprise webhook ───────────────────────────────────────────────────
resource "aws_secretsmanager_secret" "slack" {
  name                    = "lead-to-inference/slack"
  description             = "Slack webhook URL for Apprise pipeline alerting"
  kms_key_id              = aws_kms_key.secrets.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret_version" "slack" {
  secret_id     = aws_secretsmanager_secret.slack.id
  secret_string = jsonencode({ webhook_url = "REPLACE_ME" })
  lifecycle { ignore_changes = [secret_string] }
}

# ── Airflow Fernet key + metadata DB password ─────────────────────────────────
resource "aws_secretsmanager_secret" "airflow" {
  name                    = "lead-to-inference/airflow"
  description             = "Airflow fernet key and metadata DB credentials"
  kms_key_id              = aws_kms_key.secrets.arn
  recovery_window_in_days = 30
}

resource "aws_secretsmanager_secret_version" "airflow" {
  secret_id = aws_secretsmanager_secret.airflow.id
  secret_string = jsonencode({
    fernet_key          = "REPLACE_ME"
    metadata_db_host    = "REPLACE_ME"
    metadata_db_user    = "airflow"
    metadata_db_password = "REPLACE_ME"
  })
  lifecycle { ignore_changes = [secret_string] }
}

variable "aws_region" { type = string; default = "us-east-1" }
