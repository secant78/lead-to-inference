terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.40" }
  }
  backend "s3" {
    bucket         = "lead-to-inference-tfstate"
    key            = "sagemaker/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "lead-to-inference-tflock"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = { Project = "lead-to-inference", ManagedBy = "terraform" }
  }
}

data "terraform_remote_state" "eks" {
  backend = "s3"
  config = {
    bucket = "lead-to-inference-tfstate"
    key    = "eks/terraform.tfstate"
    region = var.aws_region
  }
}

# ── IAM role for SageMaker ────────────────────────────────────────────────────
resource "aws_iam_role" "sagemaker" {
  name = "lead-to-inference-sagemaker"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "sagemaker.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "sagemaker_full" {
  role       = aws_iam_role.sagemaker.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSageMakerFullAccess"
}

resource "aws_iam_role_policy_attachment" "sagemaker_s3" {
  role       = aws_iam_role.sagemaker.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonS3FullAccess"
}

# ── SageMaker Model ───────────────────────────────────────────────────────────
resource "aws_sagemaker_model" "lead_scorer" {
  name               = "lead-scorer-${var.model_version}"
  execution_role_arn = aws_iam_role.sagemaker.arn

  primary_container {
    image          = var.inference_image_uri
    model_data_url = "s3://${data.terraform_remote_state.eks.outputs.data_bucket_name}/models/lead-scorer/model.tar.gz"

    environment = {
      SAGEMAKER_PROGRAM         = "inference.py"
      SAGEMAKER_SUBMIT_DIRECTORY = "/opt/ml/code"
    }
  }
}

# ── SageMaker Endpoint Config ─────────────────────────────────────────────────
resource "aws_sagemaker_endpoint_configuration" "lead_scorer" {
  name = "lead-scorer-config-${var.model_version}"

  production_variants {
    variant_name           = "primary"
    model_name             = aws_sagemaker_model.lead_scorer.name
    initial_instance_count = var.endpoint_instance_count
    instance_type          = var.endpoint_instance_type
    initial_variant_weight = 1
  }

  data_capture_config {
    enable_capture              = true
    initial_sampling_percentage = 20
    destination_s3_uri          = "s3://${data.terraform_remote_state.eks.outputs.data_bucket_name}/sagemaker/data-capture"

    capture_options {
      capture_mode = "Input"
    }
    capture_options {
      capture_mode = "Output"
    }
  }
}

# ── SageMaker Endpoint ────────────────────────────────────────────────────────
resource "aws_sagemaker_endpoint" "lead_scorer" {
  name                 = "lead-scorer"
  endpoint_config_name = aws_sagemaker_endpoint_configuration.lead_scorer.name

  lifecycle {
    create_before_destroy = true
  }
}

# ── CloudWatch Dashboard ──────────────────────────────────────────────────────
resource "aws_cloudwatch_dashboard" "lead_to_inference" {
  dashboard_name = "LeadToInference"

  dashboard_body = templatefile("${path.module}/dashboard.tftpl", {
    region        = var.aws_region
    endpoint_name = aws_sagemaker_endpoint.lead_scorer.name
  })
}

# ── CloudWatch Alarms ─────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "endpoint_latency_p99" {
  alarm_name          = "sagemaker-endpoint-p99-latency"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "ModelLatency"
  namespace           = "AWS/SageMaker"
  period              = 60
  statistic           = "p99"
  threshold           = 500  # milliseconds
  alarm_description   = "SageMaker endpoint p99 latency exceeded 500ms"
  treat_missing_data  = "notBreaching"

  dimensions = {
    EndpointName  = aws_sagemaker_endpoint.lead_scorer.name
    VariantName   = "primary"
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "endpoint_errors" {
  alarm_name          = "sagemaker-endpoint-invocation-errors"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "Invocation5XXErrors"
  namespace           = "AWS/SageMaker"
  period              = 60
  statistic           = "Sum"
  threshold           = 5
  alarm_description   = "SageMaker endpoint returning 5XX errors"
  treat_missing_data  = "notBreaching"

  dimensions = {
    EndpointName = aws_sagemaker_endpoint.lead_scorer.name
    VariantName  = "primary"
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
}

resource "aws_sns_topic" "alerts" {
  name              = "lead-to-inference-alerts"
  kms_master_key_id = "alias/aws/sns"
}
