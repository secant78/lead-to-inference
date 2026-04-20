#!/usr/bin/env bash
# bootstrap.sh — One-time environment setup for the Lead-to-Inference platform.
# Run this from a machine with AWS credentials, Terraform, kubectl, and Helm installed.
set -euo pipefail

AWS_REGION="us-east-1"
AWS_ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
CLUSTER_NAME="lead-to-inference"
STATE_BUCKET="lead-to-inference-tfstate"
LOCK_TABLE="lead-to-inference-tflock"

echo "==> [1/6] Bootstrap S3 state bucket and DynamoDB lock table"
aws s3api create-bucket \
  --bucket "$STATE_BUCKET" \
  --region "$AWS_REGION" \
  --create-bucket-configuration LocationConstraint="$AWS_REGION" 2>/dev/null || true

aws s3api put-bucket-versioning \
  --bucket "$STATE_BUCKET" \
  --versioning-configuration Status=Enabled

aws s3api put-bucket-encryption \
  --bucket "$STATE_BUCKET" \
  --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"aws:kms"}}]}'

aws dynamodb create-table \
  --table-name "$LOCK_TABLE" \
  --attribute-definitions AttributeName=LockID,AttributeType=S \
  --key-schema AttributeName=LockID,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST \
  --region "$AWS_REGION" 2>/dev/null || true

echo "==> [2/6] Deploy Secrets Manager secrets (values must be updated manually)"
cd terraform/secrets
terraform init -upgrade
terraform apply -auto-approve
cd ../..

echo "==> [3/6] Deploy EKS cluster (takes ~15 minutes)"
cd terraform/eks
terraform init -upgrade
terraform apply -auto-approve
AIRFLOW_IRSA_ARN=$(terraform output -raw airflow_irsa_arn)
cd ../..

echo "==> [4/6] Configure kubectl"
aws eks update-kubeconfig \
  --name "$CLUSTER_NAME" \
  --region "$AWS_REGION"

echo "==> [5/6] Patch Argo CD Application with IRSA ARN"
sed -i "s|REPLACE_WITH_TERRAFORM_OUTPUT_airflow_irsa_arn|$AIRFLOW_IRSA_ARN|g" \
  argo-cd/airflow-app.yaml

echo "==> [6/6] Apply Argo CD manifests (Argo CD then manages everything else)"
kubectl apply -f argo-cd/namespaces.yaml
kubectl apply -f argo-cd/application.yaml
kubectl apply -f argo-cd/airflow-app.yaml

echo ""
echo "✅  Bootstrap complete."
echo "    Argo CD will now deploy Airflow. Check status with:"
echo "    kubectl -n argocd get applications"
echo ""
echo "    Next steps:"
echo "    1. Update secrets in Secrets Manager (Snowflake, Slack, Airflow fernet key)"
echo "    2. Push your inference model to: s3://lead-to-inference-data/models/lead-scorer/model.tar.gz"
echo "    3. Set inference_image_uri in terraform/sagemaker/variables.tf and run terraform apply"
