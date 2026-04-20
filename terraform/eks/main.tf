data "aws_availability_zones" "available" {}
data "aws_eks_cluster_auth" "cluster" { name = module.eks.cluster_name }

# ── VPC ────────────────────────────────────────────────────────────────────────
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.7"

  name = "${var.cluster_name}-vpc"
  cidr = var.vpc_cidr

  azs             = slice(data.aws_availability_zones.available.names, 0, 3)
  private_subnets = var.private_subnets
  public_subnets  = var.public_subnets

  enable_nat_gateway   = true
  single_nat_gateway   = false  # HA: one per AZ
  enable_dns_hostnames = true
  enable_dns_support   = true

  # Required tags for EKS to discover subnets for load balancers
  public_subnet_tags = {
    "kubernetes.io/role/elb"                        = 1
    "kubernetes.io/cluster/${var.cluster_name}"     = "shared"
  }
  private_subnet_tags = {
    "kubernetes.io/role/internal-elb"               = 1
    "kubernetes.io/cluster/${var.cluster_name}"     = "shared"
  }
}

# ── EKS Cluster ───────────────────────────────────────────────────────────────
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.8"

  cluster_name    = var.cluster_name
  cluster_version = var.cluster_version

  vpc_id                         = module.vpc.vpc_id
  subnet_ids                     = module.vpc.private_subnets
  cluster_endpoint_public_access = true

  # Enable IRSA so pods can assume IAM roles
  enable_irsa = true

  # Core add-ons
  cluster_addons = {
    coredns                = { most_recent = true }
    kube-proxy             = { most_recent = true }
    vpc-cni                = { most_recent = true }
    aws-ebs-csi-driver     = { most_recent = true }
  }

  eks_managed_node_groups = {
    airflow = {
      name            = "airflow-workers"
      instance_types  = [var.node_instance_type]
      min_size        = var.node_min_size
      max_size        = var.node_max_size
      desired_size    = var.node_desired_size
      capacity_type   = "ON_DEMAND"

      labels = { role = "airflow" }

      taints = []

      block_device_mappings = {
        xvda = {
          device_name = "/dev/xvda"
          ebs = {
            volume_size           = 100
            volume_type           = "gp3"
            encrypted             = true
            delete_on_termination = true
          }
        }
      }
    }
  }
}

# ── IRSA: Airflow pods → Secrets Manager + SageMaker ─────────────────────────
module "airflow_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.37"

  role_name = "${var.cluster_name}-airflow-irsa"

  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["airflow:airflow-worker", "airflow:airflow-scheduler"]
    }
  }

  role_policy_arns = {
    secrets   = aws_iam_policy.airflow_secrets.arn
    sagemaker = aws_iam_policy.airflow_sagemaker.arn
    s3        = aws_iam_policy.airflow_s3.arn
  }
}

resource "aws_iam_policy" "airflow_secrets" {
  name        = "${var.cluster_name}-airflow-secrets"
  description = "Allow Airflow pods to read pipeline credentials from Secrets Manager"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
      Resource = "arn:aws:secretsmanager:${var.aws_region}:*:secret:lead-to-inference/*"
    }]
  })
}

resource "aws_iam_policy" "airflow_sagemaker" {
  name        = "${var.cluster_name}-airflow-sagemaker"
  description = "Allow Airflow to trigger SageMaker batch transform jobs"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "sagemaker:CreateTransformJob",
        "sagemaker:DescribeTransformJob",
        "sagemaker:StopTransformJob",
        "sagemaker:ListTransformJobs",
      ]
      Resource = "*"
    }]
  })
}

resource "aws_iam_policy" "airflow_s3" {
  name        = "${var.cluster_name}-airflow-s3"
  description = "Allow Airflow access to the pipeline data bucket"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:DeleteObject"]
      Resource = [
        "arn:aws:s3:::lead-to-inference-data",
        "arn:aws:s3:::lead-to-inference-data/*",
      ]
    }]
  })
}

# ── Argo CD namespace + Helm release ─────────────────────────────────────────
resource "kubernetes_namespace" "argocd" {
  metadata { name = "argocd" }
  depends_on = [module.eks]
}

resource "helm_release" "argocd" {
  name       = "argocd"
  repository = "https://argoproj.github.io/argo-helm"
  chart      = "argo-cd"
  version    = "6.7.14"
  namespace  = kubernetes_namespace.argocd.metadata[0].name

  set {
    name  = "server.service.type"
    value = "LoadBalancer"
  }

  depends_on = [kubernetes_namespace.argocd]
}

# ── Airflow namespace (Argo CD will manage the Helm release) ──────────────────
resource "kubernetes_namespace" "airflow" {
  metadata {
    name = "airflow"
    labels = { "argocd.argoproj.io/managed-by" = "argocd" }
  }
  depends_on = [module.eks]
}

# ── S3 bucket for pipeline data and dbt artifacts ────────────────────────────
resource "aws_s3_bucket" "data" {
  bucket        = "lead-to-inference-data"
  force_destroy = false
}

resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "aws:kms" }
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
