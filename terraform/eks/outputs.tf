output "cluster_name"     { value = module.eks.cluster_name }
output "cluster_endpoint" { value = module.eks.cluster_endpoint }
output "cluster_arn"      { value = module.eks.cluster_arn }
output "oidc_provider_arn"{ value = module.eks.oidc_provider_arn }
output "airflow_irsa_arn" { value = module.airflow_irsa.iam_role_arn }
output "data_bucket_name" { value = aws_s3_bucket.data.bucket }
output "vpc_id"           { value = module.vpc.vpc_id }
output "private_subnets"  { value = module.vpc.private_subnets }
