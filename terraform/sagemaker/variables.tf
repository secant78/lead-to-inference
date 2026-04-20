variable "aws_region"              { type = string; default = "us-east-1" }
variable "model_version"           { type = string; default = "v1" }
variable "endpoint_instance_type"  { type = string; default = "ml.m5.xlarge" }
variable "endpoint_instance_count" { type = number; default = 1 }
variable "inference_image_uri" {
  description = "ECR URI for the SageMaker inference container"
  type        = string
}
