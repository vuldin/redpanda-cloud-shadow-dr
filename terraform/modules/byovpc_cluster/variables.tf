variable "name" {
  type        = string
  description = "Logical cluster name (operational | operational-dr). Used as the redpanda_cluster name + as a tag on supporting resources."
}

variable "region" {
  type        = string
  description = "AWS region for this BYOC cluster. Must match the customer VPC region."
}

variable "zones" {
  type        = list(string)
  description = "List of AWS availability zone IDs (e.g. [\"use1-az1\", \"use1-az2\", \"use1-az3\"], not the [\"us-east-1a\"] form)."
}

variable "common_prefix" {
  type        = string
  description = "Naming prefix for resources created by the redpanda-byovpc/aws module."
}

variable "vpc_id" {
  type        = string
  description = "Existing customer VPC ID (output from customer_eks module)."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Customer VPC broker-private subnet IDs (output from customer_eks module). Brokers run here."
}

variable "public_subnet_cidrs" {
  type        = list(string)
  description = "CIDRs for public subnets the BYOC module creates inside the customer VPC for control-plane access."
  default     = ["10.10.30.0/24", "10.10.31.0/24", "10.10.32.0/24"]
}

variable "throughput_tier" {
  type        = string
  description = "Redpanda Cloud throughput tier. Floor for this demo is tier-1-aws-v2-arm (smallest non-burst 3-broker tier)."
  default     = "tier-1-aws-v3-arm"
}

variable "admin_user_name" {
  type        = string
  description = "Name of the SCRAM superuser created for admin operations (used by configure-shadowlink.sh)."
  default     = "demo-admin"
}

variable "workload_user_name" {
  type        = string
  description = "Name of the SCRAM workload user created for the demo clients."
  default     = "demo-workload"
}

variable "default_tags" {
  type        = map(string)
  description = "Tags applied to all resources."
  default     = {}
}

variable "condition_tags" {
  type        = map(string)
  description = "Tags used for IAM condition policies (must match cluster creation tags)."
  default     = { "redpanda-managed" = "true" }
}

variable "enable_private_link" {
  type        = bool
  description = "Enable AWS PrivateLink on the cluster + the agent IAM perms (vpce:AllowMultiRegion etc.) needed for cross-region PrivateLink."
  default     = true
}

variable "aws_account_id" {
  type        = string
  description = "AWS account id. Used to build the allowed_principals ARN for the PrivateLink endpoint service."
}
