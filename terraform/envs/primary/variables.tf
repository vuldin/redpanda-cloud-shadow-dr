variable "name_prefix" {
  type    = string
  default = "cloud-shadow-dr-pri"
  # Keep <= 24 chars: the BYOVPC module appends "-byoc-<role>-" and the AWS
  # provider caps IAM-role name_prefix at 38 (e.g. "<prefix>-byoc-connect-").
  validation {
    condition     = length(var.name_prefix) <= 24
    error_message = "name_prefix must be <= 24 characters (BYOVPC IAM-role name_prefix cap of 38)."
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "zones" {
  type        = list(string)
  description = "AZ IDs in the form use1-az1, NOT us-east-1a. Three required."
  default     = ["use1-az1", "use1-az2", "use1-az3"]
}

variable "vpc_cidr" {
  type    = string
  default = "10.10.0.0/16"
}

variable "eks_private_subnet_cidrs" {
  type    = list(string)
  default = ["10.10.0.0/24", "10.10.1.0/24", "10.10.2.0/24"]
}

variable "broker_private_subnet_cidrs" {
  type    = list(string)
  default = ["10.10.10.0/24", "10.10.11.0/24", "10.10.12.0/24"]
}

variable "public_subnet_cidrs" {
  type    = list(string)
  default = ["10.10.20.0/24", "10.10.21.0/24", "10.10.22.0/24"]
}

variable "byoc_public_subnet_cidrs" {
  type        = list(string)
  description = "CIDRs the redpanda-byovpc/aws module creates inside the customer VPC."
  default     = ["10.10.30.0/24", "10.10.31.0/24", "10.10.32.0/24"]
}

variable "kubernetes_version" {
  type    = string
  default = "1.30"
}

variable "node_instance_type" {
  type    = string
  default = "m6i.large"
}

variable "throughput_tier" {
  type    = string
  default = "tier-1-aws-v3-arm"
}

variable "tags" {
  type    = map(string)
  default = {}
}

variable "aws_account_id" {
  type        = string
  description = "AWS account id, for the PrivateLink endpoint service allowed_principals ARN."
}
