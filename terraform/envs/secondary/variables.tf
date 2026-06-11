variable "name_prefix" {
  type    = string
  default = "cloud-shadow-dr-sec"
  # Keep <= 24 chars: the BYOVPC module appends "-byoc-<role>-" and the AWS
  # provider caps IAM-role name_prefix at 38 (e.g. "<prefix>-byoc-connect-").
  validation {
    condition     = length(var.name_prefix) <= 24
    error_message = "name_prefix must be <= 24 characters (BYOVPC IAM-role name_prefix cap of 38)."
  }
}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "zones" {
  type        = list(string)
  description = "AZ IDs in the form usw2-az1, NOT us-west-2a. Three required."
  default     = ["usw2-az1", "usw2-az2", "usw2-az3"]
}

variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"
}

variable "eks_private_subnet_cidrs" {
  type    = list(string)
  default = ["10.20.0.0/24", "10.20.1.0/24", "10.20.2.0/24"]
}

variable "broker_private_subnet_cidrs" {
  type    = list(string)
  default = ["10.20.10.0/24", "10.20.11.0/24", "10.20.12.0/24"]
}

variable "public_subnet_cidrs" {
  type    = list(string)
  default = ["10.20.20.0/24", "10.20.21.0/24", "10.20.22.0/24"]
}

variable "byoc_public_subnet_cidrs" {
  type    = list(string)
  default = ["10.20.30.0/24", "10.20.31.0/24", "10.20.32.0/24"]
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
