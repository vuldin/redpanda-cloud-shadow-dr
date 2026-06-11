variable "name_prefix" {
  type        = string
  description = "Name prefix applied to VPC, EKS, IAM, and tag resources."
}

variable "region" {
  type        = string
  description = "AWS region for this customer EKS stack."
}

variable "vpc_cidr" {
  type        = string
  description = "VPC CIDR block. Must be large enough to fit 3 EKS subnets + 3 broker subnets + 3 public subnets."
  default     = "10.10.0.0/16"
}

variable "eks_private_subnet_cidrs" {
  type        = list(string)
  description = "CIDRs for EKS worker private subnets (3, one per AZ)."
  default     = ["10.10.0.0/24", "10.10.1.0/24", "10.10.2.0/24"]
}

variable "broker_private_subnet_cidrs" {
  type        = list(string)
  description = "CIDRs for BYOC broker private subnets (3, one per AZ). Must be /24."
  default     = ["10.10.10.0/24", "10.10.11.0/24", "10.10.12.0/24"]
}

variable "public_subnet_cidrs" {
  type        = list(string)
  description = "CIDRs for public subnets (3, one per AZ). BYOC module additionally creates its own public subnets inside the same VPC; keep ranges non-overlapping."
  default     = ["10.10.20.0/24", "10.10.21.0/24", "10.10.22.0/24"]
}

variable "kubernetes_version" {
  type        = string
  description = "EKS Kubernetes version."
  default     = "1.30"
}

variable "node_instance_type" {
  type        = string
  description = "EC2 instance type for the EKS nodegroup. m6i.large is the smallest viable for the DR client workloads."
  default     = "m6i.large"
}

variable "node_desired_size" {
  type    = number
  default = 2
}

variable "node_min_size" {
  type    = number
  default = 2
}

variable "node_max_size" {
  type    = number
  default = 4
}

variable "tags" {
  type    = map(string)
  default = {}
}
