variable "cluster_api_url" {
  type        = string
  description = "Cluster API URL (https://api-...byoc.prd.cloud.redpanda.com). Must be reachable from the terraform host."
}

variable "admin_user_name" {
  type    = string
  default = "demo-admin"
}

variable "admin_password" {
  type      = string
  sensitive = true
}

variable "workload_user_name" {
  type    = string
  default = "demo-workload"
}

variable "workload_password" {
  type      = string
  sensitive = true
}
