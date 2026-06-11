/**
 * byovpc_cluster
 *
 * Provisions a Redpanda Cloud BYOC cluster inside an existing customer
 * VPC. Wraps redpanda-data/redpanda-byovpc/aws for the AWS-side prereqs
 * (IAM, S3, DynamoDB, security groups) and creates the matching
 * redpanda_resource_group / redpanda_network / redpanda_cluster
 * resources via the redpanda-data/redpanda provider.
 *
 * Also provisions two SCRAM users on the cluster:
 *   - admin_user_name   : superuser, used by configure-shadowlink.sh
 *   - workload_user_name: regular workload user, used by demo clients
 *
 * Outputs are sized to cover everything downstream scripts need: seed
 * brokers, dataplane API URL, schema registry URL, console URL,
 * Prometheus metrics URL, both SCRAM users' creds, and the BYOC VPC
 * CIDR (used by the customer-side NACL rules that sim-broker-partition
 * toggles).
 */

terraform {
  required_providers {
    redpanda = {
      source = "redpanda-data/redpanda"
    }
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

module "redpanda_byovpc" {
  source = "redpanda-data/redpanda-byovpc/aws"

  region             = var.region
  zones              = var.zones
  common_prefix      = var.common_prefix
  default_tags       = var.default_tags
  condition_tags     = var.condition_tags
  vpc_id             = var.vpc_id
  private_subnet_ids = var.private_subnet_ids
  # In BYOVPC mode (vpc_id != ""), the upstream module's aws_subnet.public
  # resource still has count = length(public_subnet_cidrs), but its
  # local.zones is gated to [] when create_vpc=false -- so passing any
  # non-empty list causes a plan-time element([], i) error. The customer
  # VPC already has its own public subnets (created by customer_eks),
  # so we pass an empty list here.
  public_subnet_cidrs = []

  # PrivateLink is OPTIONAL; VPC peering is the validated client path. When
  # enabled, this adds the agent IAM permissions required for AWS PrivateLink
  # (incl. vpce:AllowMultiRegion + elasticloadbalancing:DescribeListenerAttributes
  # for cross-region PrivateLink).
  enable_private_link = var.enable_private_link
}

resource "random_id" "network_suffix" {
  byte_length = 2
  keepers = {
    # Stable for the lifetime of the resource group. Forcing a new suffix
    # is a recovery move (see comment below).
    rg = "${var.common_prefix}-rg"
  }
}

resource "redpanda_resource_group" "this" {
  name = "${var.common_prefix}-rg"
}

# Network name includes a random 4-hex suffix. The Redpanda Cloud
# control plane sometimes leaves an orphaned cluster + network associated
# when a BYOC apply fails mid-flight (STATE_DELETING_AGENT can hang for
# hours since the agent never came up). On a retry the orphan blocks the
# new cluster via REASON_ONLY_ONE_CLUSTER_PER_NETWORK_ALLOWED -- giving
# this network a fresh name avoids the collision. Old orphans get
# garbage-collected by Cloud control plane eventually.
resource "redpanda_network" "this" {
  name              = "${var.common_prefix}-net-${random_id.network_suffix.hex}"
  resource_group_id = redpanda_resource_group.this.id
  cloud_provider    = "aws"
  region            = var.region
  cluster_type      = "byoc"
  customer_managed_resources = {
    aws = {
      management_bucket = { arn = module.redpanda_byovpc.management_bucket_arn }
      dynamodb_table    = { arn = module.redpanda_byovpc.dynamodb_table_arn }
      vpc               = { arn = module.redpanda_byovpc.vpc_arn }
      # In BYOVPC mode the upstream module's `private_subnet_arns` output
      # is empty because it reads from aws_subnet.private (count=0 when we
      # supply private_subnet_ids). The deprecated `private_subnet_ids`
      # output reads from data.aws_subnet.private which IS populated and
      # returns ARNs JSON-encoded; decoding gives the list we need.
      private_subnets = { arns = jsondecode(module.redpanda_byovpc.private_subnet_ids) }
    }
  }
}

resource "redpanda_cluster" "this" {
  # Suffix from the same random_id used for the network. This avoids
  # name collisions on retry runs when an earlier cluster gets stuck
  # in STATE_DELETING_AGENT (the Redpanda Cloud control plane's BYOC
  # agent teardown sometimes hangs for hours when the agent's K8s
  # cleanup encounters orphan resources). Old name stays in cloud
  # until garbage collection.
  name              = "${var.name}-${random_id.network_suffix.hex}"
  resource_group_id = redpanda_resource_group.this.id
  network_id        = redpanda_network.this.id
  cloud_provider    = "aws"
  region            = var.region
  cluster_type      = "byoc"
  connection_type   = "private"
  throughput_tier   = var.throughput_tier
  zones             = var.zones
  allow_deletion    = true

  # AWS PrivateLink endpoint service. PrivateLink is OPTIONAL here; VPC peering
  # is the validated client path. The provider (v2.0.0) does NOT expose
  # `supported_regions`, so cross-region is enabled separately via a Cloud API
  # PATCH after apply, if PrivateLink is used. This block establishes the
  # endpoint service + the in-region access path.
  aws_private_link = var.enable_private_link ? {
    enabled            = true
    connect_console    = false
    allowed_principals = ["arn:aws:iam::${var.aws_account_id}:root"]
  } : null

  tags = merge(var.default_tags, {
    "managed-by" = "terraform"
    "project"    = "redpanda-cloud-shadow-dr"
    "cluster"    = var.name
  })
  customer_managed_resources = {
    aws = {
      agent_instance_profile                       = { arn = module.redpanda_byovpc.agent_instance_profile_arn }
      connectors_node_group_instance_profile       = { arn = module.redpanda_byovpc.connectors_node_group_instance_profile_arn }
      redpanda_node_group_instance_profile         = { arn = module.redpanda_byovpc.redpanda_node_group_instance_profile_arn }
      redpanda_connect_node_group_instance_profile = { arn = module.redpanda_byovpc.redpanda_connect_node_group_instance_profile_arn }
      utility_node_group_instance_profile          = { arn = module.redpanda_byovpc.utility_node_group_instance_profile_arn }
      k8s_cluster_role                             = { arn = module.redpanda_byovpc.k8s_cluster_role_arn }
      redpanda_agent_security_group                = { arn = module.redpanda_byovpc.redpanda_agent_security_group_arn }
      connectors_security_group                    = { arn = module.redpanda_byovpc.connectors_security_group_arn }
      redpanda_connect_security_group              = { arn = module.redpanda_byovpc.redpanda_connect_security_group_arn }
      redpanda_node_group_security_group           = { arn = module.redpanda_byovpc.redpanda_node_group_security_group_arn }
      utility_security_group                       = { arn = module.redpanda_byovpc.utility_security_group_arn }
      cluster_security_group                       = { arn = module.redpanda_byovpc.cluster_security_group_arn }
      node_security_group                          = { arn = module.redpanda_byovpc.node_security_group_arn }
      cloud_storage_bucket                         = { arn = module.redpanda_byovpc.cloud_storage_bucket_arn }
      permissions_boundary_policy                  = { arn = module.redpanda_byovpc.permissions_boundary_policy_arn }
    }
  }
}

# User + ACL provisioning has been MOVED OUT of this module and into the
# byoc_users module, which is applied from a K8s Job INSIDE the customer
# EKS cluster (where the BYOC cluster's private API IS reachable via VPC
# peering). See scripts/bootstrap-byoc-users.sh.

