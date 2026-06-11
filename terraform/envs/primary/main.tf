/**
 * Primary region (default us-east-1).
 *
 * Provisions:
 *   - One customer-owned VPC + EKS cluster that runs the DR client
 *     workloads in the primary region.
 *   - One Redpanda Cloud BYOC cluster named `operational` (writable in
 *     steady state, source of the forward ShadowLink).
 *
 * Apply this in parallel with envs/secondary/ via scripts/apply-clusters.sh,
 * or independently. Outputs from BOTH envs are consumed by the k8s manifests.
 */

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
    redpanda = {
      source = "redpanda-data/redpanda"
    }
    random = {
      source = "hashicorp/random"
    }
  }
}

provider "aws" {
  region = var.region
}

provider "redpanda" {}

module "customer_eks" {
  source = "../../modules/customer_eks"

  name_prefix                 = var.name_prefix
  region                      = var.region
  vpc_cidr                    = var.vpc_cidr
  eks_private_subnet_cidrs    = var.eks_private_subnet_cidrs
  broker_private_subnet_cidrs = var.broker_private_subnet_cidrs
  public_subnet_cidrs         = var.public_subnet_cidrs
  kubernetes_version          = var.kubernetes_version
  node_instance_type          = var.node_instance_type
  tags                        = var.tags
}

module "byovpc_cluster" {
  source = "../../modules/byovpc_cluster"

  name                = "operational"
  region              = var.region
  zones               = var.zones
  common_prefix       = "${var.name_prefix}-byoc"
  vpc_id              = module.customer_eks.vpc_id
  private_subnet_ids  = module.customer_eks.broker_private_subnet_ids
  public_subnet_cidrs = var.byoc_public_subnet_cidrs
  throughput_tier     = var.throughput_tier
  default_tags        = var.tags
  aws_account_id      = var.aws_account_id
}
