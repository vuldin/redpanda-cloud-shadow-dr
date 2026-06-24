/**
 * customer_eks
 *
 * Creates a VPC + private+public subnets + NAT + IGW + EKS cluster +
 * managed nodegroup. Used by both the primary and secondary regions in
 * this project.
 *
 * The VPC has three subnet pools:
 *   - EKS private subnets: where the DR client workload pods run
 *   - Broker private subnets: passed through to the byovpc_cluster module
 *                             so Redpanda Cloud provisions broker nodes there
 *   - Public subnets:        for NAT egress and an optional public NLB
 *
 * The EKS private subnets get their own NACL (toggled by
 * sim-broker-partition.sh in the proxy project). The BROKER private subnets
 * ALSO get their own dedicated NACL (allow-all in steady state). Both NACLs
 * (eks_nacl_id + broker_nacl_id, exported in outputs.tf) are the levers the
 * WORKING DR network fence uses: the fence is applied at the cluster's Kafka NLB
 * front end, and the Kafka NLB has ENIs in BOTH the broker subnets and the EKS
 * subnets, so scripts/fence.sh flips BOTH NACLs to the failover allowlist on
 * the Kafka LISTENER ports. Redpanda Cloud does not reconcile subnet NACLs
 * (only security groups), so the change survives.
 *
 * NOTE: an earlier design applied the fence only to the broker-subnet NACL on
 * the Kafka NodePorts; live testing DISPROVED it. The per-broker Kafka NLB
 * target groups use preserve_client_ip=false, so the NLB SNATs the client's
 * source IP to a VPC-internal address before the packet reaches the broker;
 * the broker-subnet NACL then sees only a (necessarily allowed) VPC-internal
 * source and lets external clients through. At the NLB front end the client's
 * real source IP is still visible (SNAT only happens on the NLB -> target leg),
 * so a 0.0.0.0/0 deny on the listener ports there actually blocks them.
 */

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

data "aws_availability_zones" "azs" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.azs.names, 0, 3)
  common_tags = merge(var.tags, {
    "project"     = "redpanda-cloud-shadow-dr"
    "name-prefix" = var.name_prefix
  })
}

# -- VPC + IGW + NAT ----------------------------------------------------------

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = merge(local.common_tags, { Name = "${var.name_prefix}-vpc" })
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = merge(local.common_tags, { Name = "${var.name_prefix}-igw" })
}

resource "aws_subnet" "eks_private" {
  count             = 3
  vpc_id            = aws_vpc.this.id
  cidr_block        = var.eks_private_subnet_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags = merge(local.common_tags, {
    Name                              = "${var.name_prefix}-eks-private-${count.index}"
    "kubernetes.io/role/internal-elb" = "1"
  })
}

resource "aws_subnet" "broker_private" {
  count             = 3
  vpc_id            = aws_vpc.this.id
  cidr_block        = var.broker_private_subnet_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags = merge(local.common_tags, {
    Name = "${var.name_prefix}-broker-private-${count.index}"
    # Required by `rpk cloud byoc aws apply` validation -- broker subnets
    # must carry the K8s LB-discovery tag + the redpanda subnet-discovery
    # tag, so the BYOC agent can place internal LBs and find the subnets.
    "kubernetes.io/role/internal-elb" = "1"
    "redpanda.subnet.private"         = "1"
  })
}

resource "aws_subnet" "public" {
  count                   = 3
  vpc_id                  = aws_vpc.this.id
  cidr_block              = var.public_subnet_cidrs[count.index]
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = true
  tags = merge(local.common_tags, {
    Name                     = "${var.name_prefix}-public-${count.index}"
    "kubernetes.io/role/elb" = "1"
  })
}

resource "aws_eip" "nat" {
  domain = "vpc"
  tags   = merge(local.common_tags, { Name = "${var.name_prefix}-nat-eip" })
}

resource "aws_nat_gateway" "this" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id
  tags          = merge(local.common_tags, { Name = "${var.name_prefix}-nat" })
  depends_on    = [aws_internet_gateway.this]
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }
  tags = merge(local.common_tags, { Name = "${var.name_prefix}-rt-public" })
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.this.id
  }
  tags = merge(local.common_tags, { Name = "${var.name_prefix}-rt-private" })
}

resource "aws_route_table_association" "eks_private" {
  count          = 3
  subnet_id      = aws_subnet.eks_private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_route_table_association" "broker_private" {
  count          = 3
  subnet_id      = aws_subnet.broker_private[count.index].id
  route_table_id = aws_route_table.private.id
}

resource "aws_route_table_association" "public" {
  count          = 3
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

# -- EKS NACL on EKS private subnets (sim-broker-partition + DR network fence) --
#
# Toggleable by sim-broker-partition.sh. ALSO one of the two NACLs the DR
# network fence flips: the Kafka NLB has ENIs in the EKS subnets too, so the
# NLB-front-end fence must deny 0.0.0.0/0 on the Kafka listener ports here as
# well as on the broker-subnet NACL below. Allow-all in steady state.

resource "aws_network_acl" "eks_private" {
  vpc_id     = aws_vpc.this.id
  subnet_ids = aws_subnet.eks_private[*].id
  tags = merge(local.common_tags, {
    Name = "${var.name_prefix}-eks-nacl"
    role = "customer-side-nacl-for-sim"
  })
}

resource "aws_network_acl_rule" "ingress_all" {
  network_acl_id = aws_network_acl.eks_private.id
  rule_number    = 100
  egress         = false
  protocol       = "-1"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
}

resource "aws_network_acl_rule" "egress_all" {
  network_acl_id = aws_network_acl.eks_private.id
  rule_number    = 100
  egress         = true
  protocol       = "-1"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
}

# -- Broker NACL on broker private subnets (one of the two DR network fence levers) --
#
# A dedicated NACL on the broker subnets, allow-all in steady state. Redpanda
# Cloud provisions broker NODES into these subnets but does NOT create or
# reconcile a subnet NACL (confirmed in cloudv2: no aws_network_acl resource, no
# NACL-mutating IAM, no reconcile loop -- only security groups are
# Redpanda-managed). So this NACL is the customer's to own.
#
# The WORKING DR network fence is applied at the cluster's Kafka NLB front end.
# Because the Kafka NLB has ENIs in BOTH the broker subnets and the EKS subnets,
# scripts/fence.sh flips THIS NACL together with the EKS NACL above, on the Kafka
# LISTENER ports: allow the Redpanda BYOVPC CIDR + cross-region peer broker-subnet
# CIDRs (keeps the shadow-link drain alive), deny 0.0.0.0/0 (blocks external
# client VPCs), keep allow-all as the last rule (agent return path + admin/proxy).
# Redpanda does not revert it.
#
# Do NOT fence the broker subnet alone on the Kafka NodePorts: the per-broker NLB
# target groups use preserve_client_ip=false, so this subnet only ever sees a
# VPC-internal source after the NLB's SNAT, and an external client produces
# straight through such a deny (disproven live).

resource "aws_network_acl" "broker_private" {
  vpc_id     = aws_vpc.this.id
  subnet_ids = aws_subnet.broker_private[*].id
  tags = merge(local.common_tags, {
    Name = "${var.name_prefix}-broker-nacl"
    role = "broker-subnet-dr-network-fence"
  })
}

resource "aws_network_acl_rule" "broker_ingress_all" {
  network_acl_id = aws_network_acl.broker_private.id
  rule_number    = 100
  egress         = false
  protocol       = "-1"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
}

resource "aws_network_acl_rule" "broker_egress_all" {
  network_acl_id = aws_network_acl.broker_private.id
  rule_number    = 100
  egress         = true
  protocol       = "-1"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
}

# -- EKS cluster + nodegroup --------------------------------------------------

resource "aws_iam_role" "eks_cluster" {
  name = "${var.name_prefix}-eks-cluster-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "eks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "eks_cluster_policy" {
  role       = aws_iam_role.eks_cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_security_group" "eks_cluster" {
  name        = "${var.name_prefix}-eks-cluster-sg"
  description = "EKS cluster security group"
  vpc_id      = aws_vpc.this.id
  tags        = local.common_tags
}

resource "aws_eks_cluster" "this" {
  name     = "${var.name_prefix}-eks"
  role_arn = aws_iam_role.eks_cluster.arn
  version  = var.kubernetes_version

  vpc_config {
    subnet_ids              = concat(aws_subnet.eks_private[*].id, aws_subnet.public[*].id)
    endpoint_private_access = true
    endpoint_public_access  = true
    security_group_ids      = [aws_security_group.eks_cluster.id]
  }

  tags = local.common_tags

  depends_on = [aws_iam_role_policy_attachment.eks_cluster_policy]
}

resource "aws_iam_role" "eks_node" {
  name = "${var.name_prefix}-eks-node-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "eks_worker_node_policy" {
  role       = aws_iam_role.eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy"
}

resource "aws_iam_role_policy_attachment" "eks_cni_policy" {
  role       = aws_iam_role.eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy"
}

resource "aws_iam_role_policy_attachment" "ecr_readonly_policy" {
  role       = aws_iam_role.eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_eks_node_group" "default" {
  cluster_name    = aws_eks_cluster.this.name
  node_group_name = "${var.name_prefix}-default"
  node_role_arn   = aws_iam_role.eks_node.arn
  subnet_ids      = aws_subnet.eks_private[*].id
  instance_types  = [var.node_instance_type]

  scaling_config {
    desired_size = var.node_desired_size
    min_size     = var.node_min_size
    max_size     = var.node_max_size
  }

  tags = local.common_tags

  depends_on = [
    aws_iam_role_policy_attachment.eks_worker_node_policy,
    aws_iam_role_policy_attachment.eks_cni_policy,
    aws_iam_role_policy_attachment.ecr_readonly_policy,
  ]
}
