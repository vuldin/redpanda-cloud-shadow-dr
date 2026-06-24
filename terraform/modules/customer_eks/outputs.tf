output "vpc_id" {
  value = aws_vpc.this.id
}

output "vpc_cidr" {
  value = aws_vpc.this.cidr_block
}

output "eks_cluster_name" {
  value = aws_eks_cluster.this.name
}

output "eks_cluster_endpoint" {
  value = aws_eks_cluster.this.endpoint
}

output "eks_private_subnet_ids" {
  value = aws_subnet.eks_private[*].id
}

output "broker_private_subnet_ids" {
  value = aws_subnet.broker_private[*].id
}

output "public_subnet_ids" {
  value = aws_subnet.public[*].id
}

output "azs" {
  value = local.azs
}

output "eks_nacl_id" {
  value       = aws_network_acl.eks_private.id
  description = "ID of the EKS-private NACL. sim-broker-partition.sh adds/removes a deny rule on this NACL to simulate broker unreachability. ALSO one of the two NACLs the DR network fence flips: the Kafka NLB has ENIs in the EKS subnets too, so scripts/fence.sh applies the failover allowlist here in addition to broker_nacl_id."
}

output "broker_nacl_id" {
  value       = aws_network_acl.broker_private.id
  description = "ID of the broker-subnet NACL. One of the TWO NACLs the WORKING DR network fence flips (with eks_nacl_id): the fence is at the Kafka NLB front end, whose ENIs span the broker AND EKS subnets, so scripts/fence.sh sets the failover allowlist on the Kafka listener ports on both. Steady state is allow-all. Customer-owned in BYOVPC; Redpanda does not reconcile it."
}

output "nat_eip" {
  value = aws_eip.nat.public_ip
}
