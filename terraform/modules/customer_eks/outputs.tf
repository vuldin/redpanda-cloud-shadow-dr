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
  description = "ID of the EKS-private NACL. sim-broker-partition.sh adds/removes a deny rule on this NACL to simulate broker unreachability."
}

output "nat_eip" {
  value = aws_eip.nat.public_ip
}
