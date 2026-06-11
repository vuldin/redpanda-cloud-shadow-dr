output "cluster_id" {
  value = redpanda_cluster.this.id
}

output "cluster_name" {
  value = redpanda_cluster.this.name
}

output "network_id" {
  value = redpanda_network.this.id
}

output "resource_group_id" {
  value = redpanda_resource_group.this.id
}

# Kafka API: list of seed brokers (host:port), TLS+SASL endpoint.
# The broker addresses clients connect to.
output "seed_brokers" {
  value = try(redpanda_cluster.this.kafka_api.seed_brokers, [])
}

# Cluster API URL. Hosts the cluster admin endpoints
# (redpanda.core.admin.v2.ShadowLinkService etc.). This is the dataplane
# admin API used by configure-shadowlink.sh / failover.sh for
# FailOver / GetShadowLink / DeleteShadowLink RPCs.
output "dataplane_api_url" {
  value = redpanda_cluster.this.cluster_api_url
}

# Schema Registry URL on this BYOC cluster.
output "schema_registry_url" {
  value = try(redpanda_cluster.this.schema_registry.url, "")
}

# Redpanda Console URL. Optional for the demo (you can open it directly
# in a browser to inspect cluster state).
output "console_url" {
  value = try(redpanda_cluster.this.redpanda_console.url, "")
}

# Prometheus metrics URL. Used by Prometheus' additionalScrapeConfigs
# in kube-prometheus-stack-values.yaml to pull broker metrics into the
# kube-prom-stack of each region.
output "metrics_url" {
  value = try(redpanda_cluster.this.prometheus.url, "")
}

# SCRAM users are no longer provisioned here. See byoc_users module +
# scripts/bootstrap-byoc-users.sh. The admin_user_name / workload_user_name
# inputs to this module are still surfaced so the bootstrap script can
# stay in sync with what the rest of the demo expects.
output "admin_user_name" {
  value = var.admin_user_name
}

output "workload_user_name" {
  value = var.workload_user_name
}

# The Redpanda-managed broker subnet IDs (passed through from the
# customer_eks module). Used by the customer-side NACL rules that
# sim-broker-partition.sh adds for broker-unreachability simulation.
output "broker_subnet_ids" {
  value = var.private_subnet_ids
}
