# 0001: Dual-read consumers + explicit producer switch for client-transparent DR failover

Status: accepted
Date: 2026-06-05

## Context

The goal is for a Kafka client to keep producing and consuming through a
cross-region failover from a primary Redpanda cluster to a Shadowing replica,
with **no restart and no config change**, and with zero data loss, on real
BYOVPC clusters.

The first approach considered was "multi-seed client + network fence":
configure each client once with both clusters' seed brokers and never reconfigure
it, and use a network fence to make exactly one cluster client-reachable at a time
(the fence is the redirect). Testing disproved it for the no-restart requirement:

- A long-lived consumer that rides through the promote stalls on
  `UNKNOWN_TOPIC_ID` because the shadow assigns a new topic ID; it recovers only
  on restart, which fails the no-restart gate (confirmed for franz-go and the
  librdkafka family).
- A network fence is both incomplete by default (applied at the Kafka NLB front
  end -- the NACLs of every subnet the NLB has ENIs in, which in BYOVPC spans the
  broker AND EKS subnets -- it must cover every Kafka listener port, not just the
  bootstrap 9092) and fundamentally unable to do producer-only blocking (it is
  L3/L4), so it conflicts with a consumer that must keep reading both clusters.
- A producer relying on the client library's own multi-bootstrap failover is slow
  (about 60s) to move to a second cluster.

## Decision

Adopt **the dual-read + explicit-switch approach**, implemented as deploy-time
application code/config (never a client-library change, never a during-failure
action):

- **Consumers read BOTH clusters concurrently** (one single-cluster consumer per
  cluster) and de-duplicate delivered records by an application key. Because
  Shadowing is offset-preserving, the same record has the same
  `(partition, offset)` on both clusters; no consumer ever rides through a
  promote, so there is no topic-ID stall and no librdkafka truncation-skip
  exposure. On failover the dead cluster's reader goes quiet and the live one
  keeps delivering (RTO ~0). De-dup by an application key (a record `seq`), not by
  `(partition, offset)`, so a producer that rewinds and re-produces is still
  de-duplicated. Each reader uses a DISTINCT consumer group
  (`<group>-primary` / `<group>-secondary`), never one shared group: the shadow
  link replicates all consumer-group offsets, so a shared group lets the primary
  reader's committed offset clobber the secondary reader's position and skip
  records after a promote (silent loss) -- see findings.md S10.
- **Producers switch clusters explicitly and rewind.** Write to the primary;
  after N consecutive delivery failures, switch to the secondary and re-send from
  the last acknowledged record. Use a SHORT primary timeout (detect failure fast)
  and a LONG secondary timeout (records re-produced while the secondary is still a
  read-only shadow must retry through the promote, or they are lost). Two
  variants: sticky (switch once and stay; operator-directed failback) and
  alternating (follow whichever cluster is reachable; automatic failback).
- **Promotion** uses the Redpanda dataplane shadow-link FailOver, after draining
  the link to lag 0 for RPO 0.
- **No steady-state network fence.** Consumers must reach both clusters at all
  times, so the shadow is not fenced from clients. The only legitimate job left
  for a fence is stopping the OLD primary from accepting writes after failover,
  which is a write-path, broker-side concern (below).
- **Two credential models**, selectable at deploy time: identical SCRAM on both
  clusters, or one mTLS client cert trusted by both.
- **Test to disprove.** Instrument silent data loss explicitly; a client passes
  only with a measured zero-loss result, not because it "kept going."

## Consequences

- The required client change (a dual-read consumer + dedup, a small connect
  timeout, an explicit-switch producer) is deploy-time work, set once, and is the
  same shape across engines.
- A complete broker-side write-admission fence (the split-brain guarantee, and
  RPO=0 on a partial failure) is not achievable by the customer in a managed
  BYOVPC and is a Redpanda Cloud capability that is not yet generally available. The
  harness measures exactly what the NLB-front-end fence achieves (it does block
  external client VPCs, verified live, by denying 0.0.0.0/0 on the Kafka listener
  ports at the NLB ingress where the client's real source IP is still visible)
  and what still requires the broker-side fence.
- Failback: the CONSUMER fails back automatically (dual-read, no restart, 0
  loss), and the cluster-side reverse-link / drain / promote is automated by
  `failback.sh`. The PRODUCER must be QUIESCED before the failback drain to be
  0-loss (a planned producer restart; the consumer does not restart) -- a
  continuously-writing producer loses a tail of records during the failback
  topology churn (measured), which only a broker-side write-admission fence could
  prevent without quiescing.

## Rejected alternatives

- **Multi-seed client + network fence** (above): disproven for the
  no-restart requirement (topic-ID stall on long-lived consumers; the fence
  cannot do producer-only blocking and conflicts with dual-read consumers).
- **Kafka-aware proxy:** adds latency in the critical path, is a customer-managed
  dependency, and does not remove the underlying topic-ID/credential problems.
- **Shared-SAN cert + DNS CNAME flip:** depends on cluster-cert SANs and
  split-horizon DNS the customer does not fully control in BYOVPC, and is at the
  mercy of DNS TTL + client cache.
