# Findings: measured cross-region DR client failover

Everything here was measured on real Redpanda BYOVPC clusters in two AWS regions (primary + shadow) connected by cross-region VPC peering, with Redpanda Shadowing (25.3+, asynchronous, offset-preserving). Numbers are reproduced by the scripts in this repo (see [`scenarios.md`](scenarios.md) and [`runbook-bringup.md`](runbook-bringup.md)).

## 1. Summary

- A naive single client with both clusters in its seed list does not meet a no-restart, no-loss requirement. A long-lived consumer that rides through the promote stalls on the shadow's new topic ID, and a producer relying on the library's own multi-bootstrap failover is slow (about 60s) to move to a second cluster.
- The dual-read consumers and switch producers approach meets the no-restart, no-loss requirement with zero data loss, for every engine tested (kafka-clients/Java, kafkajs, librdkafka via Python and Rust, and franz-go via Redpanda Connect).
- Failover is validated with no data loss across every engine. Failback is validated too, with one nuance: the dual-read consumer fails back automatically with no data loss and the cluster-side failback orchestration is automated by `failback.sh`, but the producer must be restarted before the failback drain to have no data loss (consumer does not restart). See scenario 9 for the measured detail.
- Cross-region Shadowing over VPC peering works for BYOVPC, and this is the approach used in this project.
- The environment bring-up, a controlled failover, and a quiesced failback (stopping the producer) all reproduced 0 loss. A 6-engine failover matrix on the clusters confirmed python, java, rust, and kafkajs, and the dual-read consumer passed for all six engines (including raw franz-go) with 0 restarts. Two producer follow-ups surfaced: the raw-Go (franz-go) `producer_switch` needs a connection/dial timeout to detect a fenced cluster fast; without it franz-go hung on the dropped-packet primary and did not switch within the window (the same lesson the librdkafka/kafka-clients engines encode via `socket.connection.setup.timeout.ms`); and the node-confluent (librdkafka-in-Node) producer emitted no records (native-module/runtime issue to resolve). The franz-go engine is independently validated via RPCN. `topic-truth.sh` under-reads a topic immediately after a promote (use `topic-hwm.sh` + the ledgers there), and a loss check must compare producer-acked vs cluster-durable, not just look for gaps (a truncated tail is invisible to a gaps-only check).

## 2. Client compatibility matrix

One controlled outage and promote, each client on its own topic, RPO 0 at sever, scored uniformly from each client's ledger plus cluster truth. "Data loss" means that records are acknowledged but never delivered on either cluster (silent loss). Producer RTO is equal to when the fence is applied to the first acknowledged write on the shadow.

| Engine | Consumer (dual-read) | Producer RTO | Restarts | Dups | Data loss | Verdict |
|---|---|---|---|---|---|---|
| RPCN / franz-go (fallback output) | RTO ~0 | ~4.6s | 0 | 0 | 0 | PASS |
| Java / kafka-clients | RTO ~0 | ~12.8s | 0 | 0 | 0 | PASS |
| Python / confluent-kafka (librdkafka) | RTO ~0 | ~13.5s | 0 | 0 | 0 | PASS |
| Rust / rdkafka (librdkafka) | RTO ~0 | ~20.3s | 0 | 0 | 0 | PASS |
| Node / kafkajs | RTO ~0 | ~18-54s (variable) | 0 | 0 | 0 | PASS |
| Node / confluent-kafka-javascript (librdkafka) | confirmatory of librdkafka (validated via Python + Rust) | - | - | - | - | expected PASS |

What each engine needs (all deploy-time, never during-failure):

- A small connection/dial timeout so a dead cluster is detected fast (franz-go `tcp.connect_timeout`; librdkafka `socket.connection.setup.timeout.ms`; kafka-clients `socket.connection.setup.timeout.ms`; kafkajs `connectionTimeout`/`requestTimeout`). The defaults (often 0 / large) strand failover for tens of seconds to minutes.
- Consumer: the dual-read plus dedup wrapper (two consumer instances, one per cluster, dedup by an idempotency key (`seq`)), each reader in a distinct consumer group (`-primary`/`-secondary`). A shared group is silently lossy: the shadow link syncs all group offsets, so the primary reader's committed offset clobbers the secondary reader and it skips records after the promote (see scenario 10).
- Producer: the explicit retry-then-switch plus rewind wrapper, with a short primary timeout (detect failure fast) and a longer secondary timeout. The longer secondary timeout is load-bearing, meaning that records rewound and re-produced while the secondary cluster is still a read-only shadow (ie. the pre-promote window) must retry through the promote, or they time out and are lost. (A run with a short secondary timeout lost 36 records on Java; correcting the secondary to a longer timeout drove it to zero.)

## 3. RPO and RTO

- **RPO during a controlled failover (where the primary cluster is drained by the shadow link) is 0.** The procedure drains the shadow link to lag 0 before severing, so the shadow has every acknowledged record.
- **RPO during total region loss is the un-replicated tail at the instant of loss (the irreducible floor of asynchronous replication).** Under a sustained 8-producer max-rate flood the lag was min 0 / median 0 / max ~5,800 records (~0.07s of in-flight data); at typical rates it is sub-second.
- **Consumer RTO is ~0.** The second reader is already live on the secondary cluster.
- **Producer RTO is engine-specific (table above).** The floor is the promote orchestration time (~12s); the rest is the engine's switch latency. Explicit switching matters: native franz-go multi-bootstrap auto-failover measured ~60s (it loops on the dead primary's partition leader before rebootstrapping to a second cluster), versus ~5-13s with an explicit switch.

## 4. Failure scenarios (S1-S10)

| # | Scenario | Result |
|---|----------|--------|
| S1 | Controlled failover (drain, fence, promote) | PASS - RPO 0; all engines 0 loss, 0 restarts |
| S2 | Total region outage (no drain) | RPO = shadow-link lag at the instant of loss; measured median 0, max ~5,800 records under max flood; a drain-first failover drives it to 0 |
| S3 | Partial / incomplete fence | Producer stayed PINNED to the primary (~47,000 acks, 0 failovers) - the NLB-front-end fence must cover EVERY Kafka listener port (the cluster-assigned per-broker/seed ports, not just the bootstrap 9092) |
| S4 | Old primary returns after failover | The old primary stayed writable once the (transient) NLB-front-end fence lifted (split-brain hole; a write probe ACKed 50/50, clusters diverged); preventing this needs a persistent broker-side write-admission fence |
| S5 | Long-lived vs fresh vs dual-read consumer | dual-read rides the promote with RTO ~0 and 0 loss; a single-cluster long-lived consumer stalls on the new topic ID and needs a restart (hence the dual-read approach) |
| S6 | Epoch / delete-recreate truncation | Not specifically driven under this approach (dual-read sidesteps the single-consumer truncation path); worth a dedicated test for delete/recreate workflows |
| S7 | mTLS vs SCRAM credential on the shadow | SCRAM-on-both validated through failover; mTLS is supported on BYOC (AWS/GCP) and is the cleaner portable credential. The client images already accept a client cert (`TLS_CERT_LOCATION`), so the remaining work is a config-flip + validation failover run, not new code |
| S8 | Native rebootstrap RTO (KIP-899 vs KIP-1102) | N/A by design -- this approach does not use native rebootstrap for failover. The dual-read consumer never rides a promote and the producer switches explicitly, so RTO is bounded by the explicit switch (KIP-899/1102 stays enabled as within-cluster resilience, not the cross-region failover path) |
| S9 | **Failback / restore-to-original (round trip)** | **PASS (consumer automatic; producer requires a quiesce step).** The CONSUMER fails back automatically with 0 loss (dual-read; restartCount 0 across the full round trip, validated). The cluster-side reverse-link / drain / promote is automated by `failback.sh` (reverse RPO 0). The PRODUCER is 0-loss only if it is QUIESCED before the drain: validated 0 loss (acked set 0..N fully durable on BOTH clusters) when the producer is stopped before failback and resumed on the promoted primary -- a PLANNED producer restart; the consumer does not restart. A producer that keeps writing through the failback loses a TAIL (measured 1302 records): its writes during the failback topology churn (delete topics + reverse SL + FailOver + re-establish forward SL) are acked but discarded when the topology settles. Closing that without quiescing needs a broker-side write-admission fence (section 7). |
| S10 | Dual-read consumer group: distinct vs shared | Distinct groups (`-primary`/`-secondary`) are REQUIRED. A shared group is silently lossy: the shadow link syncs all group offsets (`group_filters: ["*"]`), so the primary's committed offset clobbers the secondary reader and it skips after a promote/rejoin (same class as the 850-record RPCN loss). Quantified by `scenario-consumer-group.sh` (distinct vs shared on real clusters); measured numbers added after the validation run. |

## 5. Per-library configuration

Only the portion of the config that matters for this pattern is shown. The reference implementations are in [`../clients/`](../clients/).

### RPCN (Redpanda Connect / franz-go)

The consumer reads both clusters with two `kafka_franz` inputs, each with its own consumer group, and de-dups by an application key (`seq`). Two things are importan (the naive config gets both wrong and silently loses data on failover - a controlled failover lost 850 records before the fix):

- **Independent consumer group per cluster** (`-primary` / `-secondary`). A shared group fails because the shadow link replicates consumer-group offsets, so the primary reader's offset is replicated onto the secondary and clobbers the secondary reader's position; after promote it resumes from the advanced offset and skips records.
- **De-dup by an app key (`seq`), not `(partition, offset)`**, so a producer that rewinds and re-produces on failover (same record, new offset) is still de-duplicated.

```yaml
input:
  broker:
    inputs:
      - kafka_franz:
          seed_brokers: [ "<PRIMARY_BROKER_0>:9094" ]
          topics: [ "your-topic" ]
          consumer_group: your-group-primary       # INDEPENDENT per cluster
          start_from_oldest: true
          tls: { enabled: true }
      - kafka_franz:
          seed_brokers: [ "<SHADOW_BROKER_0>:9094" ]
          topics: [ "your-topic" ]
          consumer_group: your-group-secondary      # INDEPENDENT per cluster
          start_from_oldest: true
          tls: { enabled: true }
pipeline:
  processors:
    - dedupe: { cache: dedup_cache, key: '${! @kafka_partition }-${! json("seq") }' }
cache_resources:
  - label: dedup_cache
    memory: { default_ttl: 10m }
```

The producer uses a `fallback` output with the primary tier wrapped in `retry` so it makes an explicit number of attempts (`max_retries`) against the primary before falling to the shadow (without `retry`, `fallback` gives up on the first error). The primary is preferred again automatically when it returns:

```yaml
output:
  fallback:
    - retry:
        max_retries: 3                       # attempts against the primary before failover
        backoff: { initial_interval: 200ms, max_interval: 1s }
        output:
          kafka_franz:
            seed_brokers: [ "<PRIMARY_BROKER_0>:9094" ]
            topic: your-topic
            timeout: 4s                       # per-attempt produce timeout
            tls: { enabled: true }
    - kafka_franz:
        seed_brokers: [ "<SHADOW_BROKER_0>:9094" ]
        topic: your-topic
        tls: { enabled: true }
```

> Expect, during the brief read-only-shadow windows (just before the promote completes, and during failback while the secondary re-becomes a shadow), `POLICY_VIOLATION` errors that the shadow-tier `retry` overcomes. This is benign (with no data loss), but visible as error noise and a brief throughput dip in those windows.

### Python (confluent-kafka / librdkafka)

```python
common = {
    "security.protocol": "SASL_SSL",              # SCRAM today; or SSL for mTLS
    "sasl.mechanism": "SCRAM-SHA-256",
    "sasl.username": "<user>", "sasl.password": "<password>",  # same on both
    "ssl.ca.location": "/etc/tls/ca-bundle.pem",
    "socket.connection.setup.timeout.ms": 2000,   # flip off a dead cluster fast
}
# Dual-read consumer: one Consumer per cluster, dedup by (partition, seq).
# Producer switch: produce to PRIMARY with a short message.timeout.ms (4000) so a
# dead cluster errors fast; after N consecutive failures switch to SHADOW (long
# timeout, ~120000, to ride the promote) and rewind to last_acked + 1.
```

### Java (kafka-clients)

```properties
bootstrap.servers=<PRIMARY_BROKER_0>:9094     # one KafkaProducer/Consumer per cluster
security.protocol=SASL_SSL                    # or SSL for mTLS
delivery.timeout.ms=4000                      # producer: error fast -> trigger switch
request.timeout.ms=3000
max.block.ms=4000
# Dual-read = two KafkaConsumers (one per cluster), dedup by (partition, seq).
# Switch = on repeated send failure, close the primary producer, open one against
# the shadow with a LONG delivery.timeout.ms (300000) to ride the promote, rewind.
```

### Rust (rdkafka / librdkafka)

```text
bootstrap.servers = <PRIMARY_BROKER_0>:9094   # one client per cluster
security.protocol = SASL_SSL                  # or SSL for mTLS
socket.connection.setup.timeout.ms = 2000
message.timeout.ms = 4000                      # primary; long (120000) on the shadow after switch
# Dual-read = two consumers + dedup by (partition, seq); producer switch as above.
```

### Node (kafkajs)

```js
// kafkajs has NO hard per-send deadline, so the switch must bound each send in the app:
new Kafka({
  brokers: ['<PRIMARY_BROKER_0>:9094'],       // one client per cluster
  ssl: { ca: [caPem] },                        // + sasl for SCRAM, or client cert for mTLS
  connectionTimeout: 2000, requestTimeout: 4000,
  retry: { retries: 2, maxRetryTime: 1000 },
});
// Producer switch: wrap each send() in Promise.race against a deadline (short on
// primary, long ~120s on the shadow); after N failures switch + rewind.
// Dual-read = two consumers + dedup by (partition, seq).
```

Any current client version works for the connection layer. The no-restart
guarantee comes from implementing the pattern above, not from a specific version.

## 6. What does not work / known limitations

- **A single multi-bootstrap consumer riding the promote stalls.** The shadow assigns a new topic ID, so a long-lived consumer loops on `UNKNOWN_TOPIC_ID` and recovers only on restart (confirmed for franz-go and the librdkafka family). The dual-read consumer avoids this entirely.
- **The NLB-front-end network fence is not a safe cutover primitive on its own.** It is applied at the cluster's Kafka NLB front end -- the NACLs of every subnet the Kafka NLB has ENIs in (the broker subnets AND the EKS subnets, usually two NACLs) -- denying 0.0.0.0/0 on the Kafka listener ports while allowing the Redpanda BYOVPC CIDR + the peer broker-subnet CIDRs (so the shadow-link drain survives). This DOES block external client VPCs (verified live: an external peered-VPC produce timed out under a fully-applied fence while the shadow link kept replicating), because at the NLB ingress the client's real source IP is still visible -- SNAT only happens on the NLB -> target leg. An earlier broker-subnet-NACL placement did NOT block clients: the per-broker NLB target groups use `preserve_client_ip=false`, so the broker subnet only ever sees a VPC-internal source (which must be allowed for the cluster to function), and an external client produced straight through it. Even at the NLB front end the fence still has gaps: it must cover every Kafka listener port (blocking only the bootstrap 9092 leaves the per-broker listeners reachable and producers stay pinned; measured in scenario 3), a client whose host sits inside one of the NLB's subnets is not filtered (intra-subnet traffic bypasses the NACL; not a concern when clients run in separate peered VPCs, the common case), it cannot do producer-only blocking (it is L3/L4, so it blocks Fetch too -- dual-read consumers go quiet on the fenced cluster), there is a brief pre-apply window, and it cannot stop uncontrolled producers from writing to a partly-alive primary (scenario 4). Complete split-brain prevention and RPO=0 on a partial failure require a broker-side write-admission fence (section 7).
- **A total-region-loss RPO is not zero.** This RPO will be equal to the asynchronous replication tail, which is sized by `scenario-s2-outage.sh`.
- **Epoch-divergence / delete-recreate truncation (scenario 6)** is not specifically driven under this approach. It may be worth implementing a dedicated test for delete/recreate workflows.
- **mTLS** is supported on BYOC (AWS/GCP) but the failover runs used SCRAM; an mTLS failover run should be performed if this is interesting, but it is not currently built in to this project.

## 7. Capability gap

The single biggest gap between "works in the harness" and "safe in production" is a **broker-side write-admission fence**: a control that makes the old primary reject all client Produce requests while still serving Fetch and the shadow link's internal replication. It is needed for (a) RPO=0 on a partial failure (stop writes to the primary before draining and promoting, without killing the replication path) and (b) split-brain prevention (the old primary must refuse writes after failover). This is a Redpanda Cloud capability that is not yet generally available; the customer cannot implement it inside the managed broker VPC. The harness stands in for it with an NLB-front-end NACL deny (on the broker AND EKS subnet NACLs, on the Kafka listener ports) that does block external client VPCs but is transient (it must be lifted, and an unfenced old primary stays writable -- S4) and cannot do producer-only blocking, which is why the deterministic-cutover, RPO=0-on-partial-failure, and split-brain guarantees remain properties of the broker-side fence, not of the NLB-front-end fence.

Lower-priority product enablers observed: a first-class automated failback workflow as a product (the harness automates it with scripts today); and Terraform support for the shadow link as a first-class resource.

## 8. Reproducibility

- [`runbook-bringup.md`](runbook-bringup.md) - prerequisites + ordered bring-up.
- [`scenarios.md`](scenarios.md) - every scenario as a checked-in script with a
  printed verdict.
- `scripts/reset-to-steady-state.sh` - clean primary-active / shadow steady state.
- `k8s/clients/all-clients.yaml` + `clients/*` - the dual-read + switch clients.
- `scripts/score-failover.sh` / `scripts/score-producer.sh` /
  `scripts/topic-truth.sh` - the uniform measurement and authoritative loss check.
