# Follow-ups / known open work

This document includes open follow-up work for this harness, with the reason and evidence for each item. Everything is reproducible against the environment in [`runbook-bringup.md`](runbook-bringup.md); validated results live in [`findings.md`](findings.md).

## Clients

### go-franzgo `producer_switch`: add a connection/dial timeout

- **What:** give the raw franz-go producer a connection timeout -- a `kgo.Dialer` backed by `net.Dialer{Timeout: ...}` (driven by `CONNECT_TIMEOUT_MS`) -- then re-run the failover matrix to confirm it switches clusters.
- **Why:** in the failover matrix on real clusters, when the primary was fenced in `--mode outage` (packets DROPPED, not refused), the go producer emitted no errors, no switch event, and simply stopped acking; it blocked on the dead connection. franz-go has no connection/setup timeout by default, so on a drop-style outage (the realistic region-loss case) its dial/metadata calls hang far longer than the cutover window, and the delivery-timeout-driven switch never fires in time. The librdkafka (Python/Rust), kafka-clients (Java), and kafkajs engines all set a small connection-setup timeout and switched within seconds; the raw-Go example is the one missing that knob.
- **Impact if not done:** a real franz-go application using this pattern would stall on a region outage instead of failing over. (The franz-go engine is already validated end to end via RPCN, which sets `tcp.connect_timeout`; this is specifically the raw-library example needing the equivalent.) The go dual-read consumer already passes (0 restarts, delivers).

### node-confluent producer: make it actually produce

- **What:** resolve the `@confluentinc/kafka-javascript` build/runtime so the `producer_switch` deployment produces records, then validate failover.
- **Why:** in the matrix the node-confluent producer pod ran (1/1) but acked zero records (and its dual-read consumer therefore delivered zero); the native module / producer path in `clients/node-confluent/index.js` is not emitting. So the repo's node-confluent example is currently non-functional as a producer.
- **Impact if not done:** librdkafka-in-Node is not demonstrated end to end in the matrix. (The librdkafka ENGINE itself is validated via Python and Rust, so this is example completeness, not an unknown about the engine's behavior.)

## Harness / measurement

### `topic-truth.sh` under-reads immediately after a promote

- **What:** make the cluster-truth read robust right after a shadow-link FailOver (retry, or fall back to a HWM-based count).
- **Why:** `topic-truth.sh` consumes a topic from earliest to verify durable contiguity. In the matrix, immediately after the promote it returned `no_records` for topics that were actually populated (confirmed via `topic-hwm.sh` -- e.g. HWM ~19,000). The in-EKS one-shot read appears to race the freshly promoted topic state.
- **Impact if not done:** the automated post-failover loss check can report a false "empty," masking or confusing real results; scoring currently needs a manual `topic-hwm.sh` cross-check right after a promote.

### Add a producer-acked-vs-cluster-durable loss check (catch tail loss)

- **What:** join the producer ledger's acked-seq set against cluster truth and flag any acked-but-not-durable records, rather than only checking for gaps.
- **Why:** the current check looks for GAPS (holes) in the durable seq set and calls a contiguous set "no loss." But a failback that orphans a tail leaves the surviving set contiguous (0..M with no holes) while the producer acked 0..N (N > M). So a gaps-only check reports "no loss" even though N-M acked records are gone. This is exactly the failback bug we hit: `topic-truth.sh` reported `CONTIGUOUS_NO_LOSS` while 1302 producer-acked records were actually missing; it was caught only by a manual acked-vs-durable cross-check.
- **Impact if not done:** the harness can falsely report zero data loss for a tail-truncation failure, which is the most dangerous kind of false negative for a DR validation tool. (This is what the per-(client, partition, transition) reconciliation was always meant to do.)

### Fold RPCN into the uniform client matrix (treat every client the same)

- **What:** add `rpcn-producer` (producer-switch) and `rpcn-dualread` (dual-read) deployments to `k8s/clients/all-clients.yaml` on their own topic `dr-rpcn`, so RPCN is the 7th engine deployed and scored in the single one-shot matrix failover alongside python / java / rust / kafkajs / node-confluent / go -- not only via its own scenario scripts. Move the RPCN ConfigMap creation (`kubectl create configmap rpcn-dualread-pipelines --from-file=consumer-dualread.yaml=clients/rpcn/consumer-dualread.yaml` and `rpcn-producer-pipeline --from-file=producer.yaml=clients/rpcn/producer.yaml`) into `scripts/deploy-clients.sh`, next to the python/node `--from-file` source ConfigMaps it already creates. FIRST confirm how the per-engine `dr-*` topics (dr-python, dr-java, ...) are created today (create-topic.sh / reset-to-steady-state / client auto-create -- BYOC may not auto-create) and create `dr-rpcn` the same way. Keep `scenario-rpcn-producer.sh` and `scenario-score-kjs-rpcn.sh` as OPTIONAL deep-dives (failback round-trip, `FELL_TO_SHADOW` producer-tier visibility, POLICY_VIOLATION read-only-window noise), not RPCN's only validation.
- **Why:** RPCN is currently the ONLY engine not in the one-shot matrix; it is validated on a separate failover run. This is historical (RPCN was the first/reference engine, predating the uniform matrix), not a technical necessity. The uniform scorer (`scripts/score-failover.sh`) is entirely CONSUMER-ledger-driven -- it derives the verdict AND producer RTO from the dual-read consumer's `consume` rows (`produce_ts = ts_ns - e2e_ms`), never from the producer ledger -- and `clients/rpcn/consumer-dualread.yaml` already emits exactly those fields (`kind:consume`, `served_by`, `seq`, `ts_ns`, `e2e_ms`). So RPCN can be scored by the same scorer with NO scorer changes. The matrix already spans 3 runtimes (source-ConfigMap python/node, built java/rust/go images), so RPCN's stock-Connect image + mounted ConfigMap is just a 4th runtime, not a blocker.
- **Impact if not done:** RPCN is deployed and scored differently from every other client -- on a different failover event than the matrix (not apples-to-apples), with special-case logic for one engine. For a public harness whose premise is validating every client the same way, that inconsistency is a credibility and legibility gap.

## Scenario coverage

### S10: record the measured distinct-vs-shared consumer-group numbers

- **What:** run `scenario-consumer-group.sh` on a live environment and replace the "measured numbers added after the validation run" placeholder in `findings.md` S10 with the actual results (records skipped by the shared-group reader vs the distinct-group reader, in both the deterministic mechanism test and the applied failover test).
- **Why:** the distinct-groups requirement is currently backed by the mechanism (the shadow link syncs all group offsets) and by one historical measurement (the 850-record RPCN shared-group loss). The dedicated S10 scenario exists and is ready, but its own controlled numbers have not been captured yet.
- **Impact if not done:** the single most important client-configuration rule in this repo (distinct groups for dual-read) rests on one engine's historical incident rather than a reproducible, dedicated measurement.

### S6: epoch-divergence / delete-recreate truncation

- **What:** add a scenario that deletes then recreates the topic (and/or forces leader-epoch divergence between source and shadow) and measures per engine.
- **Why:** source and shadow leader epochs grow independently; a delete/recreate or epoch collision can make a consumer that relies on KIP-320 truncation detection silently skip records; the root data-loss class that the librdkafka and kafka-clients families handle differently. The dual-read approach (each cluster read by its own single-cluster consumer, dedup by an app key) is expected to sidestep the single-consumer truncation path, but a delete/recreate workload has not actually been driven through the harness.
- **Impact if not done:** an untested silent-loss class for any workload that deletes and recreates topics; we assert the dual-read approach is safe there but have not measured it.

### S7: mTLS credential failover run

- **What:** run a controlled failover under `CRED_MODEL=mtls` and confirm no restart / no loss with a client certificate.
- **Why:** a client needs one credential valid on both clusters, because the shadow link replicates ACLs but not SCRAM passwords. Every failover so far used identical SCRAM pre-provisioned on both clusters. mTLS (one client cert trusted by both clusters; supported on BYOC for AWS and GCP) is the cleaner portable credential. This approach requires no out-of-band password sync, but it has never been exercised through a failover.
- **Impact if not done:** the mTLS path is documented but unproven end to end; a customer choosing mTLS would be relying on an unvalidated path.

## Workload patterns not yet covered

Every scenario so far assumes a non-transactional, append-only (delete-policy) topic with at-least-once delivery and application-level dedup. These three workload classes break one or more of those assumptions and have not been investigated under this DR approach. Each is a future investigation plus a dedicated scenario; none is validated today.

### Transactional producers / exactly-once (EOS)

- **What:** add a scenario that drives a transactional producer (`init` / `beginTransaction` / `send` / `commitTransaction`) and a `read_committed` consumer through a controlled failover and failback, and measure whether exactly-once survives the promote: do committed transactions remain committed on the shadow, are in-flight / aborted transactions handled cleanly, and do the producer's `transactional.id` + producer epoch and the consumer's `read_committed` view stay consistent on the promoted cluster.
- **Why:** the current pattern is deliberately at-least-once + application dedup-by-`seq` (the `producer_switch` role rewinds and re-produces; the dual-read consumer collapses the duplicates) -- which is the opposite of EOS. Asynchronous cross-region Shadowing is not expected to preserve exactly-once across a promote: the transaction-coordinator state (`__transaction_state`), producer ids/epochs, and commit/abort control records do not cleanly transfer to the shadow. Whether a transactional workload can fail over at all under this approach is unknown and untested.
- **Impact if not done:** any application relying on Kafka transactions / EOS would be applying a pattern that is validated only for at-least-once delivery, with no measurement of what happens to its transactional guarantees during a region failover. The likely outcome is an explicit out-of-scope boundary (EOS not preserved by async failover) rather than a pass -- but that needs to be measured and stated, not assumed.

### Compacted topics (`cleanup.policy=compact`)

- **What:** add a scenario on a compacted topic (keyed records with overwrites and tombstones): confirm the shadow link replicates the compacted state correctly (latest-value-per-key + tombstone semantics), and replace the "contiguous `seq` = no loss" check with a per-key latest-value comparison across both clusters through a promote.
- **Why:** every current scenario assumes an append-only topic where `seq` maps cleanly to offset and contiguity proves no loss. Compaction breaks both: offsets become non-contiguous as superseded records are removed, tombstones delete keys, and the correctness goal becomes "the latest value per key survives," not "every record survives." The dual-read dedup-by-`seq` and the gaps-based loss measurement do not directly apply, and Shadowing's replication of a compacting topic across a promote is unverified.
- **Impact if not done:** changelog / state-store / CDC-materialized workloads on compacted topics are not covered, and the harness's loss numbers would be meaningless for them without a different measurement model.

### Flink (and other stateful / checkpoint-based stream processors)

- **What:** add a scenario that runs a Flink job (Kafka source + sink, checkpointing enabled; and separately an exactly-once two-phase-commit sink) through a controlled failover, and measure whether it resumes from its last checkpoint on the promoted cluster with no restart / no loss / no duplication, and how Flink's checkpointed source offsets interact with the shadow link's consumer-group offset sync.
- **Why:** a stateful processor manages offsets and state differently from a plain client. A Flink `KafkaSource` tracks offsets in its own checkpoints (not necessarily committed to the consumer group), and an EOS Flink sink uses Kafka transactions (so it inherits the transactional-DR question above). Whether the checkpoint / offset / transaction state survives a cross-region promote -- and whether the shadow link's group-offset sync helps, is irrelevant, or conflicts (related to the distinct-vs-shared group finding, S10) -- has not been examined. The same questions apply to Kafka Streams and any checkpoint-based processor.
- **Impact if not done:** users running Flink (or Kafka Streams) have no guidance on how their state and offset recovery behaves across a region failover under this approach, and cannot tell which parts of the validated client pattern carry over.

## Known limitation (capability gap, not a repo task)

### Broker-side write-admission fence (not yet GA)

- **What it is:** a broker-side control that makes a cluster reject client `Produce` requests while still serving `Fetch` and the shadow link's internal replication.
- **Why it matters:** the fence in this harness is an NLB-front-end NACL deny -- applied on the NACLs of every subnet the Kafka NLB has ENIs in (the broker AND EKS subnets, two NACLs), denying 0.0.0.0/0 on the Kafka listener ports. It DOES block external client VPCs (verified live; the deny takes effect because the client's real source IP is still visible at the NLB ingress, before the NLB SNATs on its NLB -> target leg). But it cannot (a) deterministically stop a live producer's buffered/in-flight writes to a cluster being demoted -- a propagation/flush race, which is why failback loses a tail unless the producer is quiesced (S9); (b) guarantee RPO 0 on a PARTIAL failure where the old primary is still partly alive (S2/S3); or (c) prevent split-brain when the old primary keeps accepting writes after failover, since the NACL deny is transient and an unfenced old primary stays writable (S4). It is also L3/L4, so it cannot do producer-only blocking, and a client whose host sits inside one of the NLB's subnets bypasses it (intra-subnet not filtered; not a concern when clients run in separate peered VPCs). A broker-side write-admission fence is the single capability that closes (a), (b), and (c).
- **Status:** not GA, so it is not a task this repo can complete -- it is the primary product gap the harness measures. Until it exists, the safe failback is quiesce-before-drain (a planned producer restart; the dual-read consumer does not restart). See [`findings.md`](findings.md) section 7 and scenario 9.
