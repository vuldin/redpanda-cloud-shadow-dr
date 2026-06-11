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

## Known limitation (capability gap, not a repo task)

### Broker-side write-admission fence (not yet GA)

- **What it is:** a broker-side control that makes a cluster reject client `Produce` requests while still serving `Fetch` and the shadow link's internal replication.
- **Why it matters:** the fence in this harness is customer-side (a NACL deny on the client EKS). That cannot (a) deterministically stop a live producer's buffered/in-flight writes to a cluster being demoted -- a propagation/flush race, which is why failback loses a tail unless the producer is quiesced (S9); (b) guarantee RPO 0 on a PARTIAL failure where the old primary is still partly alive (S2/S3); or (c) prevent split-brain when the old primary keeps accepting writes after failover (S4). It is also L3/L4, so it cannot do producer-only blocking. A broker-side write-admission fence is the single capability that closes all three.
- **Status:** not GA, so it is not a task this repo can complete -- it is the primary product gap the harness measures. Until it exists, the safe failback is quiesce-before-drain (a planned producer restart; the dual-read consumer does not restart). See [`findings.md`](findings.md) section 7 and scenario 9.
