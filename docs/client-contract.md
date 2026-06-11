# Client contract

Every client in `clients/` implements the same contract so the results are directly comparable and `scripts/score-failover.sh` + `scripts/topic-truth.sh` can join them against cluster truth. A client is one process in one of these ROLES.

## Roles

- `producer_switch` (the recommended producer model) - emits a strictly monotonic per-(client, partition) sequence to a single partition, writing to the active cluster. After `SWITCH_AFTER_FAILURES` consecutive delivery failures it switches to the other cluster and rewinds to `last_acked + 1` (no acknowledged record lost). SHORT primary timeout (`MESSAGE_TIMEOUT_MS`), LONG secondary timeout (`SECONDARY_MESSAGE_TIMEOUT_MS`) so rewound records retry through the promote. `STICKY=true` switches once and stays; `STICKY=false` (alternating) follows whichever cluster is reachable (automatic failback).
- `producer` (diagnostic) - the naive baseline: one producer with both clusters' seeds in a single multi-bootstrap list, relying on the client library's own failover. Kept to measure what the library does on its own (slow, ~60s for franz-go); not the recommended pattern.
- `longlived` (diagnostic) - a single-cluster consumer started BEFORE a failover that rides through the promote. This is the variant that exposes the topic-ID stall / silent skip. Group: `<client>-longlived`.
- `fresh` - a consumer started AFTER the promote, reading from earliest. This is the truth set of what is actually on the (promoted) cluster. Group: `<client>-fresh-<run_id>`.
- `dualread` (the recommended consumer model) - ONE process that reads the SAME topic from BOTH clusters concurrently (two consumers, one per cluster) and de-duplicates delivered records by the application key (the record `seq`). No single consumer ever rides through a promote, so there is no topic-ID stall and no librdkafka KIP-320 truncation exposure. On failover the dead cluster's reader goes quiet and the live one keeps delivering - no restart.

### More details on the dual-read consumers

Each consume row adds `"served_by":"primary"|"secondary"`.

**Why dedup by `seq` and not by `(partition, offset)`?** This is the one detail that is easy to get wrong and silently lose correctness over. Shadowing preserves offsets, so a record the shadow link replicates from the primary keeps the same `(partition, offset)` on both clusters. For those records an offset-based dedup would work. But the explicit-switch producer rewinds to `last_acked + 1` and **re-produces** the boundary records directly onto the other cluster, where they are appended at new offsets. An offset-based dedup would treat each re-produced copy as a brand-new record and deliver a duplicate. The app `seq` is stable across the rewind, so it collapses the original and the re-produced copy into a single delivery. The producer rewind is what makes producer failover zero-loss, so `seq` (not offset) is the only correct dedup key. This is why every client in `clients/` dedups by `seq`.

**Each cluster's reader uses a distinct consumer group** (`<group>-primary` / `<group>-secondary`), never one shared group. The shadow link replicates all consumer-group offsets (`group_filters: ["*"]`), so a shared group name lets the primary reader's committed offset be replicated onto the secondary and clobber the secondary reader's position; after a promote (or any consumer rejoin / pod restart) the secondary reader resumes from that advanced offset and skips records... which results in silent loss (measured: 850 records on RPCN). All clients default to distinct groups (`GROUP_MODE=distinct`). Set `GROUP_MODE=shared` ONLY to reproduce the failure in the scenario 10 test (see `scenarios.md`).

## Uniform failover scorecard

Every client is measured identically. The following command emits the SAME metric set for every client, all derived from the dual-read consumer's ledger + pod `restartCount` + the fence timestamp:

```
scripts/score-failover.sh <consumer_deploy> [producer_deploy] [tail] [fence_ts]  # or LEDGER_FILE=...
```

| Metric | Definition | Gate |
|---|---|---|
| `restarts_consumer` / `restarts_producer` | pod restartCount delta | MUST be 0 |
| `duplicates` | seqs delivered more than once (after dedup) | MUST be 0 |
| `gaps_rpo_silentloss` | missing seqs in the delivered run = records acked but on NEITHER cluster = never delivered. This is the RPO AND silent-loss number for this approach | MUST be 0 |
| `served_by_flip` | delivery moved primary->secondary (proves the failover happened) | present |
| `producer_rto_ms` | gap in reconstructed `produce_ts` (`ts_ns - e2e_ms`) spanning the fence = how long the PRODUCER could not write = the real failover RTO | report |
| `consumer_max_staleness_ms` | max `e2e_ms` among records delivered AFTER the fence = the consumer's own added latency through the cutover (small for dual-read) | report |
| `verdict` | PASS iff restarts=0 AND dups=0 AND gaps=0 AND served_by flipped | PASS |

NOTE: a dual-read consumer can only deliver as fast as records are produced, so its "delivery gap" just mirrors `producer_rto_ms`; so we do not report a separate consumer RTO - the consumer's distinct contribution is `consumer_max_staleness_ms`.

### Measurement protocol

kubelet rotates container logs (~10MB), so the failover window rotates out of `kubectl logs` within minutes. To measure reliably:
1. `scripts/capture-ledgers.sh <consumer_deploy ...>`  (start BEFORE the failover)
2. run the failover (it records `fenced` epoch to `.test-windows.json`)
3. `scripts/capture-ledgers.sh --stop`
4. `LEDGER_FILE=.ledgers/<consumer>.jsonl scripts/score-failover.sh <consumer> <producer> 0 <fence_ts>`

Run one shared producer and every client's `dualread` consumer at once, then a single failover scores all clients on the same event.

## Message payload

The value is JSON: `{"client":<str>,"partition":<int>,"seq":<int>,"produce_ts_ns":<int>}`. `produce_ts_ns` is also a Kafka header (`produce_ts_ns`) so consumers can compute the end-to-end latency without parsing. The producer targets one fixed partition and emits `seq = 0,1,2,...` so on a fresh topic seq this maps cleanly to offset, and any gap/dup is detectable from the sequence alone.

## Ledger

Each client writes one JSON object per line to stdout. `capture-ledgers.sh` collects them via `kubectl logs`, and `score-failover.sh` scores them. Three kinds:

Produce row (one per send result; `cluster` is which cluster the `producer_switch` role targeted):
```
{"kind":"produce","client":C,"role":"producer","partition":P,"seq":N,
 "status":"acked"|"error","offset":O,"ts_ns":T,"cluster":"primary"|"secondary"?,
 "broker":H?,"err":E?}
```

Switch event (emitted by `producer_switch` when it changes clusters; this is what the producer-RTO and failback scoring key on):
```
{"kind":"switch","client":C,"from":"primary"|"secondary","to":...,
 "at_seq":N,"last_acked":M,"ts_ns":T}
```

Consume row (one per delivered record; `served_by` is which cluster delivered it - the dual-read failover proof):
```
{"kind":"consume","client":C,"role":"dualread"|"longlived"|"fresh",
 "served_by":"primary"|"secondary"?,"partition":P,"seq":N,
 "offset":O,"ts_ns":T,"committed":CO?,"broker":H?,"e2e_ms":L?}
```

`broker` is the host:port that served the record where the client library exposes it (lets reconcile attribute records to primary vs shadow); null/omitted otherwise. `seq` on consume comes from parsing the value.

## Environment variables

| Var | Meaning | Default |
|---|---|---|
| `PRIMARY_SEED` | the primary cluster's seed broker (`dualread` + `producer_switch`) | (required) |
| `SHADOW_SEED` | the shadow cluster's seed broker (`dualread` + `producer_switch`) | (required) |
| `BOOTSTRAP_SERVERS` | seed list for the DIAGNOSTIC roles (`producer`/`longlived`/`fresh`); both clusters' seeds comma-separated for the multi-bootstrap baseline | (required by those roles) |
| `CLIENT_NAME` | ledger `client` field | per image |
| `ROLE` | `producer_switch` / `dualread` (recommended) or `producer` / `longlived` / `fresh` (diagnostic) | `producer` |
| `TOPIC` | topic name | `dr-test` |
| `PARTITION` | partition the producer targets | `0` |
| `GROUP` | consumer group override (dual-read base name) | role-derived |
| `GROUP_MODE` | dual-read: `distinct` (`-primary`/`-secondary`) or `shared` (TEST ONLY - silently lossy) | `distinct` |
| `STICKY` | `producer_switch`: `true` = switch once and stay; `false` = alternating (follows the reachable cluster; automatic failback) | `true` |
| `SWITCH_AFTER_FAILURES` | consecutive delivery failures before the producer switches clusters | `3` |
| `MESSAGE_TIMEOUT_MS` | producer delivery timeout on the PRIMARY (short: detect failure fast) | `4000` |
| `SECONDARY_MESSAGE_TIMEOUT_MS` | producer delivery timeout on the SHADOW (long: rewound records must retry THROUGH the promote) | `120000` |
| `ALT_MESSAGE_TIMEOUT_MS` | per-cluster delivery timeout in alternating mode (`STICKY=false`) | `15000` |
| `CONNECT_TIMEOUT_MS` | connection-setup timeout (detect a dead cluster fast) | `3000` |
| `METADATA_REFRESH_MS` | metadata refresh interval | `5000` |
| `RUN_ID` | suffix for the fresh group | timestamp |
| `RATE_PER_SEC` | producer rate | `50` |
| `SECURITY_PROTOCOL` | `SASL_SSL` / `SSL` / `SASL_PLAINTEXT` | `SASL_SSL` |
| `SASL_MECHANISM` | `SCRAM-SHA-256` | `SCRAM-SHA-256` |
| `SASL_USERNAME` / `SASL_PASSWORD` | SCRAM creds (CRED_MODEL=scram) | - |
| `TLS_CA_LOCATION` | CA bundle trusting BOTH clusters | `/etc/tls/ca-bundle.pem` |
| `TLS_CERT_LOCATION` / `TLS_KEY_LOCATION` | mTLS client cert/key (CRED_MODEL=mtls) | - |
| `REBOOTSTRAP_ENABLED` | set KIP-899/1102 configs (librdkafka/java) | `true` |
| `REBOOTSTRAP_TRIGGER_MS` | KIP-1102 timer | `10000` |

## Per-engine notes

Per-engine failover results and the config that matters are in [`findings.md`](findings.md) (the matrix + per-library config). The contract-relevant specifics:

- **Connection/dial timeout is the one universal knob.** Each engine needs a small connection-setup timeout so a dead cluster is detected fast enough for the switch to fire (librdkafka and kafka-clients `socket.connection.setup.timeout.ms`, kafkajs `connectionTimeout`, franz-go a `kgo.Dialer` timeout). With the library defaults a dead cluster strands the switch for tens of seconds.
- **franz-go** (Go, and via RPCN) mixes seeds natively (no KIP rebootstrap config). A long-lived SINGLE consumer stalls on `UNKNOWN_TOPIC_ID` after a promote (new topic id) -- which is exactly why the dual-read consumer is the recommended model.
- **librdkafka** (Python/Rust/Node-confluent) and **kafka-clients** (Java) support `metadata.recovery.strategy=rebootstrap`, but this approach does not depend on native rebootstrap: the explicit producer switch bounds RTO regardless. (`REBOOTSTRAP_ENABLED` / `REBOOTSTRAP_TRIGGER_MS` above toggle it for comparison runs.)

The topic must exist before producers start (BYOC may not auto-create); bringup pre-creates it with the partition count the producers target.
