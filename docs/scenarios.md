# Failure-Scenario Test Runbook

The failure scenarios (S1-S10) map to various DR behaviors. Most are self-contained and as scripts under `scripts/`. After a one-time environment bring-up, anyone can clone this repo, reset to a known steady state, run one, and read a printed verdict plus captured artifacts. A couple are still pending (S6, S7), and one (S8) is not applicable to this approach -- the matrix below marks which is which.

## Prerequisites

1. Two Redpanda BYOVPC clusters in two regions + a customer EKS in the primary region, via `terraform apply` in `terraform/envs/{primary,secondary}` (see `README.md`). The clients run in the primary EKS and are configured once with both clusters' seeds.
2. `.env` populated (copy `.env.example`): AWS profile, Redpanda Cloud client id/secret, regions, `KCTX_PRIMARY` / `KCTX_SECONDARY` kube-context names, `SHADOW_LINK_NAME` (default `operational-to-dr`).
3. Authenticated: `aws sso login`, kube-contexts reachable, Cloud creds valid.
4. A forward shadow link (primary -> secondary) replicating the `dr-test` topic. `scripts/configure-shadowlink.sh` creates it.

`source .env` is done by every script; you do not need to export the context names in your shell.

## Always start clean

```bash
bash scripts/reset-to-steady-state.sh      # scales clients to 0, deletes all SLs,
                                            # unfences both, recreates dr-test on
                                            # primary + the forward SL, waits for the
                                            # shadow topic. Verifies: primary active,
                                            # secondary read-only shadow, lag 0, no fence.
bash scripts/shadowlink-status.sh           # confirm: state ACTIVE, total_lag 0
```

Run this before every scenario (S3 leaves the env steady; S2/S4/S9/S10 leave it promoted, so reset after those).

## Scenario matrix

| # | Scenario | Script | Leaves env | Status |
|---|----------|--------|------------|--------|
| S1 | Clean controlled failover (drain -> fence -> promote) | `fence.sh primary --mode controlled` + `promote-shadow.sh` (or `failover.sh`) | promoted | validated, RPO 0 |
| S2 | Total region outage (no-drain promote) | `scenario-s2-outage.sh` | promoted | validated |
| S3 | Partial fence (incomplete -> pinning/split-brain) | `scenario-s3-partial-fence.sh` | steady | validated |
| S4 | Primary returns after failover (dual-write) | `scenario-s4-primary-returns.sh` | promoted | validated |
| S5 | Long-lived vs fresh consumer; dual-read continuity | dual-read scoring (see below) | n/a | validated |
| S6 | Epoch / delete-recreate truncation | (not yet scripted) | - | pending |
| S7 | mTLS vs SCRAM credential on the shadow | `CRED_MODEL=mtls` (clients already accept a cert; failover run pending) | - | pending |
| S8 | Native rebootstrap RTO (KIP-899 vs 1102) | n/a - not used by this approach | - | n/a (by design) |
| S9 | Failback / restore-to-original (round trip) | `scenario-failback-alternating.sh` (wraps `failback.sh`) | steady (original) | validated (consumer auto; producer needs quiesce) |
| S10 | Dual-read consumer group: distinct vs shared | `scenario-consumer-group.sh` | promoted (reset after) | ready; results pending run |

## How to run each scenario

### S1 - clean controlled failover (RPO 0)
```bash
bash scripts/capture-ledgers.sh start        # background per-client ledger capture
FENCE_TS=$(date +%s)
bash scripts/fence.sh primary --mode controlled
bash scripts/confirm-not-writable.sh primary # assert the primary refuses writes
bash scripts/promote-shadow.sh               # drain SL to lag 0, then FailOver
bash scripts/unfence.sh shadow               # (shadow is unfenced at rest already)
bash scripts/score-failover.sh <ledger> <client> <part> $FENCE_TS   # consumer scorecard
bash scripts/score-producer.sh <ledger> <client> <part> $FENCE_TS   # producer RTO
```
Measures: per-client restarts (must be 0), duplicates, gaps/silent-loss (must be 0), consumer staleness, producer RTO (fence -> first secondary ack). Drain-first => RPO 0.

### S2 - total region outage
```bash
bash scripts/scenario-s2-outage.sh           # knobs: FLOOD_SECONDS, FLOOD_PARTS, TOPIC, OUT
```
Floods the primary at max rate across partitions, samples the shadow-link lag (`source_high_watermark - high_watermark`) for the flood window, then force-kills the producers (models the region dying) and promotes WITHOUT draining.

Result: the lag distribution (min/median/MAX). The MAX = worst-case outage RPO (records acked on the primary but not yet replicated when the region dies; the SL cannot drain because it dies with the region).

Artifacts in `OUT/`: `lag-samples.txt`, `primary-hwm.txt`, `secondary-hwm.txt`, `failover-resp.json`.

Note: at sustained load the cross-region SL keeps lag near 0, so the realistic RPO is the sub-second in-flight window. A larger RPO needs SL impairment, which cannot be injected customer-side (the SL path is inside the managed broker VPC).

### S3 - partial fence (split-brain risk)
```bash
bash scripts/scenario-s3-partial-fence.sh    # knobs: PART, BASELINE_SECONDS, FENCE_WINDOW
```
Boots a producer (bootstraps via the seed, caches the per-broker listener metadata), then applies `fence.sh primary --mode partial-seed` (blocks ONLY the bootstrap `:9092` on the NLB-front-end NACLs, leaves the per-broker listener ports open).

Result: the producer keeps acking `cluster=primary` with ZERO switch events while the primary HWM advances => PINNED, no failover => split-brain if the secondary were promoted. Proves the NLB-front-end fence must cover EVERY Kafka listener port -- the cluster-assigned per-broker/seed ports (on the test cluster: 30292 seed, 32192-32194 per-broker), not just the bootstrap `:9092`. Discover them with `aws elbv2 describe-listeners`. (A NACL deny on those ports works because the client's real source IP is still visible at the NLB ingress; the NLB only SNATs on its NLB -> target leg. The remaining gap is uncontrolled teams whose hosts sit inside the NLB subnets, and full split-brain prevention, both of which need a broker-side write-admission fence.)

### S4 - primary returns after failover
```bash
bash scripts/scenario-s4-primary-returns.sh  # knobs: PART
bash scripts/reset-to-steady-state.sh        # env is left promoted
```
Does a complete failover (producer switches to the secondary), then UNFENCES the old primary and probes it with `try-produce.sh`.

Result: (1) the old primary still ACCEPTS writes after failover (no broker fence) = split-brain hole; (2) our sticky producer correctly does NOT return to it; (3) the two clusters diverge. Proves the NLB-front-end fence is transient (it stops external client VPCs only while applied) and that a persistent broker-side write-admission fence is needed to keep the old primary refusing writes until failback.

### S5 - long-lived vs fresh consumer / dual-read continuity
Covered by the dual-read consumer used in S1/S4. A long-lived librdkafka/franz-go consumer that rides a promote stalls on `UNKNOWN_TOPIC_ID` (new topic id); the dual-read consumer (reads BOTH clusters, dedups by the app key `seq` -- see `client-contract.md` for why `seq` and not offset) sidesteps it with RTO ~0. Scored by `score-failover.sh` (restarts, served_by flip, gaps).

### S9 - failback (round trip)
```bash
bash scripts/reset-to-steady-state.sh
# Producer QUIESCED before the failback drain (the 0-loss path):
QUIESCE_BEFORE_FAILBACK=1 bash scripts/scenario-failback-alternating.sh
```
Drives the dual-read consumer + an alternating producer through failover -> recovery -> failback (`failback.sh`: reverse SL, fence secondary, drain, promote original, re-establish forward SL).

Measured (cluster truth, both clusters):
- **Consumer** fails back automatically: restartCount 0 across the full round trip, 0 gaps, 0 dups, delivery confirmed from the re-promoted primary.
- **Cluster-side**: reverse RPO 0; `failback.sh` automates the reverse-link / drain / promote.
- **Producer, QUIESCED before the drain (`QUIESCE_BEFORE_FAILBACK=1`)**: 0 loss -- every acked record (0..N) is durable on BOTH clusters. This is the documented-safe failback (quiesce -> drain -> promote), a PLANNED producer restart; the consumer does not restart.
- **Producer NOT quiesced** (drops the flag): loses a TAIL (measured 1302 records) -- writes during the failback topology churn are acked then discarded when the topology settles. This is the customer-side-fence limitation (same class as S4); guaranteed 0-loss without quiescing needs a broker-side write-admission fence.

IMPORTANT measurement note: `topic-truth.sh`'s "contiguous, no gaps" check only catches HOLES, not a truncated TAIL. The authoritative loss check joins the producer's acked-seq set against cluster truth (acked-but-not-durable = loss); the tail loss above is invisible to a gaps-only check.

### S10 - dual-read consumer group: distinct vs shared
```bash
bash scripts/scenario-consumer-group.sh      # knobs: MODES, TOPIC, PART, RATE_PER_SEC
```
Runs a Python dual-read consumer + switch producer through a controlled failover in BOTH group modes (`GROUP_MODE=distinct`, then `shared`), bouncing the consumer pod after the promote to force a resume-from-committed, then scores producer-acked vs consumer-delivered. DISTINCT (`<group>-primary` / `<group>-secondary`) resumes each reader from its OWN committed offset -> no skip -> 0 loss. SHARED lets the shadow link's offset sync clobber the secondary reader's position -> it skips acked records (silent loss). Prints a `CGRESULT` line per mode: `distinct` skip_loss should be 0; `shared` shows the loss. The shadow link replicates ALL group offsets (`group_filters: ["*"]`), which is why distinct groups are mandatory for dual-read; this is the proof.

## Helpers (reusable cluster-truth tools)

- `scripts/topic-hwm.sh <primary|secondary> [topic] [parts]` - per-partition + total high-watermark on a cluster (one-shot pod; independent of the SL API).
- `scripts/try-produce.sh <primary|secondary> [topic] [part] [count]` - attempt N writes; prints `ACKED n of count` (confirm-writable probe).
- `scripts/group-offset.sh <primary|secondary> <group> [topic] [parts]` - a consumer group's COMMITTED offset on a cluster (non-destructive `committed()` probe; proves the shadow link's group-offset sync in scenario 10).
- `scripts/shadowlink-status.sh` - authoritative SL link + per-topic replication state and lag.

## How results feed the deliverable

Each scenario's printed verdict + artifacts back a row in `docs/findings.md`. S2 sizes the disaster RPO; S3 and S4 are the empirical case for the broker-side write-admission fence. Nothing is asserted that a script here does not measure.

## Measurement scaffolding (hardened harness)

Early runs had issues caused by the harness, not the system (a dirty topic, clients torn down before the consumer caught up, in-process ledgers that truncate at teardown). Every scenario now uses a shared, vetted scaffolding so measurements are trustworthy:

- `scripts/scenario-lib.sh` (sourced by every scenario):
  - `preflight_clean [topic]` - asserts a clean slate (shadow link lag 0, no fence, EMPTY topic, no stray client deploys) and **dies loudly** otherwise. Run `reset-to-steady-state.sh` first to get the clean slate; this verifies it.
  - `wait_until <timeout> <desc> -- <cmd>` - condition-based waits instead of fixed `sleep`s (no more "too short = missed the event / too long = wasted time").
  - `wait_quiescent <consumer_ledger> <producer_max_seq> <timeout>` - after the producer is stopped, wait until the consumer has caught up to the producer's last seq, so the measurement window is complete before scoring (no "tail in flight" gaps).
  - `final_reconcile [topic]` - authoritative loss check from cluster truth on both clusters (not from in-process ledgers).
- `scripts/topic-truth.sh <primary|secondary> [topic]` - consumes the topic from earliest and reports, per client, distinct seq count / max / **gaps in 0..max**. Contiguous = no loss. This is the loss number to trust, because it reads what is durable on the cluster, independent of any ledger that can drop lines under backpressure or be cut off at teardown.

Standard scenario flow (enforced by the scripts):
`reset-to-steady-state.sh` -> scenario `preflight_clean` -> run -> stop producer -> `wait_quiescent` -> score (in-process) -> `final_reconcile` (cluster truth).
The loss-measuring scenarios (`scenario-rpcn-producer`, `scenario-failback-alternating`, `scenario-score-kjs-rpcn`, `scenario-consumer-group`) use the full flow incl. quiescence + reconcile; `s4` adds reconcile (divergence); `s2`/`s3` use preflight only (S2's flooded topic is too large to consume; S3 does not promote).
