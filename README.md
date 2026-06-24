# redpanda-cloud-shadow-dr

A reproducible test harness that validates client-transparent cross-region disaster recovery for Redpanda Cloud (BYOC / managed). Clients keep producing and consuming through a full region failover with no restart and no reconfiguration.

It is built on Redpanda Shadowing, which is Redpanda's asynchronous, offset-preserving, cross-region, built-in replication. This project also defines an application-level client pattern and a network fence. There is no proxy in the data path. This version of this project targets Redpanda's managed offering (BYOC / Cloud), not self-hosted.

It answers, with measured evidence rather than assertion, per client library:

- Does the client keep producing and consuming through a region failover with no restart and no config change?
- What is the RPO/RTO, and is there any silent data loss?
- Does the client fail back to the original region cleanly?

See [`docs/findings.md`](docs/findings.md) for the full measured results, and [`docs/follow-ups.md`](docs/follow-ups.md) for open work.

## The approach

Each client is configured once with both regions' clusters and never reconfigured. The following pieces make a region failover transparent:

- Dual-read consumers: Consumers read both clusters concurrently, one reader per cluster. No single consumer ever rides through a promote, so there is no topic-ID stall and no truncation-skip exposure. On failover the dead region's reader simply goes quiet and the live one keeps delivering (RTO ~0).
- Dedup by `seq`: Consumers de-duplicate records by an application key (the record `seq`), not the Kafka offset. The switch producer rewinds and re-produces boundary records, which then land at new offsets... offset-based dedup would let a duplicate through (see [`docs/client-contract.md`](docs/client-contract.md)).
- Distinct consumer groups: Each reader uses a distinct consumer group (`-primary`/`-secondary`). The shadow link replicates group offsets, so one shared group would let the primary reader's committed offset clobber the secondary and silently skip records on failover. This is focused on and measured in scenario 10 (see [`docs/scenarios.md`](docs/scenarios.md)).
- Switch producers: Producers switch clusters explicitly and rewind. A producer writes to the active region; after N consecutive delivery failures it switches to the other region and re-sends from the last acknowledged record, so no acknowledged record is lost. Two variants are possible: **sticky** (switch once and stay; operator-driven failback) and **alternating** (follow whichever region is reachable; automatic failover and failback).
- A fence makes the cutover deterministic. Today this is a network fence applied at the cluster's Kafka NLB front end (the NACLs of every subnet the Kafka NLB has ENIs in -- in BYOVPC that spans the broker subnets AND the EKS subnets, so two NACLs); on the Kafka listener ports (the bootstrap 9092 plus the cluster-assigned per-broker/seed listener ports) it allows the Redpanda BYOVPC CIDR + the peer cluster's broker-subnet CIDRs (so the shadow-link drain stays alive) and denies 0.0.0.0/0, which moves external client VPCs off a failed region. The real client source IP is still visible at the NLB ingress (the NLB only SNATs on its NLB -> target leg), so the deny actually takes effect there. The cluster-side promote is the Shadowing FailOver. A broker-side write-admission fence would make the cutover fully deterministic (see Constraints and `docs/follow-ups.md`) and is not yet available.

All of this is **deploy-time** application code/config. There are no required actions during a failure and there are no client restarts. Reference implementations for every client/engine are in [`clients/`](clients/) (Python, Java, Rust, Node-kafkajs, Node-confluent, raw franz-go, and Redpanda Connect / RPCN); the per-client config that matters is summarized in [`docs/findings.md`](docs/findings.md).

## Headline measured results

One controlled cross-region failover, each engine on its own topic, scored uniformly from each client's ledger plus authoritative cluster truth:

| Engine | Consumer (dual-read) | Producer RTO | Restarts | Dups | Data loss |
|---|---|---|---|---|---|
| RPCN / franz-go (fallback output) | RTO ~0 | ~4.6s | 0 | 0 | 0 |
| Java / kafka-clients | RTO ~0 | ~13s | 0 | 0 | 0 |
| Python / confluent-kafka (librdkafka) | RTO ~0 | ~13s | 0 | 0 | 0 |
| Rust / rdkafka (librdkafka) | RTO ~0 | ~20s | 0 | 0 | 0 |
| Node / kafkajs | RTO ~0 | ~18-54s* | 0 | 0 | 0 |

\* kafkajs has no native rebootstrap and the slowest default timeouts; the explicit-switch producer is what makes it pass, with the per-send deadline tuned down.

- **RPO, controlled failover (drain-first): 0** -- the procedure drains the shadow link to lag 0 before severing, so the shadow region holds every acknowledged record.
- **RPO, total region loss:** the un-replicated tail at the instant of loss (the irreducible floor of asynchronous replication); under a sustained max-rate flood the measured tail was median 0 / max ~5,800 records (~0.07s of in-flight data).
- **Failback** is validated, with a nuance: the dual-read consumer fails back automatically (0 loss, 0 restarts), but the producer must be **stopped** before the failback drain to be 0-loss. This is a planned producer restart for a 0 data-loss failback; the consumer does not restart). A continuously-writing producer loses a tail during the failback topology churn unless restarted or backed by a broker-side write fence. See `docs/findings.md` scenario 9.

## Quickstart

This provisions real, billable clusters in two regions. See `docs/runbook-bringup.md`](docs/runbook-bringup.md) for the full prerequisites (tools, an AWS account with admin in both regions, a Redpanda Cloud OAuth service account, and an enterprise license for Shadowing).

```bash
cp .env.example .env    # fill in: AWS profile + account, the two
                                            # regions, Redpanda Cloud client id/secret,
                                            # CRED_MODEL, SHADOW_LINK_NAME
# set aws_account_id in terraform/envs/{primary,secondary}/terraform.tfvars

./scripts/run-test.sh up                    # provisions both clusters + EKS, peers them,
                                            # creates the topic + forward shadow link,
                                            # and lands in a clean steady state

BUILD_IMAGES=1 ./scripts/push-to-ecr.sh "$PRIMARY_REGION"   # java/rust/go client images
./scripts/deploy-clients.sh                                 # deploy the client matrix

# run a failover/failback scenario and read its verdict (see docs/scenarios.md):
bash scripts/reset-to-steady-state.sh
QUIESCE_BEFORE_FAILBACK=1 bash scripts/scenario-failback-alternating.sh

./scripts/run-test.sh down                  # tear everything down (stops billing)
```

## Repository layout

```
terraform/   2x BYOVPC cluster + customer EKS + SCRAM/mTLS users (per region)
scripts/     bring-up/teardown, fence/unfence, failover/failback, scenarios, scoring
clients/     per-engine client workloads (dual-read consumer + switch producer)
k8s/         client deployments, user-bootstrap job, observability
docs/        bring-up runbook, scenario runbook, client contract, findings, ADR,
             follow-ups (open work)
```

## Constraints worth knowing

- **BYOVPC is a managed environment.** The broker VPC is reconciled by Redpanda Cloud, so customer modifications inside it are reverted. The fence here is therefore a NACL change, not a broker change: it is applied at the Kafka NLB front end -- the NACLs of every subnet the Kafka NLB has ENIs in (the broker subnets AND the EKS subnets, usually two NACLs) -- denying 0.0.0.0/0 on the Kafka listener ports while allowing the Redpanda BYOVPC CIDR + the peer cluster's broker-subnet CIDRs. Redpanda Cloud does not reconcile subnet NACLs (only security groups), so the change survives. It moves external client VPCs off a region but cannot stop the old region from accepting writes globally (a client whose host is literally inside one of the NLB's subnets is not filtered; intra-subnet traffic bypasses the NACL -- not a concern when clients run in separate peered VPCs, the common case), nor do producer-only blocking (it is L3/L4, so it blocks Fetch too). A complete broker-side write-admission fence with deterministic cutover, RPO 0 on partial failure, and split-brain prevention is a Redpanda Cloud capability that is not yet built-in. The harness measures exactly what the NLB-front-end fence achieves and what still requires it.
- **Networking is VPC peering.** The two customer VPCs are peered across regions; the seed FQDN resolves to broker private IPs over the peering connection, so a never-reconfigured client can reach the other region after failover. No PrivateLink is required.
- **Credentials.** A shadow link replicates ACLs but not SCRAM passwords, so a client needs a credential valid on both clusters. Identical SCRAM credentials are pre-provisioned on both (`CRED_MODEL=scram`, validated) or one mTLS client cert trusted by both (`CRED_MODEL=mtls`; mTLS is supported on BYOC for AWS and GCP).
- **Shadowing is asynchronous**, so the total-region-loss RPO is the un-replicated tail at the instant of loss (a controlled drain-first failover drives it to 0).
