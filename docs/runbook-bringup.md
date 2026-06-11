# Bring-up runbook (reproducible)

Stand up the full two-region environment from a clean checkout. The clusters and supporting AWS resources are billable; tear them down when done (last section).

## Prerequisites

### Tools (on the machine you run this from)

| Tool | Min version | Why |
|---|---|---|
| Terraform | 1.6+ | provision the BYOVPC clusters + customer EKS |
| AWS CLI | v2 | create/destroy the AWS resources + update kubeconfig |
| kubectl | 1.28+ | drive the customer EKS clusters |
| jq | 1.6+ | JSON wrangling in the scripts |
| curl | any | Redpanda Cloud control-plane + dataplane API calls |
| openssl | any | generate SCRAM passwords |
| envsubst (gettext) | any | render the user-bootstrap Job manifest |
| docker | any | build + push the Java/Rust client images (optional) |
| git | any | clone this repo |

`rpk` is not required locally: topic creation runs `rpk` from an in-EKS pod (the BYOC cluster API is private).

### Access / accounts

- **AWS account** with admin-level access in the two target regions (default `us-east-1` + `us-west-2`). The BYOVPC clusters and EKS are created here. An SSO profile is fine. Confirm with `aws sts get-caller-identity`.
- **Redpanda Cloud organization** + an **OAuth service account** (client id + secret) with rights to create networks, clusters, shadow links, and dataplane secrets (Cloud Console -> Service accounts).
- **Enterprise license:** Shadowing is an enterprise feature; both clusters need it.

### CIDRs / regions

Defaults: primary `10.10.0.0/16` (us-east-1), secondary `10.20.0.0/16` (us-west-2) - non-overlapping so they can be peered. Change in `terraform/envs/*/terraform.tfvars` if they conflict in your account.

## One-time config

```
cp .env.example .env     # fill in:
#   AWS_PROFILE, AWS_ACCOUNT_ID, PRIMARY_REGION, SECONDARY_REGION
#   REDPANDA_CLIENT_ID, REDPANDA_CLIENT_SECRET
#   CRED_MODEL=scram (or mtls), SHADOW_LINK_NAME (default operational-to-dr)
#   KCTX_PRIMARY / KCTX_SECONDARY kube-context names
# set aws_account_id in terraform/envs/{primary,secondary}/terraform.tfvars too
```

All scripts source `.env` (via `scripts/common.sh`).

## Bring-up (one command)

```
./scripts/run-test.sh up
```

`up` runs this validated sequence (each step is also a standalone script you can run individually):

1. `apply-clusters.sh` - two-phase `terraform apply` for both regions (provisions the BYOVPC clusters + customer EKS). ~45-60 min, billable.
2. `aws eks update-kubeconfig` for both regions (serial, to avoid racing `~/.kube/config`).
3. `bootstrap-byoc-users.sh primary` then `bootstrap-byoc-users.sh secondary` - creates the SCRAM users, the `clients` namespace, and the `byoc-{admin,workload}-credentials` secrets. Primary is canonical; the secondary reuses the primary's passwords so the SAME credential authenticates to both clusters.
4. `setup-cross-region-peering.sh` - cross-region VPC peering between the two BYOVPC VPCs, plus routes both ways. This is the validated cross-region path (no PrivateLink required); the seed FQDN resolves to broker private IPs over the peering connection.
5. `create-topic.sh` - creates the test topic on the primary (Shadowing replicates it to the shadow).
6. `configure-shadowlink.sh` then `wait-shadowlink-synced.sh` - the forward shadow link (primary -> secondary), waited until synced (lag 0).
7. `reset-to-steady-state.sh` - lands in a clean steady state: primary active, secondary read-only shadow, lag 0, no fence.

## Deploy the DR clients (optional)

The scenario scripts deploy their own pods, so this is only needed to run the full client matrix together.

```
./scripts/push-to-ecr.sh "$PRIMARY_REGION"   # build + push the Java/Rust/Go images
REGISTRY=<acct>.dkr.ecr.$PRIMARY_REGION.amazonaws.com ./scripts/deploy-clients.sh
```

`deploy-clients.sh` creates the `shadow-dr-client-env` + per-language source ConfigMaps, templates the ECR registry into `k8s/clients/all-clients.yaml`, and deploys the dual-read consumer + switch producer for every engine into the `clients` namespace of the primary EKS.

## Run a failover scenario

See [`scenarios.md`](scenarios.md) for the full list. For example:

```
bash scripts/reset-to-steady-state.sh           # clean slate
QUIESCE_BEFORE_FAILBACK=1 bash scripts/scenario-failback-alternating.sh   # failover + failback, scored
```

Each scenario prints a verdict and writes artifacts; loss is confirmed from authoritative cluster truth via `topic-truth.sh` / the `final_reconcile` step, not only from in-process ledgers.

## Teardown (stop billing)

```
./scripts/run-test.sh down
```

`down` deletes the shadow links on both clusters (best effort), unfences both, and runs `terraform destroy` for both regions in parallel.

Note: stuck `STATE_DELETING` clusters and orphaned AWS resources (NLBs, EIPs, ENIs) may need a manual sweep in the Redpanda Cloud Console + AWS console (a known BYOC teardown rough edge).
