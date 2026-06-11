#!/usr/bin/env bash
# create-topic.sh
#
# Creates the test topic on the PRIMARY (source) cluster. One partition per
# client so each (client, partition) sequence maps cleanly to offsets for
# reconciliation. Shadowing replicates it to the shadow cluster automatically.
#
# Runs rpk from an in-EKS pod (the BYOC cluster API is private).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need kubectl; need jq

TOPIC="${TOPIC:-dr-test}"
PARTITIONS="${TOPIC_PARTITIONS:-8}"
RF="${TOPIC_RF:-3}"
RPK_IMAGE="${RPK_IMAGE:-docker.redpanda.com/redpandadata/redpanda:latest}"

KP="$(kctx_for_role primary)"
SEED="$(tf_output_json "$TF_PRIMARY_DIR" byoc_seed_brokers | jq -r '.[0]')"
[[ -n "$SEED" && "$SEED" != "null" ]] || die "primary seed broker empty"
ADMU="$(kubectl --context "$KP" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.username}' | base64 -d)"
ADMP="$(kubectl --context "$KP" -n clients get secret byoc-admin-credentials -o jsonpath='{.data.password}' | base64 -d)"
[[ -n "$ADMU" && -n "$ADMP" ]] || die "admin creds empty (run bootstrap-byoc-users.sh primary first)"

log "creating topic '$TOPIC' (partitions=$PARTITIONS rf=$RF) on primary seed=$SEED"
kubectl --context "$KP" -n clients run "rpk-mktopic-$RANDOM" \
  --rm -i --restart=Never --image="$RPK_IMAGE" --command -- \
  rpk topic create "$TOPIC" -p "$PARTITIONS" -r "$RF" \
  -X brokers="$SEED" -X user="$ADMU" -X pass="$ADMP" \
  -X sasl.mechanism=SCRAM-SHA-256 -X tls.enabled=true
log "topic '$TOPIC' created on primary (Shadowing will replicate it to the shadow)."
