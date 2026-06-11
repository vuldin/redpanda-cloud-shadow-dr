#!/usr/bin/env bash
# deploy-clients.sh
#
# Deploy the DR client matrix into the `clients` namespace of the PRIMARY
# EKS. Every client runs a producer_switch + a dualread deployment against its
# own topic (sb-<client>); all pods live in the primary region and reach BOTH
# clusters (primary + secondary) over VPC peering.
#
# Engines:
#   - python, node-kafkajs, node-confluent : runtime install in the pod, source
#     mounted from a *-src ConfigMap created here.
#   - java, rust : prebuilt ECR images (run push-to-ecr.sh <primary-region>
#     FIRST). Their image refs are templated as __REGISTRY__ in the manifest.
#
# Inputs (all via terraform / env, nothing hardcoded):
#   - PRIMARY_SEED / SHADOW_SEED : byoc_seed_brokers[0] of each region.
#   - REGISTRY : ECR registry. Taken from env if set; otherwise derived as
#     <acct>.dkr.ecr.<primary-region>.amazonaws.com.
#
# Idempotent: ConfigMaps + Deployments are applied with dry-run|apply, so
# re-running refreshes them in place.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

need kubectl
need jq

TOPIC="${TOPIC:-dr-test}"
MANIFEST="$PROJECT_DIR/k8s/clients/all-clients.yaml"
[[ -f "$MANIFEST" ]] || die "manifest not found: $MANIFEST"

PRIMARY_SEED="$(tf_output_json "$(tf_dir_for_role primary)" byoc_seed_brokers | jq -r '.[0]')"
SHADOW_SEED="$(tf_output_json "$(tf_dir_for_role secondary)" byoc_seed_brokers | jq -r '.[0]')"
[[ -n "$PRIMARY_SEED" && "$PRIMARY_SEED" != "null" ]] || die "primary byoc_seed_brokers empty (terraform applied? bootstrap done?)"
[[ -n "$SHADOW_SEED"  && "$SHADOW_SEED"  != "null" ]] || die "secondary byoc_seed_brokers empty (terraform applied?)"

# Resolve the ECR registry the java/rust images live in. Prefer the caller's
# REGISTRY; otherwise derive it from the AWS account + the primary region.
REGISTRY="${REGISTRY:-}"
if [[ -z "$REGISTRY" ]]; then
  need aws
  ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
  PRIMARY_REGION_VAL="$(region_for_role primary)"
  REGISTRY="${ACCOUNT_ID}.dkr.ecr.${PRIMARY_REGION_VAL}.amazonaws.com"
  log "REGISTRY not set; derived $REGISTRY"
fi

log "deploying the DR clients into namespace 'clients' on $KCTX_PRIMARY"
log "  PRIMARY_SEED=$PRIMARY_SEED"
log "  SHADOW_SEED=$SHADOW_SEED"
log "  REGISTRY=$REGISTRY"

# Ensure the namespace exists (bootstrap-byoc-users.sh normally created it).
kubectl --context "$KCTX_PRIMARY" create namespace clients \
  --dry-run=client -o yaml | kubectl --context "$KCTX_PRIMARY" apply -f - >/dev/null

# Shared env ConfigMap consumed by every deployment via envFrom. Mirrors the
# keys the scenario scripts set.
log "creating/refreshing shadow-dr-client-env ConfigMap"
kubectl --context "$KCTX_PRIMARY" -n clients create configmap shadow-dr-client-env \
  --from-literal=PRIMARY_SEED="$PRIMARY_SEED" \
  --from-literal=SHADOW_SEED="$SHADOW_SEED" \
  --from-literal=BOOTSTRAP_SERVERS="$PRIMARY_SEED" \
  --from-literal=TOPIC="$TOPIC" \
  --from-literal=CONNECT_TIMEOUT=2s \
  --from-literal=METADATA_MAX_AGE=5s \
  --dry-run=client -o yaml | kubectl --context "$KCTX_PRIMARY" apply -f - >/dev/null

# Source ConfigMaps for the runtime-install engines.
log "creating/refreshing source ConfigMaps (python / node-kafkajs / node-confluent)"
kubectl --context "$KCTX_PRIMARY" -n clients create configmap python-client-src \
  --from-file=ledger_client.py="$PROJECT_DIR/clients/python/ledger_client.py" \
  --dry-run=client -o yaml | kubectl --context "$KCTX_PRIMARY" apply -f - >/dev/null
kubectl --context "$KCTX_PRIMARY" -n clients create configmap node-kafkajs-src \
  --from-file=index.js="$PROJECT_DIR/clients/node-kafkajs/index.js" \
  --dry-run=client -o yaml | kubectl --context "$KCTX_PRIMARY" apply -f - >/dev/null
kubectl --context "$KCTX_PRIMARY" -n clients create configmap node-confluent-src \
  --from-file=index.js="$PROJECT_DIR/clients/node-confluent/index.js" \
  --dry-run=client -o yaml | kubectl --context "$KCTX_PRIMARY" apply -f - >/dev/null

# Apply the matrix, substituting the ECR registry into the java/rust image refs.
log "applying all-clients.yaml (registry substituted)"
sed "s|__REGISTRY__|$REGISTRY|g" "$MANIFEST" \
  | kubectl --context "$KCTX_PRIMARY" apply -f -

# Wait for a representative set of deployments. The runtime-install pods
# (python/node) are slow to pull deps on first boot, so use a generous timeout
# and do NOT hard-fail -- the env is still usable while pods finish coming up.
log "waiting for deployments to become available (best effort, runtime installs are slow)"
for d in py-producer-switch py-dualread kjs-dualread nc-dualread; do
  kubectl --context "$KCTX_PRIMARY" -n clients rollout status "deploy/$d" --timeout=300s \
    >/dev/null 2>&1 \
    && log "  $d ready" \
    || warn "  $d not ready within timeout (still installing? check: kubectl --context $KCTX_PRIMARY -n clients get pods)"
done

log ""
log "DR clients deployed to namespace 'clients' (context $KCTX_PRIMARY)."
log "View client output:"
log "  kubectl --context $KCTX_PRIMARY -n clients get pods"
log "  kubectl --context $KCTX_PRIMARY -n clients logs -l client-group=dr --prefix --tail=20"
log "  kubectl --context $KCTX_PRIMARY -n clients logs -f deploy/py-dualread"
log ""
log "NOTE: the java + rust deployments need their images in ECR first."
log "      Run ./scripts/push-to-ecr.sh $(region_for_role primary) before (or alongside) this."
