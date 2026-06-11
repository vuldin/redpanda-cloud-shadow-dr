#!/usr/bin/env bash
# bootstrap-byoc-users.sh <primary|secondary>
#
# Provisions SCRAM users (demo-admin + demo-workload) + ACLs on the BYOC
# cluster of the given region. Runs terraform INSIDE a K8s Job in the
# customer EKS so it has VPC-peered reachability to the cluster's
# private cluster_api_url.
#
# Side-effects:
#   - Creates K8s Secrets byoc-admin-credentials + byoc-workload-credentials
#     in the `clients` namespace so the client workloads + in-EKS RPC pods can
#     mount them.
#   - Writes a byoc-user-bootstrap-tf ConfigMap with the byoc_users
#     terraform module content.
#   - Writes a byoc-user-bootstrap-creds Secret with the OAuth + bootstrap
#     creds the Job consumes.
#   - Applies + waits for the Job.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

need kubectl
need envsubst
need openssl

ROLE="${1:?usage: bootstrap-byoc-users.sh <primary|secondary>}"
TF_DIR="$(tf_dir_for_role "$ROLE")"
KCTX="$(kctx_for_role "$ROLE")"
require_env REDPANDA_CLIENT_ID REDPANDA_CLIENT_SECRET

CLUSTER_API_URL="$(tf_output "$TF_DIR" byoc_dataplane_api_url)"
ADMIN_USER="$(tf_output "$TF_DIR" byoc_admin_user)"
WORKLOAD_USER="$(tf_output "$TF_DIR" byoc_workload_user)"
[[ -n "$CLUSTER_API_URL" ]] || die "byoc_dataplane_api_url empty -- cluster not ready"

log "ensuring clients namespace exists"
kubectl --context "$KCTX" create namespace clients --dry-run=client -o yaml | kubectl --context "$KCTX" apply -f -

# Generate passwords on the dev box so they end up in the K8s Secret
# regardless of whether the Job actually succeeds. Re-runs reuse the
# Secret if it already exists (so passwords stay stable across retries
# until the operator explicitly deletes the Secret).
read_or_create_pw() {
  local secret_name=$1
  local ns="${2:-connect}"
  if kubectl --context "$KCTX" -n "$ns" get secret "$secret_name" >/dev/null 2>&1; then
    kubectl --context "$KCTX" -n "$ns" get secret "$secret_name" -o jsonpath='{.data.password}' | base64 -d
  else
    openssl rand -base64 24 | tr -d '/+=' | head -c 24
  fi
}

# For multi-bootstrap (one client credential valid on BOTH clusters), the
# workload + admin passwords MUST be identical across regions. The PRIMARY
# region is canonical; SECONDARY reuses primary's passwords (falls back to
# generate only if primary's secret isn't there yet).
canonical_pw() {
  local secret_name=$1
  if [[ "$ROLE" == "secondary" ]]; then
    local kp; kp="$(kctx_for_role primary)"
    if kubectl --context "$kp" -n clients get secret "$secret_name" >/dev/null 2>&1; then
      kubectl --context "$kp" -n clients get secret "$secret_name" -o jsonpath='{.data.password}' | base64 -d
      return
    fi
  fi
  read_or_create_pw "$secret_name"
}

ADMIN_PASSWORD="$(canonical_pw byoc-admin-credentials)"
WORKLOAD_PASSWORD="$(canonical_pw byoc-workload-credentials)"

log "rendering byoc-user-bootstrap-tf ConfigMap (terraform module content)"
kubectl --context "$KCTX" -n clients create configmap byoc-user-bootstrap-tf \
  --from-file="$PROJECT_DIR/terraform/modules/byoc_users/main.tf" \
  --from-file="$PROJECT_DIR/terraform/modules/byoc_users/variables.tf" \
  --from-file="$PROJECT_DIR/terraform/modules/byoc_users/outputs.tf" \
  --dry-run=client -o yaml | kubectl --context "$KCTX" apply -f -

# Inject a backend.tf via the same ConfigMap so terraform stores state in
# a K8s Secret in the connect namespace -- no S3 backend required.
kubectl --context "$KCTX" -n clients patch configmap byoc-user-bootstrap-tf \
  --type=merge -p "{\"data\":{\"backend.tf\":\"terraform {\\n  backend \\\"kubernetes\\\" {\\n    secret_suffix = \\\"byoc-users-state\\\"\\n    namespace = \\\"clients\\\"\\n  }\\n}\"}}"

log "rendering byoc-user-bootstrap-creds Secret"
kubectl --context "$KCTX" -n clients create secret generic byoc-user-bootstrap-creds \
  --from-literal=client_id="$REDPANDA_CLIENT_ID" \
  --from-literal=client_secret="$REDPANDA_CLIENT_SECRET" \
  --from-literal=cluster_api_url="$CLUSTER_API_URL" \
  --from-literal=admin_user="$ADMIN_USER" \
  --from-literal=admin_password="$ADMIN_PASSWORD" \
  --from-literal=workload_user="$WORKLOAD_USER" \
  --from-literal=workload_password="$WORKLOAD_PASSWORD" \
  --dry-run=client -o yaml | kubectl --context "$KCTX" apply -f -

log "rendering Job manifest + applying"
export ROLE
envsubst '${ROLE}' < "$PROJECT_DIR/k8s/jobs/byoc-user-bootstrap-job.yaml.tmpl" \
  | kubectl --context "$KCTX" apply -f -

log "waiting for Job byoc-user-bootstrap-${ROLE} to complete (timeout 5m)"
if ! kubectl --context "$KCTX" -n clients wait \
    --for=condition=Complete "job/byoc-user-bootstrap-${ROLE}" --timeout=300s; then
  log "Job did NOT complete. Logs:"
  kubectl --context "$KCTX" -n clients logs "job/byoc-user-bootstrap-${ROLE}" --tail=200 || true
  die "byoc-user-bootstrap-${ROLE} Job failed"
fi

log "Job complete. Writing demo-admin + demo-workload credentials into K8s Secrets across namespaces"
for ns in clients; do
  kubectl --context "$KCTX" -n "$ns" create secret generic byoc-admin-credentials \
    --from-literal=username="$ADMIN_USER" \
    --from-literal=password="$ADMIN_PASSWORD" \
    --dry-run=client -o yaml | kubectl --context "$KCTX" apply -f -

  kubectl --context "$KCTX" -n "$ns" create secret generic byoc-workload-credentials \
    --from-literal=username="$WORKLOAD_USER" \
    --from-literal=password="$WORKLOAD_PASSWORD" \
    --dry-run=client -o yaml | kubectl --context "$KCTX" apply -f -
done

log "bootstrap-byoc-users.sh ($ROLE) complete"
log "  admin user:    $ADMIN_USER"
log "  workload user: $WORKLOAD_USER"
log "  (passwords in K8s Secrets byoc-{admin,workload}-credentials)"
