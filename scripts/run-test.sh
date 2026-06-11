#!/usr/bin/env bash
# run-test.sh <up|down>
#
# Two-region Redpanda cross-region DR test environment. Wraps the validated
# peering-based bring-up (cross-region VPC peering for client networking)
# into a single orchestrator.
#
# up:
#   1. apply-clusters.sh             : two-region BYOVPC terraform apply
#   2. aws eks update-kubeconfig     : both regions (serial; avoids ~/.kube race)
#   3. bootstrap-byoc-users.sh       : primary then secondary (shared creds)
#   4. setup-cross-region-peering.sh : cross-region VPC peering
#   5. create-topic.sh               : test topic on the primary (shadowed)
#   6. configure-shadowlink.sh       : forward SL primary -> secondary
#      wait-shadowlink-synced.sh     : wait until the SL is healthy
#   7. reset-to-steady-state.sh      : primary active, secondary read-only, no fence
#   8. (optional) push-to-ecr.sh + deploy-clients.sh  : build + deploy clients
#         opt-in via BUILD_IMAGES=1 and/or DEPLOY_CLIENTS=1 (default off so the
#         core bring-up stays fast).
#
# down:
#   0. DeleteShadowLink on both clusters (best effort)
#   1. unfence.sh primary + shadow   (best effort)
#   2. terraform destroy both regions (parallel)
#
# Idempotent where the underlying scripts are: up after up = mostly no-op;
# down after down = no-op.

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
# shellcheck source=lib-byoc-admin.sh
source "$SCRIPT_DIR/lib-byoc-admin.sh"

CMD="${1:?usage: run-test.sh <up|down>}"

tf_destroy_async() {
  local dir=$1 logfile=$2
  ( cd "$dir" && terraform destroy -auto-approve -input=false >>"$logfile" 2>&1 ) &
}

up() {
  log "==== Phase 1: terraform apply primary + secondary (two-phase, parallel) ===="
  "$SCRIPT_DIR/apply-clusters.sh" || die "apply-clusters.sh failed; see scripts/.tf-apply-*.log"

  log "==== Phase 2: update kubeconfig for both regions (serial; avoids ~/.kube race) ===="
  for role in primary secondary; do
    tf="$(tf_dir_for_role "$role")"
    eks_name="$(tf_output "$tf" eks_cluster_name)"
    region="$(region_for_role "$role")"
    kctx="$(kctx_for_role "$role")"
    [[ -n "$eks_name" ]] || die "$role eks_cluster_name output empty (terraform applied?)"
    aws eks update-kubeconfig --region "$region" --name "$eks_name" --alias "$kctx" >/dev/null
    log "  $role kubeconfig set: context=$kctx"
  done

  log "==== Phase 3: bootstrap BYOC users (primary canonical, then secondary) ===="
  "$SCRIPT_DIR/bootstrap-byoc-users.sh" primary   || die "bootstrap-byoc-users.sh primary failed"
  "$SCRIPT_DIR/bootstrap-byoc-users.sh" secondary || die "bootstrap-byoc-users.sh secondary failed"

  log "==== Phase 4: cross-region VPC peering ===="
  "$SCRIPT_DIR/setup-cross-region-peering.sh" || die "setup-cross-region-peering.sh failed"

  log "==== Phase 5: create test topic on the primary (Shadowing replicates it) ===="
  "$SCRIPT_DIR/create-topic.sh" || die "create-topic.sh failed"

  log "==== Phase 6: configure forward shadow link (primary -> secondary) + wait ===="
  "$SCRIPT_DIR/configure-shadowlink.sh"    || die "configure-shadowlink.sh failed"
  "$SCRIPT_DIR/wait-shadowlink-synced.sh"  || die "wait-shadowlink-synced.sh failed"

  log "==== Phase 7: reset to steady state (primary active, secondary read-only, no fence) ===="
  "$SCRIPT_DIR/reset-to-steady-state.sh" || die "reset-to-steady-state.sh failed"

  if [[ "${BUILD_IMAGES:-0}" == "1" ]]; then
    log "==== Phase 8a: build + push client images to ECR (primary region) ===="
    "$SCRIPT_DIR/push-to-ecr.sh" "$(region_for_role primary)" \
      || warn "push-to-ecr.sh failed; java/rust clients won't have images"
  fi
  if [[ "${DEPLOY_CLIENTS:-0}" == "1" ]]; then
    log "==== Phase 8b: deploy the DR clients ===="
    "$SCRIPT_DIR/deploy-clients.sh" || warn "deploy-clients.sh failed"
  fi

  log ""
  log "================================================================"
  log "  Bring-up complete. Environment is UP and at STEADY STATE:"
  log "    primary   = active (writable, reachable)"
  log "    secondary = read-only shadow (forward SL replicating)"
  log "    no network fence; clients scaled to 0"
  log ""
  log "  To build + deploy the DR clients:"
  log "    ./scripts/push-to-ecr.sh $(region_for_role primary)"
  log "    REGISTRY=<printed-by-push-to-ecr> ./scripts/deploy-clients.sh"
  log "    (or re-run: BUILD_IMAGES=1 DEPLOY_CLIENTS=1 $(basename "$0") up)"
  log ""
  log "  To run a failover/failback scenario: see docs/scenarios.md"
  log "================================================================"
}

down() {
  log "==== Phase 0: DeleteShadowLink on both clusters (best effort) ===="
  # SL names come from env. SHADOW_LINK_NAME is the forward link; if it is set
  # we also try its reverse (<name>-reverse) used by failback. Default forward
  # name matches configure-shadowlink.sh.
  local sl_fwd="${SHADOW_LINK_NAME:-operational-to-dr}"
  local sl_names=("$sl_fwd")
  [[ -n "${SHADOW_LINK_NAME:-}" ]] && sl_names+=("${SHADOW_LINK_NAME}-reverse")
  local token=""
  token="$(mint_cloud_token 2>/dev/null || echo "")"
  if [[ -n "$token" ]]; then
    for role in primary secondary; do
      local tf api
      tf="$(tf_dir_for_role "$role")"
      api="$(tf_output "$tf" byoc_dataplane_api_url 2>/dev/null || echo "")"
      [[ -n "$api" ]] || continue
      local kctx; kctx="$(kctx_for_role "$role")"
      for sl_name in "${sl_names[@]}"; do
        curl -sS -X DELETE \
          -H "Authorization: Bearer ${token}" \
          "${api%/}/v1/shadow-links/${sl_name}" >/dev/null 2>&1 || true
      done
    done
  else
    warn "could not mint Cloud token; skipping ShadowLink delete (control-plane SLs are removed on destroy anyway)"
  fi

  log "==== Phase 1: unfence primary + shadow (best effort) ===="
  "$SCRIPT_DIR/unfence.sh" primary 2>/dev/null || true
  "$SCRIPT_DIR/unfence.sh" shadow  2>/dev/null || true

  log "==== Phase 2: terraform destroy primary + secondary (parallel) ===="
  local plog="$PROJECT_DIR/.tf-destroy-primary.log" slog="$PROJECT_DIR/.tf-destroy-secondary.log"
  : > "$plog"; : > "$slog"
  tf_destroy_async "$TF_PRIMARY_DIR"   "$plog"
  PID_P=$!
  tf_destroy_async "$TF_SECONDARY_DIR" "$slog"
  PID_S=$!
  log "  primary destroy log:   $plog"
  log "  secondary destroy log: $slog"
  wait "$PID_P" || warn "primary destroy failed; see $plog"
  wait "$PID_S" || warn "secondary destroy failed; see $slog"

  log ""
  log "teardown complete."
  log "NOTE: stuck STATE_DELETING clusters + orphaned AWS resources (NLBs, EIPs,"
  log "      ENIs, cross-region peering) may need a manual sweep in the Redpanda"
  log "      Cloud Console + the AWS console (a known BYOC teardown rough edge)."
}

case "$CMD" in
  up)   up ;;
  down) down ;;
  *)    die "usage: run-test.sh <up|down>" ;;
esac
