#!/usr/bin/env bash
# Two-phase BYOVPC cluster apply for BOTH regions, in parallel.
#
# Phase 1 (-target=module.customer_eks) is REQUIRED: the upstream
# redpanda-data/redpanda-byovpc/aws module evaluates `count` against a
# vpc_id that is unknown at plan time when chained, so the customer VPC/EKS
# must exist before the full apply can plan the BYOC resources.
#
# Per-region output goes to scripts/.tf-apply-<role>.log (gitignored).
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need terraform
require_env REDPANDA_CLIENT_ID REDPANDA_CLIENT_SECRET

apply_region() {
  local role="$1" dir log p1 rc
  dir="$(tf_dir_for_role "$role")"
  log="$SCRIPT_DIR/.tf-apply-${role}.log"
  {
    echo "=== [$role] PHASE 1 (-target=module.customer_eks) $(date -u) ==="
    terraform -chdir="$dir" apply -target=module.customer_eks -auto-approve -input=false && p1=0 || p1=$?
    if [[ "$p1" -eq 0 ]]; then
      echo "=== [$role] PHASE 2 (full apply) $(date -u) ==="
      terraform -chdir="$dir" apply -auto-approve -input=false && rc=0 || rc=$?
    else
      rc="$p1"
      echo "=== [$role] PHASE 1 FAILED rc=$rc ==="
    fi
    echo "=== [$role] EXIT rc=$rc $(date -u) ==="
  } >"$log" 2>&1
  return "$rc"
}

log "applying primary + secondary in parallel (two-phase). Tail logs:"
log "  tail -f $SCRIPT_DIR/.tf-apply-primary.log"
log "  tail -f $SCRIPT_DIR/.tf-apply-secondary.log"

apply_region primary &
PP=$!
apply_region secondary &
PS=$!

rc_p=0; rc_s=0
wait "$PP" || rc_p=$?
wait "$PS" || rc_s=$?

log "primary rc=$rc_p  secondary rc=$rc_s"
if [[ "$rc_p" -eq 0 && "$rc_s" -eq 0 ]]; then
  log "BOTH REGIONS APPLIED OK"
else
  die "apply failed (primary=$rc_p secondary=$rc_s) - see scripts/.tf-apply-*.log"
fi
