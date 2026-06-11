#!/usr/bin/env bash
# Shared measurement scaffolding for scenario scripts. Source this after
# common.sh + lib-byoc-admin.sh. It exists because several early measurements
# were confounded by the HARNESS, not the system under test:
#   - a dirty topic (leftover data from a prior run) -> bogus loss numbers
#   - clients torn down before the consumer caught up -> "tail in flight" gaps
#   - relying on in-process ledgers that drop lines under backpressure
#   - fixed sleeps that were too short (missed the event) or too long (wasted)
# Use: preflight_clean -> run -> wait_quiescent -> final_reconcile.

# preflight_clean [topic] : assert a clean slate, die loudly otherwise.
#   - shadow link ACTIVE and lag 0
#   - no fence applied (.fence-state.json empty)
#   - topic is empty on the primary (no leftover records)
#   - no stray client deploys with replicas > 0
# Run reset-to-steady-state.sh first to GET a clean slate; this just verifies it.
preflight_clean() {
  local topic="${1:-dr-test}" kp ks api token lag fence n
  kp="$(kctx_for_role primary)"; ks="$(kctx_for_role secondary)"
  api="$(tf_output "$(tf_dir_for_role secondary)" byoc_dataplane_api_url)"
  token="$(mint_cloud_token)"
  # The dataplane lag query runs via a one-shot in-EKS curl pod, which can return
  # an empty body (-> lag -1) on a transient pod/network blip. Retry a few times
  # before treating it as a real non-zero lag, so a flaky probe does not abort.
  lag=-1
  for _ in 1 2 3 4 5; do
    lag="$(shadowlink_lag_total "$ks" "$api" "$token" "${SHADOW_LINK_NAME:-operational-to-dr}")"
    [[ "$lag" == "0" ]] && break
    sleep 5
  done
  [[ "$lag" == "0" ]] || die "preflight: shadow link lag is '$lag', not 0 after retries (run reset-to-steady-state.sh)"
  fence="$(jq -r 'to_entries|length' "$PROJECT_DIR/.fence-state.json" 2>/dev/null || echo 0)"
  [[ "$fence" == "0" ]] || die "preflight: a fence is still applied (.fence-state.json non-empty); unfence first"
  n="$(bash "$SCRIPT_DIR/topic-truth.sh" primary "$topic" 4 2>/dev/null | grep -c '^TRUTH client=' || true)"
  [[ "$n" == "0" ]] || die "preflight: topic '$topic' is NOT empty (leftover records) -> run reset-to-steady-state.sh"
  log "preflight OK: SL lag 0, no fence, topic '$topic' empty"
}

# wait_until <timeout_s> <desc> -- <cmd...> : poll cmd until exit 0 or timeout.
# Replaces fixed sleeps. Returns 0 if the condition held, 1 on timeout.
wait_until() {
  local timeout="$1" desc="$2"; shift 2; [[ "$1" == "--" ]] && shift
  local deadline=$(( $(date +%s) + timeout ))
  while [[ $(date +%s) -lt $deadline ]]; do
    if "$@" >/dev/null 2>&1; then log "wait_until: '$desc' satisfied"; return 0; fi
    sleep 3
  done
  warn "wait_until: '$desc' NOT satisfied within ${timeout}s"; return 1
}

# wait_quiescent <ledger_file> <target_max_seq> <timeout_s> : wait until the
# consumer ledger's max delivered seq reaches target (producer's last seq), so
# the measurement window is COMPLETE before teardown (no tail in flight).
wait_quiescent() {
  local ledger="$1" target="$2" timeout="${3:-120}" deadline cur
  deadline=$(( $(date +%s) + timeout ))
  while [[ $(date +%s) -lt $deadline ]]; do
    cur="$(grep -oE '"seq":[0-9]+' "$ledger" 2>/dev/null | grep -oE '[0-9]+' | sort -n | tail -1)"
    [[ -n "$cur" && "$cur" -ge "$target" ]] && { log "wait_quiescent: consumer caught up to seq $cur (>= $target)"; return 0; }
    sleep 3
  done
  warn "wait_quiescent: consumer max seq '${cur:-none}' did not reach $target in ${timeout}s"; return 1
}

# final_reconcile [topic] : authoritative loss check from CLUSTER TRUTH (what is
# durable on the clusters), not from in-process ledgers. Prints per-client gaps;
# 0 gaps = no loss. This is the number a scenario should trust for loss.
final_reconcile() {
  local topic="${1:-dr-test}"
  log "=== final reconcile (cluster truth) ==="
  echo "  PRIMARY:";   bash "$SCRIPT_DIR/topic-truth.sh" primary   "$topic" 8 2>/dev/null | grep '^TRUTH' | sed 's/^/    /'
  echo "  SECONDARY:"; bash "$SCRIPT_DIR/topic-truth.sh" secondary "$topic" 8 2>/dev/null | grep '^TRUTH' | sed 's/^/    /'
}
