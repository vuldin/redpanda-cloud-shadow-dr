#!/usr/bin/env bash
# capture-ledgers.sh <deploy> [<deploy> ...]
#
# Durably capture each client's stdout ledger to .ledgers/<deploy>.jsonl by
# streaming `kubectl logs -f` in the background. Run this BEFORE a failover so
# the whole window is preserved regardless of kubelet log rotation (the default
# ~10MB container-log cap otherwise rotates the boundary out before scoring).
#
# Stop captures with: scripts/capture-ledgers.sh --stop
# Then score from the file:  LEDGER_FILE=.ledgers/<deploy>.jsonl \
#                              scripts/score-failover.sh <deploy> <producer> 0 <fence_ts>
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need kubectl
KCTX_P="$(kctx_for_role primary)"
DIR="$PROJECT_DIR/.ledgers"; mkdir -p "$DIR"
PIDFILE="$DIR/.pids"

if [[ "${1:-}" == "--stop" ]]; then
  [[ -f "$PIDFILE" ]] && while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$PIDFILE"
  rm -f "$PIDFILE"
  log "stopped all ledger captures"
  exit 0
fi
[[ $# -ge 1 ]] || die "usage: capture-ledgers.sh <deploy> [<deploy> ...] | --stop"

: > "$PIDFILE"
for dep in "$@"; do
  out="$DIR/${dep}.jsonl"
  : > "$out"   # TRUNCATE: each capture is one run. Appending (>>) across runs
               # mixes ledgers -> false cross-run "duplicates" + bogus RTO.
  log "capturing $dep -> $out"
  # --since=1s avoids replaying the whole rotated history; we want from now on.
  ( kubectl --context "$KCTX_P" -n clients logs -f "deploy/$dep" --since=1s > "$out" 2>/dev/null ) &
  echo "$!" >> "$PIDFILE"
done
log "captures running (pids in $PIDFILE). Run the failover, then --stop and score."
