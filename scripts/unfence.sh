#!/usr/bin/env bash
# unfence.sh <primary|shadow>
#
# Removes the deny rules added by fence.sh for the given target, using the
# rule numbers recorded in .fence-state.json, and clears that target's entry.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need aws; need jq

TARGET="${1:-}"
[[ "$TARGET" == "primary" || "$TARGET" == "shadow" ]] || \
  die "usage: unfence.sh <primary|shadow>"

STATE_FILE="$PROJECT_DIR/.fence-state.json"
[[ -f "$STATE_FILE" ]] || { warn "no $STATE_FILE; nothing to unfence"; exit 0; }

entry="$(jq -c --arg t "$TARGET" '.[$t] // empty' "$STATE_FILE")"
[[ -n "$entry" ]] || { warn "no fence state for target=$TARGET; nothing to do"; exit 0; }

NACL_ID="$(echo "$entry" | jq -r '.nacl')"
REGION="$(echo "$entry" | jq -r '.region')"
readarray -t RULE_NUMS < <(echo "$entry" | jq -r '.rule_nums[]')

log "unfence target=$TARGET nacl=$NACL_ID rules=${RULE_NUMS[*]}"
for rn in "${RULE_NUMS[@]}"; do
  aws ec2 delete-network-acl-entry --region "$REGION" \
    --network-acl-id "$NACL_ID" --rule-number "$rn" --egress 2>&1 | tail -1 || true
done

tmp=$(mktemp)
jq --arg t "$TARGET" 'del(.[$t])' "$STATE_FILE" > "$tmp" && mv "$tmp" "$STATE_FILE"
log "UNFENCED target=$TARGET"
