#!/usr/bin/env bash
# unfence.sh <primary|shadow>
#
# Removes the fence rules added by fence.sh for the given target, on EVERY NACL
# fence.sh touched (the NLB-front-end fence spans TWO NACLs: the broker subnet
# and the EKS subnets), using the per-NACL rule numbers recorded in
# .fence-state.json, then clears that target's entry. Idempotent: deletes are
# best-effort (a missing rule is fine), so re-running is safe.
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

REGION="$(echo "$entry" | jq -r '.region')"
# fence.sh records egress:false for the NLB-front-end (ingress) allowlist fence;
# older client-EKS fences added egress rules. Default to egress for back-compat.
EGRESS="$(echo "$entry" | jq -r 'if has("egress") then .egress else true end')"
DIRFLAG="--egress"; [[ "$EGRESS" == "false" ]] && DIRFLAG="--ingress"

# Normalize to a list of {nacl, rule_nums[]}:
#   - current schema: .nacls = [ {nacl, rule_nums}, ... ]   (TWO NACLs)
#   - legacy schema:  .nacl + .rule_nums                    (ONE NACL)
if [[ -n "$(echo "$entry" | jq -c '.nacls // empty')" ]]; then
  NACLS_JSON="$(echo "$entry" | jq -c '.nacls')"
else
  NACLS_JSON="$(echo "$entry" | jq -c '[{nacl:.nacl, rule_nums:.rule_nums}]')"
fi

n_nacls="$(echo "$NACLS_JSON" | jq 'length')"
log "unfence target=$TARGET region=$REGION nacls=$n_nacls (${DIRFLAG#--})"

for i in $(seq 0 $((n_nacls - 1))); do
  nacl="$(echo "$NACLS_JSON" | jq -r ".[$i].nacl")"
  readarray -t RULE_NUMS < <(echo "$NACLS_JSON" | jq -r ".[$i].rule_nums[]")
  [[ -n "$nacl" && "$nacl" != "null" ]] || continue
  log "  nacl=$nacl rules=${RULE_NUMS[*]:-}"
  for rn in "${RULE_NUMS[@]}"; do
    aws ec2 delete-network-acl-entry --region "$REGION" \
      --network-acl-id "$nacl" --rule-number "$rn" "$DIRFLAG" 2>&1 | tail -1 || true
  done
done

tmp=$(mktemp)
jq --arg t "$TARGET" 'del(.[$t])' "$STATE_FILE" > "$tmp" && mv "$tmp" "$STATE_FILE"
log "UNFENCED target=$TARGET"
