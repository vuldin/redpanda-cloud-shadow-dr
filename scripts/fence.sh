#!/usr/bin/env bash
# fence.sh <primary|shadow> [--mode controlled|outage]
#
# Customer-side network fence. Blocks AND drops client connections from the
# PRIMARY-region EKS (where the multi-bootstrap clients run) to a TARGET
# cluster's broker subnets, by adding deny rules to the customer-owned
# EKS-private NACL. NACLs are stateless, so a deny drops in-flight packets too
# (not just new connections) -- this is the "block + drop" the design requires.
#
# Scope (managed-env constraint): this touches ONLY customer-owned resources
# (the EKS NACL), never the Redpanda-managed broker SG. It fences the
# customer's OWN clients; it does NOT guarantee the old primary refuses writes
# from other clients (that needs a Redpanda Cloud broker-side write-admission fence, a capability not yet GA).
#
#   target  primary -> deny path to the PRIMARY cluster's brokers   (rules 70-72)
#           shadow  -> deny path to the SECONDARY cluster's brokers (rules 50-52)
#   mode    controlled -> ALL TCP to the broker CIDRs EXCEPT 443 (admin stays
#                          open). This covers the seed :9092 AND the advertised
#                          per-broker DATA listener :30092 -- blocking only
#                          9092-9094 left :30092 open and caused split-brain.
#           outage     -> ALL protocols (models "cluster genuinely gone")
#           partial-seed -> DELIBERATELY INCOMPLETE: blocks only the kafka seed
#                          ports 9092-9094 and leaves the per-broker DATA
#                          listener :30092 open. This is the buggy fence that
#                          caused the original split-brain; S3 uses it on purpose
#                          to measure client pinning (no failover) when the fence
#                          is incomplete / a path to the primary stays reachable.
#
# State is recorded in .fence-state.json so unfence.sh / reset-to-steady-state.sh
# know exactly what to remove.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need aws; need jq

TARGET="${1:-}"; shift || true
MODE="controlled"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    *) die "unknown arg: $1" ;;
  esac
done
case "$TARGET" in
  primary) ROLE=primary; BASE=70 ;;
  shadow)  ROLE=secondary; BASE=50 ;;
  *) die "usage: fence.sh <primary|shadow> [--mode controlled|outage|partial-seed]" ;;
esac
[[ "$MODE" == "controlled" || "$MODE" == "outage" || "$MODE" == "partial-seed" ]] \
  || die "mode must be controlled|outage|partial-seed"

STATE_FILE="$PROJECT_DIR/.fence-state.json"
KAFKA_PORT_LO="${KAFKA_PORT_LO:-9092}"
KAFKA_PORT_HI="${KAFKA_PORT_HI:-9094}"

# The NACL is the PRIMARY EKS NACL (clients run in the primary region).
NACL_ID="$(tf_output "$TF_PRIMARY_DIR" eks_nacl_id)"
[[ -n "$NACL_ID" ]] || die "primary eks_nacl_id empty (terraform applied?)"

# Target cluster's broker subnet CIDRs (resolved in the target's region).
TGT_REGION="$(region_for_role "$ROLE")"
TGT_TF="$(tf_dir_for_role "$ROLE")"
readarray -t SUBNETS < <(tf_output_json "$TGT_TF" byoc_broker_subnet_ids | jq -r '.[]')
[[ "${#SUBNETS[@]}" -ge 1 ]] || die "no byoc_broker_subnet_ids for role=$ROLE"
readarray -t CIDRS < <(aws ec2 describe-subnets --region "$TGT_REGION" \
  --subnet-ids "${SUBNETS[@]}" --query 'Subnets[].CidrBlock' --output text | tr '\t' '\n')
[[ "${#CIDRS[@]}" -ge 1 ]] || die "could not resolve broker CIDRs for role=$ROLE"

log "fence target=$TARGET (role=$ROLE) mode=$MODE"
log "  NACL (primary EKS): $NACL_ID"
log "  target broker CIDRs: ${CIDRS[*]}"

RULE_NUMS=()
i=0
for cidr in "${CIDRS[@]}"; do
  if [[ "$MODE" == "outage" ]]; then
    rn=$((BASE + i)); RULE_NUMS+=("$rn")
    aws ec2 create-network-acl-entry --region "$PRIMARY_REGION" \
      --network-acl-id "$NACL_ID" --rule-number "$rn" --protocol -1 \
      --cidr-block "$cidr" --rule-action deny --egress >/dev/null
  elif [[ "$MODE" == "partial-seed" ]]; then
    # DELIBERATELY INCOMPLETE: block only the seed ports 9092-9094, leaving the
    # advertised per-broker DATA listener :30092 reachable. A client with cached
    # broker metadata keeps writing over :30092 -> stays pinned to the primary.
    rn=$((BASE + i)); RULE_NUMS+=("$rn")
    aws ec2 create-network-acl-entry --region "$PRIMARY_REGION" \
      --network-acl-id "$NACL_ID" --rule-number "$rn" --protocol 6 \
      --port-range "From=${KAFKA_PORT_LO},To=${KAFKA_PORT_HI}" \
      --cidr-block "$cidr" --rule-action deny --egress >/dev/null
  else
    # controlled: deny ALL TCP to the broker CIDRs EXCEPT 443, via two ranges
    # (0-442, 444-65535). This blocks EVERY kafka data port -- the seed :9092
    # AND the advertised per-broker listener :30092 -- not just 9092-9094.
    rn_lo=$((BASE + 2 * i)); rn_hi=$((BASE + 2 * i + 1))
    RULE_NUMS+=("$rn_lo" "$rn_hi")
    aws ec2 create-network-acl-entry --region "$PRIMARY_REGION" \
      --network-acl-id "$NACL_ID" --rule-number "$rn_lo" --protocol 6 \
      --port-range "From=0,To=442" --cidr-block "$cidr" --rule-action deny --egress >/dev/null
    aws ec2 create-network-acl-entry --region "$PRIMARY_REGION" \
      --network-acl-id "$NACL_ID" --rule-number "$rn_hi" --protocol 6 \
      --port-range "From=444,To=65535" --cidr-block "$cidr" --rule-action deny --egress >/dev/null
  fi
  i=$((i + 1))
done

# Record state (merge into existing file).
[[ -f "$STATE_FILE" ]] || echo '{}' > "$STATE_FILE"
tmp=$(mktemp)
jq --arg t "$TARGET" --arg nacl "$NACL_ID" --arg region "$PRIMARY_REGION" \
   --arg mode "$MODE" --argjson rules "$(printf '%s\n' "${RULE_NUMS[@]}" | jq -s .)" \
   --argjson cidrs "$(printf '%s\n' "${CIDRS[@]}" | jq -R . | jq -s .)" \
   --arg ts "$(date +%s)" \
   '.[$t] = {nacl:$nacl, region:$region, mode:$mode, rule_nums:$rules, cidrs:$cidrs, ts:($ts|tonumber)}' \
   "$STATE_FILE" > "$tmp" && mv "$tmp" "$STATE_FILE"

log "FENCED target=$TARGET rules=${RULE_NUMS[*]} (state in $STATE_FILE)"
log "verify from a client pod: a TCP connect to the $TARGET seed should now fail."
