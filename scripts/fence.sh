#!/usr/bin/env bash
# fence.sh <primary|shadow> [--mode controlled|outage|partial-seed] [--dry-run]
#
# DR NETWORK FENCE -- applied at the cluster's KAFKA NLB FRONT END. An L3/L4 NACL
# deny on the Kafka listener ports, so it blocks BOTH produce and consume on the
# fenced cluster (a produce-only block needs the broker-side write-admission
# fence, which is not yet GA).
#
# Flips the TARGET (to-be-demoted) cluster from its steady-state allow-all to a
# failover allowlist on the NACLs of EVERY subnet the cluster's Kafka NLB has
# interfaces in. On this BYOVPC that is exactly TWO subnets/NACLs: the broker
# subnet (broker_nacl_id) AND the EKS subnets (eks_nacl_id) -- the Kafka NLB has
# ENIs in both. Both NACLs are CUSTOMER-OWNED VPC resources that Redpanda Cloud
# does NOT reconcile (confirmed in cloudv2: no aws_network_acl resource, no
# NACL-mutating IAM, no reconcile loop -- only security groups are
# Redpanda-managed), so the customer applies them in the BYOVPC and they are not
# reverted.
#
# WHY THE NLB FRONT END, AND NOT THE BROKER SUBNETS ON THE KAFKA NodePorts
# (VERIFIED 2026-06-24, live BYOVPC):
#   The per-broker Kafka NLB target groups use preserve_client_ip=false, so the
#   NLB rewrites (SNATs) the client's source IP to its own VPC-internal address
#   before the packet reaches the broker. A NACL on the BROKER subnet then sees
#   only a VPC-internal source -- which MUST stay allowed for the cluster to
#   work -- so it lets the client through. The disproven NodePort-deny placement
#   gave a FALSE GREEN for this reason. At the NLB ingress the real client IP is
#   still visible, so a deny there actually drops the external client. Proven by
#   producing from an external client through both placements: the broker-subnet
#   NodePort fence let the write through; the NLB-front-end fence blocked it
#   (produce timed out) while the shadow-link drain kept replicating.
#
# THE PORTS ARE THE KAFKA LISTENER PORTS, DISCOVERED FROM THE NLB (not the K8s
# NodePort range, and NOT hardcoded). We find the cluster's Kafka NLB by name
# ('redpanda' + the byoc_cluster_id prefix) and read its listeners: every
# listener whose target group name contains '-kf-' (the per-broker/seed Kafka
# data listeners) plus the bootstrap listener on 9092. These are cluster-
# assigned and differ per cluster (e.g. 9092, 30292, 32192-32194 on the test
# cluster), so we discover them every run. This mirrors gather-fence-inputs.sh.
#
# The allowlist is added as ingress rules BELOW the steady-state allow-all
# (rule 100) on EACH NACL, so the allows are evaluated before the deny (NACLs
# match in ascending rule-number order). On each NACL, on the discovered Kafka
# listener ports (contiguous ports collapsed into ranges to stay under the
# 20-rule/NACL limit):
#   rule 10..    ALLOW  the TARGET VPC CIDR
#                  -> NLB health checks + inter-broker + cluster plumbing reach
#                     the listeners from inside the VPC.
#   rule 20..    ALLOW  each cross-region PEER broker subnet CIDR
#                  -> the shadow link replicates over the Kafka API; this keeps
#                     the final drain alive through the fence.
#   rule 80..    DENY   0.0.0.0/0
#                  -> drops every EXTERNAL client produce/fetch on the Kafka
#                     listener ports. THIS is the fence.
#   rule 100     KEEP   the pre-existing steady-state allow-all (all/0.0.0.0/0)
#                  -> agent ephemeral return + admin/proxy on all other ports.
#
# Why a NACL (not a security group): NACLs are stateless, so a deny drops
# in-flight client connections (block + drop). AWS SGs are stateful + allow-only
# and are Redpanda-managed/Terraform-reconciled (would be reverted).
#
#   target  primary -> fence the PRIMARY cluster   (peer = secondary)
#           shadow  -> fence the SECONDARY cluster (peer = primary)
#   mode    controlled (default) / outage -> full fence (the allowlist above,
#                           covering EVERY discovered Kafka listener port).
#           partial-seed -> DELIBERATELY INCOMPLETE: fences ONLY port 9092 (the
#                           bootstrap/seed listener), leaving the per-broker
#                           Kafka listener ports OPEN. A client that already
#                           cached per-broker metadata never re-bootstraps, so
#                           it stays pinned to the open per-broker listeners and
#                           keeps writing. This is the S3 lesson at the NLB front
#                           end: the fence must cover EVERY Kafka listener port,
#                           not just the seed -- denying 9092 alone is a false
#                           fence.
#
# State is recorded in .fence-state.json (per target: every NACL fenced + the
# rule numbers added on each, egress:false) so unfence.sh /
# reset-to-steady-state.sh remove exactly what was added on BOTH NACLs.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need aws; need jq

TARGET="${1:-}"; shift || true
MODE="controlled"
DRY_RUN=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) die "unknown arg: $1" ;;
  esac
done
case "$TARGET" in
  primary) ROLE=primary;   PEER_ROLE=secondary ;;
  shadow)  ROLE=secondary; PEER_ROLE=primary ;;
  *) die "usage: fence.sh <primary|shadow> [--mode controlled|outage|partial-seed] [--dry-run]" ;;
esac
[[ "$MODE" == "controlled" || "$MODE" == "outage" || "$MODE" == "partial-seed" ]] \
  || die "mode must be controlled|outage|partial-seed"

STATE_FILE="$PROJECT_DIR/.fence-state.json"

# Guard against double-fencing (deterministic rule numbers would collide).
if [[ -f "$STATE_FILE" ]] && [[ -n "$(jq -c --arg t "$TARGET" '.[$t] // empty' "$STATE_FILE")" ]]; then
  die "target=$TARGET is already fenced (see $STATE_FILE); run unfence.sh $TARGET first"
fi

MY_TF="$(tf_dir_for_role "$ROLE")"
MY_REGION="$(region_for_role "$ROLE")"
PEER_TF="$(tf_dir_for_role "$PEER_ROLE")"
PEER_REGION="$(region_for_role "$PEER_ROLE")"

# The TWO NACLs to fence: the Kafka NLB has ENIs in the broker subnet AND the
# EKS subnets, so both NACLs sit at the NLB front end (verified: the NLB's
# subnets are exactly the broker subnet + the EKS subnets). Fence BOTH.
BROKER_NACL="$(tf_output "$MY_TF" broker_nacl_id)"
[[ -n "$BROKER_NACL" ]] || die "broker_nacl_id output empty for role=$ROLE -- apply the terraform NACL change first (terraform/modules/customer_eks)"
EKS_NACL="$(tf_output "$MY_TF" eks_nacl_id)"
[[ -n "$EKS_NACL" ]] || die "eks_nacl_id output empty for role=$ROLE -- apply the terraform NACL change first (terraform/modules/customer_eks)"
# Distinct NACLs (defensive: if the broker + EKS subnets happen to share a NACL,
# fence it once).
readarray -t NACLS < <(printf '%s\n%s\n' "$BROKER_NACL" "$EKS_NACL" | sort -u)

VPC_CIDR="$(tf_output "$MY_TF" vpc_cidr)"
[[ -n "$VPC_CIDR" ]] || die "vpc_cidr output empty for role=$ROLE"

CLUSTER_ID="$(tf_output "$MY_TF" byoc_cluster_id)"
[[ -n "$CLUSTER_ID" ]] || die "byoc_cluster_id output empty for role=$ROLE"
CID6="${CLUSTER_ID:0:6}"

# Collapse a sorted-unique int list (stdin) to "from to" ranges (stdout, one per
# line). Reused from gather-fence-inputs.sh to keep the rule count under the
# 20-rule/NACL limit.
collapse_ranges() { awk 'NR==1{f=$1;p=$1;next} {if($1==p+1){p=$1}else{print f,p;f=$1;p=$1}} END{if(NR)print f,p}'; }

# Discover the cluster's Kafka NLB ARN(s): network LBs whose name contains
# 'redpanda' plus the cluster-id prefix (disambiguates when the VPC holds more
# than one cluster's NLBs). Mirrors gather-fence-inputs.sh.
readarray -t NLB_ARNS < <(aws elbv2 describe-load-balancers --region "$MY_REGION" --output json 2>/dev/null \
  | jq -r --arg cid "$CID6" '.LoadBalancers[]
      | select(.Type=="network")
      | select(.LoadBalancerName | test("redpanda"))
      | select(.LoadBalancerName | contains($cid))
      | .LoadBalancerArn')
[[ "${#NLB_ARNS[@]}" -ge 1 ]] || die "no Kafka NLB found for role=$ROLE (network LB name contains 'redpanda' + '$CID6') in $MY_REGION"

# Discover the Kafka LISTENER ports on those NLB(s): listeners whose target
# group name contains '-kf-' (the per-broker/seed Kafka data listeners) plus any
# listener on 9092 (the bootstrap/seed Kafka port). Cluster-assigned, so we read
# them every run rather than hardcode 30092-30094. Mirrors gather-fence-inputs.sh.
TGMAP="$(aws elbv2 describe-target-groups --region "$MY_REGION" --output json 2>/dev/null \
  | jq -c '[.TargetGroups[] | {arn:.TargetGroupArn, name:.TargetGroupName}]')"
readarray -t KPORTS < <(
  for arn in "${NLB_ARNS[@]}"; do
    aws elbv2 describe-listeners --region "$MY_REGION" --load-balancer-arn "$arn" --output json 2>/dev/null \
      | jq -r --argjson tg "$TGMAP" '.Listeners[]
          | . as $l | ($tg[] | select(.arn==$l.DefaultActions[0].TargetGroupArn) | .name) as $n
          | select(($n|test("-kf-")) or ($l.Port==9092)) | $l.Port'
  done | sort -un
)
[[ "${#KPORTS[@]}" -ge 1 ]] || die "no Kafka listener ports discovered on the NLB(s) for role=$ROLE"

# --mode partial-seed fences ONLY the bootstrap/seed listener (9092). This is
# deliberately incomplete (S3): the per-broker listeners stay open so a client
# with cached metadata keeps writing.
if [[ "$MODE" == "partial-seed" ]]; then
  FENCE_PORTS=(9092)
  printf '%s\n' "${KPORTS[@]}" | grep -qx 9092 \
    || die "partial-seed needs the bootstrap listener 9092 on the NLB, but it was not discovered (got: ${KPORTS[*]})"
else
  FENCE_PORTS=("${KPORTS[@]}")
fi
readarray -t PORT_RANGES < <(printf '%s\n' "${FENCE_PORTS[@]}" | collapse_ranges)

# Resolve the cross-region PEER broker subnet CIDRs (the one external source we
# keep open so the shadow link can finish draining).
readarray -t PEER_SUBNETS < <(tf_output_json "$PEER_TF" byoc_broker_subnet_ids | jq -r '.[]')
[[ "${#PEER_SUBNETS[@]}" -ge 1 ]] || die "no byoc_broker_subnet_ids for peer role=$PEER_ROLE"
readarray -t PEER_CIDRS < <(aws ec2 describe-subnets --region "$PEER_REGION" \
  --subnet-ids "${PEER_SUBNETS[@]}" --query 'Subnets[].CidrBlock' --output text | tr '\t' '\n')
[[ "${#PEER_CIDRS[@]}" -ge 1 ]] || die "could not resolve peer broker CIDRs (role=$PEER_ROLE)"

fmt_ranges() { for r in "${PORT_RANGES[@]}"; do set -- $r; [[ "$1" == "$2" ]] && printf '%s ' "$1" || printf '%s-%s ' "$1" "$2"; done; }

log "fence target=$TARGET (role=$ROLE) mode=$MODE"
log "  Kafka NLB(s):       ${NLB_ARNS[*]}"
log "  NLB-front-end NACLs: ${NACLS[*]} (region=$MY_REGION)  [broker=$BROKER_NACL eks=$EKS_NACL]"
log "  Kafka listener ports (fenced): $(fmt_ranges)"
log "  allow VPC:          $VPC_CIDR"
log "  allow peer:         ${PEER_CIDRS[*]}"

# --dry-run: resolve + print the inputs and the rules we WOULD apply, then stop.
# Mirrors the discovery a BYOVPC customer does by hand (gather-fence-inputs.sh).
if [[ "$DRY_RUN" == "1" ]]; then
  {
    echo "[fence.sh DRY RUN] target=$TARGET mode=$MODE region=$MY_REGION"
    echo "  Kafka listener ports (fenced): $(fmt_ranges)"
    for nacl in "${NACLS[@]}"; do
      echo "  ---- NACL $nacl (would apply, ingress) ----"
      echo "    rule 10.. ALLOW Kafka listener ports from VPC CIDR $VPC_CIDR"
      echo "    rule 20.. ALLOW Kafka listener ports from peer CIDRs ${PEER_CIDRS[*]}"
      echo "    rule 80.. DENY  Kafka listener ports from 0.0.0.0/0   <- the fence"
      echo "    rule 100  KEEP  steady-state allow-all (untouched)"
    done
    echo "  no changes made."
  } >&2
  exit 0
fi

# Apply the allowlist on EACH NACL; record per-NACL rule numbers so unfence
# removes exactly what was added on each.
NACL_ENTRIES="[]"
for nacl in "${NACLS[@]}"; do
  RULE_NUMS=()

  # rules 10..: ALLOW the Kafka listener ports from our own VPC (NLB health +
  # inter-broker + cluster plumbing).
  rn=10
  for r in "${PORT_RANGES[@]}"; do set -- $r
    aws ec2 create-network-acl-entry --region "$MY_REGION" \
      --network-acl-id "$nacl" --rule-number "$rn" --protocol 6 \
      --port-range "From=$1,To=$2" --cidr-block "$VPC_CIDR" \
      --rule-action allow --ingress >/dev/null
    RULE_NUMS+=("$rn"); rn=$((rn + 1))
  done

  # rules 20..: ALLOW the Kafka listener ports from each peer broker CIDR
  # (keeps the shadow-link drain alive).
  rn=20
  for cidr in "${PEER_CIDRS[@]}"; do
    for r in "${PORT_RANGES[@]}"; do set -- $r
      aws ec2 create-network-acl-entry --region "$MY_REGION" \
        --network-acl-id "$nacl" --rule-number "$rn" --protocol 6 \
        --port-range "From=$1,To=$2" --cidr-block "$cidr" \
        --rule-action allow --ingress >/dev/null
      RULE_NUMS+=("$rn"); rn=$((rn + 1))
    done
  done

  # rules 80..: DENY the Kafka listener ports from everyone else -- the fence.
  rn=80
  for r in "${PORT_RANGES[@]}"; do set -- $r
    aws ec2 create-network-acl-entry --region "$MY_REGION" \
      --network-acl-id "$nacl" --rule-number "$rn" --protocol 6 \
      --port-range "From=$1,To=$2" --cidr-block "0.0.0.0/0" \
      --rule-action deny --ingress >/dev/null
    RULE_NUMS+=("$rn"); rn=$((rn + 1))
  done

  log "  fenced NACL $nacl: rules ${RULE_NUMS[*]}"
  NACL_ENTRIES="$(jq -c --arg n "$nacl" \
    --argjson rules "$(printf '%s\n' "${RULE_NUMS[@]}" | jq -s .)" \
    '. + [{nacl:$n, rule_nums:$rules}]' <<<"$NACL_ENTRIES")"
done

# Record state. Per target: every NACL fenced + the rule numbers added on each,
# the fenced ports, mode, region, and egress:false (ingress rules). unfence.sh
# walks .nacls[] and removes exactly these.
[[ -f "$STATE_FILE" ]] || echo '{}' > "$STATE_FILE"
tmp=$(mktemp)
jq --arg t "$TARGET" --arg region "$MY_REGION" --arg mode "$MODE" \
   --argjson nacls "$NACL_ENTRIES" \
   --argjson ports "$(printf '%s\n' "${FENCE_PORTS[@]}" | jq -s .)" \
   --argjson cidrs "$(printf '%s\n' "${PEER_CIDRS[@]}" | jq -R . | jq -s .)" \
   --arg ts "$(date +%s)" \
   '.[$t] = {region:$region, mode:$mode, egress:false, nacls:$nacls,
             ports:$ports, peer_cidrs:$cidrs, ts:($ts|tonumber)}' \
   "$STATE_FILE" > "$tmp" && mv "$tmp" "$STATE_FILE"

log "FENCED target=$TARGET on ${#NACLS[@]} NACL(s) (state in $STATE_FILE)"
log "verify: a produce from a client network to $TARGET should now TIME OUT,"
log "        while the shadow link keeps draining. Use scripts/confirm-not-writable.sh $TARGET."
