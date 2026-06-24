#!/usr/bin/env bash
# gather-fence-inputs.sh --vpc <vpc-id> --region <region> \
#                        [--peer-vpc <vpc-id> --peer-region <region>] \
#                        [--cluster-id <id>] [--peer-subnet-tag Key=Value]
#
# Standalone discovery helper for the DR network fence (runbook Step 1 / Appendix A).
# (The fence is an L3/L4 NACL deny on the Kafka listener ports -- it blocks BOTH
# produce and consume on the fenced cluster; a produce-only block would need the
# broker-side write-admission fence, which is not yet GA.)
# AWS CLI + jq ONLY -- no terraform, no harness state, no Redpanda Cloud API. Run
# it with credentials for the account that owns the BYOVPC; it prints every value
# needed to author the fence, plus the exact NACL rule set and aws commands. It
# makes NO changes (identify-only).
#
# VERIFIED 2026-06-24 (live BYOVPC): the fence must be applied at the cluster's
# KAFKA NLB FRONT END -- on the NACLs of EVERY subnet the Kafka NLB has interfaces
# in (this spans the BROKER subnets AND the EKS subnets), on the Kafka LISTENER
# ports (the bootstrap port 9092 plus the per-broker/seed listeners, discovered
# below). Do NOT fence the broker subnets on the Kafka NodePorts: the per-broker
# Kafka NLB target groups use preserve_client_ip=false, so the NLB rewrites
# (SNATs) the client's source IP to its own VPC-internal address before the
# packet reaches the broker -- the broker-subnet NACL then sees only a VPC-internal
# source (which must stay allowed) and lets the client through. At the NLB ingress
# the real client IP is still visible, so the NACL there blocks it. Proven by
# producing from an external client through both placements: broker-subnet fence
# let the write through; NLB-front-end fence blocked it while the drain survived.
#
# The fence on each NLB subnet's NACL: ALLOW the BYOVPC CIDR (cluster + NLB health
# + inter-broker) and the peer cluster's broker subnet CIDRs (shadow-link drain)
# on the Kafka listener ports; DENY 0.0.0.0/0 on those ports (the fence); keep the
# steady-state allow-all as the last rule (agent ephemeral return + admin/proxy).
set -euo pipefail
log() { printf '\033[1;34m[gather-fence-inputs]\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m[gather-fence-inputs ERROR]\033[0m %s\n' "$*" >&2; exit 1; }
need() { command -v "$1" >/dev/null 2>&1 || die "required tool '$1' not found"; }
need aws; need jq

VPC=""; REGION=""; PEER_VPC=""; PEER_REGION=""; CLUSTER_ID=""; PEER_TAG="redpanda.subnet.private=1"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --vpc) VPC="$2"; shift 2 ;;
    --region) REGION="$2"; shift 2 ;;
    --peer-vpc) PEER_VPC="$2"; shift 2 ;;
    --peer-region) PEER_REGION="$2"; shift 2 ;;
    --cluster-id) CLUSTER_ID="$2"; shift 2 ;;
    --peer-subnet-tag) PEER_TAG="$2"; shift 2 ;;
    *) die "unknown arg: $1 (see header for usage)" ;;
  esac
done
[[ -n "$VPC" && -n "$REGION" ]] || \
  die "usage: gather-fence-inputs.sh --vpc <id> --region <region> [--peer-vpc <id> --peer-region <region>] [--cluster-id <id>] [--peer-subnet-tag Key=Value]"
CID6="${CLUSTER_ID:0:6}"

# The cluster's KAFKA NLB ARNs (network LBs in the VPC whose name contains
# 'redpanda'; if --cluster-id is given, also require the id prefix in the name,
# which disambiguates when the VPC holds more than one cluster's NLBs).
kafka_nlb_arns() {
  aws elbv2 describe-load-balancers --region "$REGION" --output json 2>/dev/null \
    | jq -r --arg vpc "$VPC" --arg cid "$CID6" '.LoadBalancers[]
        | select(.VpcId==$vpc and .Type=="network")
        | select(.LoadBalancerName | test("redpanda"))
        | select($cid=="" or (.LoadBalancerName | contains($cid)))
        | .LoadBalancerArn'
}
# Subnets a set of LB ARNs have interfaces in.
nlb_subnets() { local arn; for arn in "$@"; do
    aws elbv2 describe-load-balancers --region "$REGION" --load-balancer-arns "$arn" --output json 2>/dev/null \
      | jq -r '.LoadBalancers[].AvailabilityZones[].SubnetId'; done | sort -u; }
# Kafka client LISTENER ports for a set of LB ARNs: listeners whose target group
# name contains '-kf-' (the per-broker/seed Kafka listeners) plus any listener on
# 9092 (the bootstrap/seed Kafka port).
kafka_listener_ports() {
  local arn tgmap
  tgmap="$(aws elbv2 describe-target-groups --region "$REGION" --output json 2>/dev/null \
    | jq -c '[.TargetGroups[] | {arn:.TargetGroupArn, name:.TargetGroupName}]')"
  for arn in "$@"; do
    aws elbv2 describe-listeners --region "$REGION" --load-balancer-arn "$arn" --output json 2>/dev/null \
      | jq -r --argjson tg "$tgmap" '.Listeners[]
          | . as $l | ($tg[] | select(.arn==$l.DefaultActions[0].TargetGroupArn) | .name) as $n
          | select(($n|test("-kf-")) or ($l.Port==9092)) | $l.Port'
  done | sort -un
}
# subnet -> its NACL id
subnet_nacl() { aws ec2 describe-network-acls --region "$REGION" \
  --filters "Name=association.subnet-id,Values=$1" --query 'NetworkAcls[0].NetworkAclId' --output text 2>/dev/null; }
# Collapse a sorted-unique int list (stdin) to "from to" ranges (stdout, one per line).
collapse_ranges() { awk 'NR==1{f=$1;p=$1;next} {if($1==p+1){p=$1}else{print f,p;f=$1;p=$1}} END{if(NR)print f,p}'; }

VPC_CIDR="$(aws ec2 describe-vpcs --region "$REGION" --vpc-ids "$VPC" --query 'Vpcs[0].CidrBlock' --output text 2>/dev/null)"
readarray -t NLBS < <(kafka_nlb_arns)
[[ "${#NLBS[@]}" -ge 1 ]] || die "no Kafka NLB found in $VPC (name contains 'redpanda'${CLUSTER_ID:+ + '$CID6'}). Pass --cluster-id, or check the VPC/region."
readarray -t NLB_SUBNETS < <(nlb_subnets "${NLBS[@]}")
readarray -t KPORTS < <(kafka_listener_ports "${NLBS[@]}")
[[ "${#KPORTS[@]}" -ge 1 ]] || die "no Kafka listener ports discovered on the NLB(s)"
readarray -t PORT_RANGES < <(printf '%s\n' "${KPORTS[@]}" | collapse_ranges)

echo "=== TARGET (the cluster to fence): vpc=$VPC region=$REGION ==="
echo "  BYOVPC CIDR:            $VPC_CIDR"
echo "  Kafka NLB(s):"
printf '    %s\n' "${NLBS[@]}"
echo "  Kafka LISTENER ports (DISCOVERED -- the fence ports): $(printf '%s ' "${KPORTS[@]}")"
echo "  NLB subnets + their NACLs (fence ALL of these -- broker AND EKS subnets):"
declare -a NACLS=()
for s in "${NLB_SUBNETS[@]}"; do
  cidr="$(aws ec2 describe-subnets --region "$REGION" --subnet-ids "$s" --query 'Subnets[0].CidrBlock' --output text 2>/dev/null)"
  nacl="$(subnet_nacl "$s")"
  echo "    subnet $s  $cidr  -> NACL $nacl"
  NACLS+=("$nacl")
done
readarray -t NACLS < <(printf '%s\n' "${NACLS[@]}" | sort -u)
echo "  -> distinct NACLs to fence: $(printf '%s ' "${NACLS[@]}")"

PEER_CIDRS=()
if [[ -n "$PEER_VPC" && -n "$PEER_REGION" ]]; then
  PTK="${PEER_TAG%%=*}"; PTV="${PEER_TAG#*=}"
  readarray -t PEER_CIDRS < <(aws ec2 describe-subnets --region "$PEER_REGION" \
    --filters "Name=vpc-id,Values=$PEER_VPC" "Name=tag:${PTK},Values=${PTV}" \
    --query 'Subnets[].CidrBlock' --output text 2>/dev/null | tr '\t' '\n' | sed '/^$/d')
  echo "=== PEER (allowed through the fence): vpc=$PEER_VPC region=$PEER_REGION ==="
  if [[ "${#PEER_CIDRS[@]}" -ge 1 ]]; then echo "  peer broker subnet CIDRs: ${PEER_CIDRS[*]}"
  else echo "  (no peer broker subnets matched tag $PEER_TAG -- pass --peer-subnet-tag or supply the peer broker CIDRs by hand)"; fi
fi

echo
echo "=== FENCE RULE SET -- apply to EACH NACL above (ingress; NACLs match low->high) ==="
echo "  rule 10        ALLOW  <Kafka listener ports>  from ${VPC_CIDR}    # BYOVPC: cluster + NLB health + inter-broker"
echo "  rule 20+       ALLOW  <Kafka listener ports>  from each PEER broker CIDR    # shadow-link drain"
echo "  rule 80+       DENY   <Kafka listener ports>  from 0.0.0.0/0    # THE FENCE (all external client VPCs)"
echo "  rule 100       ALLOW  all (steady-state)      from 0.0.0.0/0    # KEEP (agent ephemeral return + admin/proxy)"
echo "  Kafka listener port ranges: $(for r in "${PORT_RANGES[@]}"; do set -- $r; [[ $1 == $2 ]] && printf '%s ' "$1" || printf '%s-%s ' "$1" "$2"; done)"

echo
echo "=== aws CLI to apply (review first; identify-only here, NOT executed) ==="
for nacl in "${NACLS[@]}"; do
  echo "# ---- NACL $nacl ----"
  rn=10
  for r in "${PORT_RANGES[@]}"; do set -- $r
    echo "aws ec2 create-network-acl-entry --region $REGION --network-acl-id $nacl --rule-number $rn --protocol 6 --port-range From=$1,To=$2 --cidr-block $VPC_CIDR --rule-action allow --ingress"; rn=$((rn+1)); done
  rn=20
  for c in "${PEER_CIDRS[@]:-}"; do [[ -z "$c" ]] && continue
    for r in "${PORT_RANGES[@]}"; do set -- $r
      echo "aws ec2 create-network-acl-entry --region $REGION --network-acl-id $nacl --rule-number $rn --protocol 6 --port-range From=$1,To=$2 --cidr-block $c --rule-action allow --ingress"; rn=$((rn+1)); done; done
  rn=80
  for r in "${PORT_RANGES[@]}"; do set -- $r
    echo "aws ec2 create-network-acl-entry --region $REGION --network-acl-id $nacl --rule-number $rn --protocol 6 --port-range From=$1,To=$2 --cidr-block 0.0.0.0/0 --rule-action deny --ingress"; rn=$((rn+1)); done
done
echo "# Keep rule 100 (steady-state allow-all). To UNFENCE: delete the rule-numbers added above (10.., 20.., 80..) on each NACL; keep 100."
echo "# NOTE: do NOT fence the broker subnets on the Kafka NodePorts -- it does not block clients (NLB SNATs the source IP). Fence at the NLB front end (above)."
