#!/usr/bin/env bash
# setup-cross-region-peering.sh
#
# Connects the two BYOVPC customer VPCs with a CROSS-REGION AWS VPC peering
# connection (a validated alternative to
# PrivateLink for cross-region Shadowing).
#
# Why this works for BYOVPC (despite Redpanda docs saying peering is "same
# region only"): that limit is about Redpanda's MANAGED peering (your VPC <->
# the Redpanda-OWNED network VPC). In BYOVPC the brokers run in the CUSTOMER's
# own VPCs, so this is customer-managed AWS inter-region peering, which AWS
# supports. The broker NLB/SG accepts the peer CIDR, and the seed FQDN resolves
# cross-region to the broker private IPs via the cluster's PUBLIC zone (seed is
# an alias to the internal NLB ELB DNS, which resolves to private IPs AWS-wide).
# No PrivateLink, no Route53 association needed.
#
# Idempotent: reuses an existing peering tagged cloud-shadow-dr-xregion.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"
need aws; need jq

PVPC="$(tf_output "$TF_PRIMARY_DIR" vpc_id)"
SVPC="$(tf_output "$TF_SECONDARY_DIR" vpc_id)"
PCIDR="$(tf_output "$TF_PRIMARY_DIR" vpc_cidr)"
SCIDR="$(tf_output "$TF_SECONDARY_DIR" vpc_cidr)"
[[ -n "$PVPC" && -n "$SVPC" ]] || die "vpc ids empty (terraform applied?)"
STATE_FILE="$PROJECT_DIR/.xregion-peering-id"

# Reuse an existing active/pending peering if present.
PCX="$(aws ec2 describe-vpc-peering-connections --region "$PRIMARY_REGION" \
  --filters "Name=tag:Name,Values=cloud-shadow-dr-xregion" \
            "Name=status-code,Values=active,pending-acceptance,provisioning" \
  --query 'VpcPeeringConnections[0].VpcPeeringConnectionId' --output text 2>/dev/null)"

if [[ "$PCX" == "None" || -z "$PCX" ]]; then
  log "creating cross-region VPC peering ($PRIMARY_REGION $PVPC -> $SECONDARY_REGION $SVPC)"
  PCX="$(aws ec2 create-vpc-peering-connection --region "$PRIMARY_REGION" \
    --vpc-id "$PVPC" --peer-vpc-id "$SVPC" --peer-region "$SECONDARY_REGION" \
    --tag-specifications 'ResourceType=vpc-peering-connection,Tags=[{Key=Name,Value=cloud-shadow-dr-xregion}]' \
    --query 'VpcPeeringConnection.VpcPeeringConnectionId' --output text)"
  sleep 8
  log "accepting peering $PCX in $SECONDARY_REGION"
  aws ec2 accept-vpc-peering-connection --region "$SECONDARY_REGION" \
    --vpc-peering-connection-id "$PCX" --query 'VpcPeeringConnection.Status.Code' --output text
  sleep 8
else
  log "reusing existing peering $PCX"
fi
echo "$PCX" > "$STATE_FILE"

log "adding routes: primary RTs -> $SCIDR"
for rt in $(aws ec2 describe-route-tables --region "$PRIMARY_REGION" \
    --filters "Name=vpc-id,Values=$PVPC" --query 'RouteTables[].RouteTableId' --output text); do
  aws ec2 create-route --region "$PRIMARY_REGION" --route-table-id "$rt" \
    --destination-cidr-block "$SCIDR" --vpc-peering-connection-id "$PCX" \
    --query 'Return' --output text 2>&1 | tail -1 || true
done
log "adding routes: secondary RTs -> $PCIDR"
for rt in $(aws ec2 describe-route-tables --region "$SECONDARY_REGION" \
    --filters "Name=vpc-id,Values=$SVPC" --query 'RouteTables[].RouteTableId' --output text); do
  aws ec2 create-route --region "$SECONDARY_REGION" --route-table-id "$rt" \
    --destination-cidr-block "$PCIDR" --vpc-peering-connection-id "$PCX" \
    --query 'Return' --output text 2>&1 | tail -1 || true
done

state="$(aws ec2 describe-vpc-peering-connections --region "$PRIMARY_REGION" \
  --vpc-peering-connection-ids "$PCX" --query 'VpcPeeringConnections[0].Status.Code' --output text)"
log "cross-region peering $PCX status=$state (id saved to $STATE_FILE)"
log "the shadow link + cross-region clients now reach the peer cluster's seed:9092 over peering."
