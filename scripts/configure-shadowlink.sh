#!/usr/bin/env bash
# configure-shadowlink.sh
#
# Creates a ShadowLink via the Redpanda Cloud CONTROL plane
# (https://api.redpanda.com/v1/shadow-links). Direction-generic: defaults to the
# FORWARD link (source = primary, shadow = secondary), but SOURCE_ROLE /
# DEST_ROLE / SHADOW_LINK_NAME can be overridden to build the REVERSE link used
# by failback (source = secondary, shadow = primary).
#
# Proxy-less version: the SL source brokers are the SOURCE
# cluster's REAL seed brokers. The shadow (DEST) cluster must
# be able to reach the source's brokers across regions (here: via VPC peering).
#
# IMPORTANT (learned the hard way): the DEST cluster must NOT already have a
# regular topic with the same name as a source topic you want shadowed -- a
# name collision makes Source Topic Sync skip it, so the link goes STATE_ACTIVE
# but shadows ZERO data. Ensure the DEST cluster is clean of those topics first
# (failback.sh deletes them before calling this).
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

need curl; need jq; need kubectl
require_env REDPANDA_CLIENT_ID REDPANDA_CLIENT_SECRET

SL_NAME="${SHADOW_LINK_NAME:-operational-to-dr}"
SOURCE_ROLE="${SOURCE_ROLE:-primary}"
DEST_ROLE="${DEST_ROLE:-secondary}"
[[ "$SOURCE_ROLE" != "$DEST_ROLE" ]] || die "SOURCE_ROLE and DEST_ROLE must differ"

KCTX_SRC="$(kctx_for_role "$SOURCE_ROLE")"
KCTX_DST="$(kctx_for_role "$DEST_ROLE")"
TF_SRC="$(tf_dir_for_role "$SOURCE_ROLE")"
TF_DST="$(tf_dir_for_role "$DEST_ROLE")"
log "creating ShadowLink '$SL_NAME': source=$SOURCE_ROLE shadow=$DEST_ROLE"

log "fetching workload SCRAM creds from $SOURCE_ROLE (source auth for the SL)"
SOURCE_USER="$(kubectl --context "$KCTX_SRC" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.username}' | base64 -d)"
SOURCE_PASS="$(kubectl --context "$KCTX_SRC" -n clients get secret byoc-workload-credentials -o jsonpath='{.data.password}' | base64 -d)"
[[ -n "$SOURCE_USER" && -n "$SOURCE_PASS" ]] || die "$SOURCE_ROLE workload creds empty"

SHADOW_CLUSTER_ID="$(tf_output "$TF_DST" byoc_cluster_id)"
[[ -n "$SHADOW_CLUSTER_ID" ]] || die "$DEST_ROLE byoc_cluster_id empty"

# Source brokers = the SOURCE cluster's seed FQDN on the normal kafka port
# (:9092). The shadow (DEST) cluster reaches it CROSS-REGION via VPC peering.
SOURCE_SEEDS_JSON="$(tf_output_json "$TF_SRC" byoc_seed_brokers)"
[[ "$(echo "$SOURCE_SEEDS_JSON" | jq 'length')" -ge 1 ]] || die "$SOURCE_ROLE byoc_seed_brokers empty"
log "SL source brokers ($SOURCE_ROLE, peering :9092): $(echo "$SOURCE_SEEDS_JSON" | jq -c .)"

# DEST (shadow) dataplane API, used to create the source-password secret.
DEST_API="$(tf_output "$TF_DST" byoc_dataplane_api_url)"
[[ -n "$DEST_API" ]] || die "$DEST_ROLE byoc_dataplane_api_url empty"

log "minting Cloud OAuth token"
TOKEN=$(curl -sS -X POST "https://auth.prd.cloud.redpanda.com/oauth/token" \
  -H "Content-Type: application/json" \
  --data "{\"client_id\":\"${REDPANDA_CLIENT_ID}\",\"client_secret\":\"${REDPANDA_CLIENT_SECRET}\",\"audience\":\"cloudv2-production.redpanda.cloud\",\"grant_type\":\"client_credentials\"}" \
  | jq -r .access_token)
[[ -n "$TOKEN" && "$TOKEN" != "null" ]] || die "could not mint OAuth token"

log "checking for existing ShadowLink named $SL_NAME"
EXISTING_ID=$(curl -sS -H "Authorization: Bearer $TOKEN" "https://api.redpanda.com/v1/shadow-links" \
  | jq -r ".shadow_links[]? | select(.name == \"$SL_NAME\") | .id" | head -1)
if [[ -n "$EXISTING_ID" ]]; then
  log "  found existing SL id=$EXISTING_ID; nothing to create"
  exit 0
fi

# The control plane requires the source password as a dataplane-secret
# reference. Create the secret on the DEST (shadow) cluster's dataplane API
# (private, so run the curl from an in-EKS pod in the DEST region).
SECRET_NAME="SL_SOURCE_PASSWORD"
SECRET_DATA_B64=$(printf %s "$SOURCE_PASS" | base64 -w0)
SECRET_BODY=$(jq -n --arg id "$SECRET_NAME" --arg data "$SECRET_DATA_B64" \
  '{ id: $id, scopes: ["SCOPE_REDPANDA_CLUSTER"], secret_data: $data }')

log "creating dataplane secret $SECRET_NAME on $DEST_ROLE BYOC (via in-EKS pod)"
kubectl --context "$KCTX_DST" -n clients run "sl-secret-$RANDOM" \
  --rm -i --restart=Never --image=curlimages/curl:8.10.1 --quiet \
  --command -- /bin/sh -c "
    code=\$(curl -sS -X POST -H 'Content-Type: application/json' \
      -H 'Authorization: Bearer $TOKEN' --data '$SECRET_BODY' \
      -o /tmp/r -w '%{http_code}' '${DEST_API}/v1/secrets')
    echo \"create: \$code\"; head -c 300 /tmp/r; echo
    if [ \"\$code\" -ge 400 ]; then
      curl -sS -X PUT -H 'Content-Type: application/json' \
        -H 'Authorization: Bearer $TOKEN' \
        --data '{\"scopes\":[\"SCOPE_REDPANDA_CLUSTER\"],\"secret_data\":\"$SECRET_DATA_B64\"}' \
        -w 'put: %{http_code}\\n' '${DEST_API}/v1/secrets/$SECRET_NAME'
    fi" 2>&1 | tail -8

log "building CreateShadowLink request (source = $SOURCE_ROLE real seeds)"
BODY=$(jq -n \
  --arg name "$SL_NAME" \
  --arg sid "$SHADOW_CLUSTER_ID" \
  --arg user "$SOURCE_USER" \
  --arg pass_ref "\${secrets.${SECRET_NAME}}" \
  --argjson seeds "$SOURCE_SEEDS_JSON" \
  '{
    shadow_link: {
      name: $name,
      shadow_redpanda_id: $sid,
      client_options: {
        bootstrap_servers: $seeds,
        tls_settings: { enabled: true },
        authentication_configuration: {
          scram_configuration: {
            username: $user,
            password: $pass_ref,
            scram_mechanism: "SCRAM_MECHANISM_SCRAM_SHA_256"
          }
        }
      },
      topic_metadata_sync_options: {
        auto_create_shadow_topic_filters: [
          { pattern_type: "PATTERN_TYPE_LITERAL", filter_type: "FILTER_TYPE_INCLUDE", name: "*" }
        ],
        start_at_earliest: {}
      },
      consumer_offset_sync_options: {
        group_filters: [
          { pattern_type: "PATTERN_TYPE_LITERAL", filter_type: "FILTER_TYPE_INCLUDE", name: "*" }
        ]
      }
    }
  }')

log "POST /v1/shadow-links"
resp_file=$(mktemp)
status=$(curl -sS -X POST -o "$resp_file" -w '%{http_code}' \
  -H "Content-Type: application/json" -H "Authorization: Bearer ${TOKEN}" \
  --data "$BODY" "https://api.redpanda.com/v1/shadow-links")
log "  HTTP $status"; cat "$resp_file"; echo; rm -f "$resp_file"
[[ "$status" -ge 200 && "$status" -lt 300 ]] || die "CreateShadowLink failed (HTTP $status)"

log "ShadowLink create posted. Poll readiness with wait-shadowlink-synced.sh."
