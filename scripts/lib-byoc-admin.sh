# Shared helpers for talking to a BYOC cluster's dataplane admin API
# (redpanda.core.admin.v2.ShadowLinkService) and the Cloud control plane.
# Sourced, not executed.
#
# The dataplane API (cluster_api_url) resolves to PRIVATE IPs reachable only
# from inside the customer VPC/EKS, so the RPCs are issued from a short-lived
# curl pod in the target region's EKS (the pattern proven in
# configure-shadowlink.sh). Override with DATAPLANE_FROM=local to curl directly
# from this host (only works if you have in-VPC connectivity, e.g. a transit
# gateway) -- left as an opt-in because it is not guaranteed.
#
# Auth: a Cloud OAuth client-credentials token (same audience the control plane
# uses). Requires REDPANDA_CLIENT_ID / REDPANDA_CLIENT_SECRET.

# Mint a Cloud OAuth bearer token. Echoes the token on stdout.
mint_cloud_token() {
  require_env REDPANDA_CLIENT_ID REDPANDA_CLIENT_SECRET
  local tok
  tok=$(curl -sS -X POST "https://auth.prd.cloud.redpanda.com/oauth/token" \
    -H "Content-Type: application/json" \
    --data "{\"client_id\":\"${REDPANDA_CLIENT_ID}\",\"client_secret\":\"${REDPANDA_CLIENT_SECRET}\",\"audience\":\"cloudv2-production.redpanda.cloud\",\"grant_type\":\"client_credentials\"}" \
    | jq -r .access_token)
  [[ -n "$tok" && "$tok" != "null" ]] || die "could not mint Cloud OAuth token"
  printf '%s' "$tok"
}

# dataplane_rpc <kctx> <dataplane_url> <token> <rpc_path> <json_body>
# POSTs to {dataplane_url}/{rpc_path} and echoes the JSON response body.
# Runs the curl from inside <kctx>'s EKS by default (DATAPLANE_FROM=eks).
#
# NOTE: the Cloud BYOC dataplane only serves the REST gateway routes
# (/v1/shadow-links/...). The ConnectRPC-style paths
# (/redpanda.core.admin.v2.ShadowLinkService/<Method>) return HTTP 405; do NOT
# use them. Use the /v1/... paths (see ShadowLink REST endpoints below).
dataplane_rpc() {
  local kctx="$1" api="$2" token="$3" rpc="$4" body="$5"
  local url="${api%/}/${rpc}"
  if [[ "${DATAPLANE_FROM:-eks}" == "local" ]]; then
    curl -sS -X POST -H "Content-Type: application/json" \
      -H "Authorization: Bearer ${token}" --data "$body" "$url"
    return
  fi
  # In-EKS one-shot pod. Only the response body is written to stdout (the
  # curl is the container's sole command), so the pod logs == the response.
  kubectl --context "$kctx" -n clients run "sl-rpc-$RANDOM" \
    --rm -i --restart=Never --image=curlimages/curl:8.10.1 --quiet \
    --command -- curl -sS -X POST \
      -H "Content-Type: application/json" \
      -H "Authorization: Bearer ${token}" \
      --data "$body" "$url"
}

# dataplane_get <kctx> <dataplane_url> <token> <path>
# GETs {dataplane_url}/{path} (REST gateway) and echoes the JSON body.
dataplane_get() {
  local kctx="$1" api="$2" token="$3" path="$4"
  local url="${api%/}/${path}"
  if [[ "${DATAPLANE_FROM:-eks}" == "local" ]]; then
    curl -sS -H "Authorization: Bearer ${token}" "$url"
    return
  fi
  kubectl --context "$kctx" -n clients run "sl-get-$RANDOM" \
    --rm -i --restart=Never --image=curlimages/curl:8.10.1 --quiet \
    --command -- curl -sS -H "Authorization: Bearer ${token}" "$url"
}

# shadowlink_topic_status <kctx> <dataplane_url> <token> <sl_name>
# Echoes the raw JSON from GET /v1/shadow-links/{name}/topic (per-topic state +
# per-partition source_high_watermark/high_watermark/total_lag). Empty
# shadow_topics array means the link is NOT shadowing any topic.
shadowlink_topic_status() {
  local kctx="$1" api="$2" token="$3" sl="$4"
  dataplane_get "$kctx" "$api" "$token" \
    "v1/shadow-links/${sl}/topic?page_size=-1" 2>/dev/null
}

# shadowlink_lag_total <kctx> <dataplane_url> <token> <sl_name>
# Echoes the summed total_lag across all shadow topics. Returns -1 (NOT 0) when
# the status request fails OR the link tracks zero shadow topics -- "no shadow
# topics" must never look like "fully drained / RPO 0". Only a real, populated
# response with summed lag 0 yields 0.
shadowlink_lag_total() {
  local kctx="$1" api="$2" token="$3" sl="$4" resp
  resp=$(shadowlink_topic_status "$kctx" "$api" "$token" "$sl")
  # No parseable shadow_topics array -> unknown/error -> -1.
  echo "$resp" | jq -e 'has("shadow_topics")' >/dev/null 2>&1 || { printf '%s' -1; return; }
  # Zero shadow topics -> link is not shadowing anything -> -1 (not 0).
  local n
  n=$(echo "$resp" | jq -r '.shadow_topics | length' 2>/dev/null)
  [[ "$n" =~ ^[0-9]+$ && "$n" -gt 0 ]] || { printf '%s' -1; return; }
  echo "$resp" | jq -r '[.shadow_topics[].total_lag // 0 | tonumber] | add // 0' 2>/dev/null \
    || printf '%s' -1
}

# drain_shadowlink <kctx> <dataplane_url> <token> <sl_name>
# Polls lag until 0 (safe to sever, RPO=0) or stable for DRAIN_STALL_TICKS polls
# (no further progress; sever with RPO=lag). Echoes the final lag (= RPO in
# messages) on stdout. Drains the shadow link to lag 0 before promote.
drain_shadowlink() {
  local kctx="$1" api="$2" token="$3" sl="$4"
  local interval="${DRAIN_POLL_INTERVAL_SEC:-2}"
  local stall_max="${DRAIN_STALL_TICKS:-5}"
  local deadline=$(( $(date +%s) + ${MAX_DRAIN_SECONDS:-1800} ))
  local last="" stalled=0 lag unknown=0
  local unknown_max="${DRAIN_UNKNOWN_TICKS:-3}"
  while (( $(date +%s) < deadline )); do
    lag=$(shadowlink_lag_total "$kctx" "$api" "$token" "$sl")
    log "  SL drain: lag=$lag"
    # lag=-1 means the status request failed OR the link tracks zero shadow
    # topics. This is NOT a drained link -- never report it as RPO=0. Fail fast
    # and loudly so a broken/empty link can't masquerade as a clean failover.
    if [[ "$lag" == "-1" ]]; then
      unknown=$((unknown+1))
      if (( unknown >= unknown_max )); then
        die "shadow link '$sl' reports NO shadow topics (or status unavailable) -- cannot drain/fail over; the link is not replicating any topic data"
      fi
      sleep "$interval"; continue
    fi
    unknown=0
    if [[ "$lag" == "0" ]]; then printf '%s' 0; return 0; fi
    if [[ "$lag" == "$last" && "$lag" != "-1" ]]; then
      stalled=$((stalled+1))
      if (( stalled >= stall_max )); then
        warn "  SL lag stable at $lag; severing with RPO=$lag"
        printf '%s' "$lag"; return 0
      fi
    else
      stalled=0
    fi
    last="$lag"
    sleep "$interval"
  done
  warn "  SL drain hit deadline; severing with last lag=$last"
  printf '%s' "${last:--1}"
}
