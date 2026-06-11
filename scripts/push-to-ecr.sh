#!/usr/bin/env bash
# push-to-ecr.sh <region>
#
# Build the client images that ship as prebuilt containers and push them to
# ECR in the named region:
#   - sb-java-client  (from clients/java)
#   - sb-rust-client  (from clients/rust)
#   - sb-go-client    (from clients/go-franzgo)
# The python + node clients run via runtime install in the client matrix manifest,
# so they need no image here. Idempotent: creates the ECR repos on demand. Each
# region that runs the clients needs its own copy of these images.
#
# The repo names (sb-java-client / sb-rust-client / sb-go-client) MUST match the
# image refs in k8s/clients/all-clients.yaml (__REGISTRY__/sb-java-client:latest, etc).

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

need aws
need docker

REGION="${1:?usage: push-to-ecr.sh <region>}"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGISTRY="${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com"

log "logging into ECR ${REGISTRY}"
aws ecr get-login-password --region "$REGION" \
  | docker login --username AWS --password-stdin "$REGISTRY"

ensure_repo() {
  local name="$1"
  aws ecr describe-repositories --region "$REGION" --repository-names "$name" >/dev/null 2>&1 \
    || aws ecr create-repository --region "$REGION" --repository-name "$name" \
         --image-scanning-configuration scanOnPush=true >/dev/null
}

push() {
  local name="$1" dockerfile_dir="$2"
  ensure_repo "$name"
  local local_tag="cloud-shadow-dr/${name}:latest"
  local remote_tag="${REGISTRY}/${name}:latest"

  log "building ${local_tag}"
  docker build -t "$local_tag" "$dockerfile_dir"

  log "tagging + pushing ${remote_tag}"
  docker tag "$local_tag" "$remote_tag"
  docker push "$remote_tag"
}

push "sb-java-client" "$PROJECT_DIR/clients/java"
push "sb-rust-client" "$PROJECT_DIR/clients/rust"
push "sb-go-client"   "$PROJECT_DIR/clients/go-franzgo"

log ""
log "pushed to ${REGISTRY}:"
log "  sb-java-client:latest"
log "  sb-rust-client:latest"
log "  sb-go-client:latest"
log ""
log "REGISTRY=${REGISTRY}"
log "Pass that to deploy-clients.sh so it can resolve the java/rust images:"
log "  REGISTRY=${REGISTRY} ./scripts/deploy-clients.sh"
