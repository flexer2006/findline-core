#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

readonly DEFAULT_CLUSTER_NAME="findline-test"
readonly DEFAULT_NAMESPACE="findline"
readonly DEFAULT_RELEASE_NAME="findline"
readonly DEFAULT_IMAGE_TAG="findline-api:local"
readonly DEFAULT_HOST_PORT="10079"
readonly DEFAULT_NODE_PORT="30080"
readonly DEFAULT_LISTEN_ADDR="127.0.0.1"
readonly DEFAULT_PROBE_ADDR="127.0.0.1"
readonly DEFAULT_TIMEOUT="300s"
readonly DEFAULT_KIND_WAIT="90s"
readonly DEFAULT_KUBE_VERSION="1.31.0"
readonly DEFAULT_IMAGE_PULL_POLICY="Never"
readonly DEFAULT_SERVICE_TYPE="NodePort"
readonly DEFAULT_PROBE_RETRIES="15"
readonly DEFAULT_PROBE_INTERVAL_SEC="2"
readonly DEFAULT_PROBE_CURL_TIMEOUT_SEC="3"
readonly EXPECTED_HTTP_OK="200"
readonly PROBE_PATH_HEALTH="/healthz"
readonly PROBE_PATH_READY="/readyz"

CLUSTER_NAME="${CLUSTER_NAME:-${DEFAULT_CLUSTER_NAME}}"
NAMESPACE="${NAMESPACE:-${DEFAULT_NAMESPACE}}"
RELEASE_NAME="${RELEASE_NAME:-${DEFAULT_RELEASE_NAME}}"
IMAGE_TAG="${IMAGE_TAG:-${DEFAULT_IMAGE_TAG}}"
HOST_PORT="${HOST_PORT:-${DEFAULT_HOST_PORT}}"
NODE_PORT="${NODE_PORT:-${DEFAULT_NODE_PORT}}"
LISTEN_ADDR="${LISTEN_ADDR:-${DEFAULT_LISTEN_ADDR}}"
PROBE_ADDR="${PROBE_ADDR:-${DEFAULT_PROBE_ADDR}}"
TIMEOUT="${TIMEOUT:-${DEFAULT_TIMEOUT}}"
KIND_WAIT="${KIND_WAIT:-${DEFAULT_KIND_WAIT}}"
KUBE_VERSION="${KUBE_VERSION:-${DEFAULT_KUBE_VERSION}}"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-}"
IMAGE_PULL_POLICY="${IMAGE_PULL_POLICY:-${DEFAULT_IMAGE_PULL_POLICY}}"
SERVICE_TYPE="${SERVICE_TYPE:-${DEFAULT_SERVICE_TYPE}}"
PROBE_RETRIES="${PROBE_RETRIES:-${DEFAULT_PROBE_RETRIES}}"
PROBE_INTERVAL_SEC="${PROBE_INTERVAL_SEC:-${DEFAULT_PROBE_INTERVAL_SEC}}"
PROBE_CURL_TIMEOUT_SEC="${PROBE_CURL_TIMEOUT_SEC:-${DEFAULT_PROBE_CURL_TIMEOUT_SEC}}"
CHART_PATH="${CHART_PATH:-${REPO_ROOT}/charts/findline}"
DOCKERFILE_PATH="${DOCKERFILE_PATH:-${REPO_ROOT}/deploy/Dockerfile}"
EXTRA_VALUES_FILE="${EXTRA_VALUES_FILE:-}"

RECREATE_CLUSTER=false
SKIP_BUILD=false
DRY_RUN=false

log() { printf '[%s] %s\n' "$1" "${*:2}"; }
die() { printf '[ERROR] %s\n' "$*" >&2; exit 1; }

usage() {
	cat <<EOF
Usage: $(basename "$0") [--recreate] [--skip-build] [--dry-run] [--values <file>] [-h|--help]
Env: CLUSTER_NAME, NAMESPACE, RELEASE_NAME, IMAGE_TAG, HOST_PORT, NODE_PORT, LISTEN_ADDR,
     PROBE_ADDR, TIMEOUT, KIND_WAIT, KIND_NODE_IMAGE, IMAGE_PULL_POLICY, SERVICE_TYPE,
     PROBE_RETRIES, PROBE_INTERVAL_SEC, PROBE_CURL_TIMEOUT_SEC, CHART_PATH, DOCKERFILE_PATH,
     EXTRA_VALUES_FILE
EOF
}

while [[ $# -gt 0 ]]; do
	case "$1" in
		--recreate) RECREATE_CLUSTER=true ;;
		--skip-build) SKIP_BUILD=true ;;
		--dry-run) DRY_RUN=true ;;
		--values)
			[[ $# -ge 2 ]] || die "--values requires a file path argument"
			EXTRA_VALUES_FILE="$2"
			shift
			;;
		-h|--help) usage; exit 0 ;;
		*) usage >&2; die "Unknown option: $1" ;;
	esac
	shift
done

require_cmds() {
	local missing=()
	for cmd in "$@"; do
		command -v "$cmd" >/dev/null 2>&1 || missing+=("$cmd")
	done
	[[ ${#missing[@]} -eq 0 ]] || die "Missing required tools: ${missing[*]}"
}

parse_image_ref() {
	local ref="$1"
	local digest=""
	local name_tag="$ref"

	if [[ "$ref" == *@* ]]; then
		name_tag="${ref%%@*}"
		digest="${ref#*@}"
	fi

	local last_segment="${name_tag##*/}"
	if [[ "$last_segment" == *:* ]]; then
		IMAGE_REPO="${name_tag%:*}"
		IMAGE_TAG_PART="${name_tag##*:}"
	else
		IMAGE_REPO="${name_tag}"
		IMAGE_TAG_PART=""
	fi
	IMAGE_DIGEST="${digest}"

	[[ -n "$IMAGE_REPO" ]] || die "Invalid IMAGE_TAG (empty repository): ${ref}"
	if [[ -z "$IMAGE_TAG_PART" && -z "$IMAGE_DIGEST" ]]; then
		die "IMAGE_TAG must include a tag or @sha256 digest (got: ${ref})"
	fi
}

[[ -d "$CHART_PATH" ]] || die "Helm chart directory not found: $CHART_PATH"
if [[ -n "$EXTRA_VALUES_FILE" ]]; then
	[[ -f "$EXTRA_VALUES_FILE" ]] || die "Extra values file not found: $EXTRA_VALUES_FILE"
fi

IMAGE_REPO=""
IMAGE_TAG_PART=""
IMAGE_DIGEST=""
parse_image_ref "${IMAGE_TAG}"

helm_set_args=(
	--namespace "${NAMESPACE}"
	--set "image.repository=${IMAGE_REPO}"
	--set "image.tag=${IMAGE_TAG_PART}"
	--set "image.digest=${IMAGE_DIGEST}"
	--set "image.pullPolicy=${IMAGE_PULL_POLICY}"
	--set "service.type=${SERVICE_TYPE}"
	--set "secrets.allowDeterministicDevSecret=true"
	--set "networkPolicy.allowAllApiIngress=true"
)
if [[ "${SERVICE_TYPE}" == "NodePort" ]]; then
	helm_set_args+=(--set "service.nodePort=${NODE_PORT}")
fi
if [[ -n "${EXTRA_VALUES_FILE}" ]]; then
	helm_set_args+=(--values "${EXTRA_VALUES_FILE}")
fi

if [[ "$DRY_RUN" == "true" ]]; then
	require_cmds helm
	helm lint "${CHART_PATH}" --strict
	helm template "${RELEASE_NAME}" "${CHART_PATH}" --kube-version "${KUBE_VERSION}" "${helm_set_args[@]}" >/dev/null
	log OK "Helm dry-run succeeded (kubeVersion=${KUBE_VERSION})."
	exit 0
fi

require_cmds docker kind kubectl helm curl
docker info >/dev/null 2>&1 || die "Docker daemon is not accessible."
[[ -f "$DOCKERFILE_PATH" ]] || die "Dockerfile not found: $DOCKERFILE_PATH"

if grep -qx "${CLUSTER_NAME}" < <(kind get clusters 2>/dev/null) && [[ "$RECREATE_CLUSTER" == "true" ]]; then
	log INFO "Deleting existing Kind cluster '${CLUSTER_NAME}'..."
	kind delete cluster --name "${CLUSTER_NAME}"
fi

if ! grep -qx "${CLUSTER_NAME}" < <(kind get clusters 2>/dev/null); then
	log INFO "Creating Kind cluster '${CLUSTER_NAME}' (${LISTEN_ADDR}:${HOST_PORT}->${NODE_PORT})..."
	kind_create_args=(create cluster --name "${CLUSTER_NAME}" --config - --wait "${KIND_WAIT}")
	if [[ -n "${KIND_NODE_IMAGE}" ]]; then
		kind_create_args+=(--image "${KIND_NODE_IMAGE}")
	fi
	cat <<EOF | kind "${kind_create_args[@]}"
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraPortMappings:
      - containerPort: ${NODE_PORT}
        hostPort: ${HOST_PORT}
        listenAddress: "${LISTEN_ADDR}"
        protocol: TCP
EOF
fi

kubectl config use-context "kind-${CLUSTER_NAME}" >/dev/null

if [[ "$SKIP_BUILD" == "false" ]]; then
	log INFO "Building image '${IMAGE_TAG}'..."
	docker build -t "${IMAGE_TAG}" -f "${DOCKERFILE_PATH}" "${REPO_ROOT}"
fi

log INFO "Loading image '${IMAGE_TAG}' into Kind..."
kind load docker-image "${IMAGE_TAG}" --name "${CLUSTER_NAME}"

log INFO "Deploying Helm release '${RELEASE_NAME}' into '${NAMESPACE}'..."
helm upgrade --install "${RELEASE_NAME}" "${CHART_PATH}" \
	--create-namespace --wait --timeout "${TIMEOUT}" "${helm_set_args[@]}"

PROBE_HOST="http://${PROBE_ADDR}:${HOST_PORT}"
HEALTH_CODE="000"
READY_CODE="000"
for ((attempt = 1; attempt <= PROBE_RETRIES; attempt++)); do
	HEALTH_CODE="$(curl -s --max-time "${PROBE_CURL_TIMEOUT_SEC}" -o /dev/null -w "%{http_code}" "${PROBE_HOST}${PROBE_PATH_HEALTH}" 2>/dev/null || true)"
	HEALTH_CODE="${HEALTH_CODE:-000}"
	READY_CODE="$(curl -s --max-time "${PROBE_CURL_TIMEOUT_SEC}" -o /dev/null -w "%{http_code}" "${PROBE_HOST}${PROBE_PATH_READY}" 2>/dev/null || true)"
	READY_CODE="${READY_CODE:-000}"
	if [[ "$HEALTH_CODE" == "${EXPECTED_HTTP_OK}" && "$READY_CODE" == "${EXPECTED_HTTP_OK}" ]]; then
		break
	fi
	sleep "${PROBE_INTERVAL_SEC}"
done

[[ "$HEALTH_CODE" == "${EXPECTED_HTTP_OK}" ]] || die "${PROBE_PATH_HEALTH} returned HTTP ${HEALTH_CODE} (expected ${EXPECTED_HTTP_OK})"
[[ "$READY_CODE" == "${EXPECTED_HTTP_OK}" ]] || die "${PROBE_PATH_READY} returned HTTP ${READY_CODE} (expected ${EXPECTED_HTTP_OK})"
log OK "Deployed '${RELEASE_NAME}' on ${PROBE_HOST} (healthz=${HEALTH_CODE}, readyz=${READY_CODE})."
