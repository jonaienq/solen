#!/usr/bin/env bash
# End-to-end Kyverno Chainsaw suite for solen-operator on an isolated Kind cluster.
#
# Safety guarantees:
# - Uses a dedicated --kubeconfig file (/tmp/solen-chainsaw.kubeconfig by default)
#   and passes --context "kind-${KIND_CLUSTER}" explicitly on every command.
# - Never mutates ~/.kube/config or the user's default kubectl context.
# - Always deletes the ephemeral Kind cluster on exit unless KEEP_CLUSTER=1.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CHAINSAW_DIR="${SCRIPT_DIR}/chainsaw"

KIND_CLUSTER="${KIND_CLUSTER:-solen-chainsaw}"
KUBECONFIG_PATH="${KUBECONFIG_PATH:-/tmp/solen-chainsaw.kubeconfig}"
KUBE_CONTEXT="kind-${KIND_CLUSTER}"
KIND_IMAGE="${KIND_IMAGE:-kindest/node:v1.37.0}"
KIND_BIN="${KIND_BIN:-$(command -v kind || echo /home/jon/soak/bin/kind)}"
KUBECTL_BIN="${KUBECTL_BIN:-$(command -v kubectl || echo /home/jon/soak/bin/kubectl)}"
CHAINSAW_BIN="${CHAINSAW_BIN:-$(command -v chainsaw || echo "${HOME}/.local/bin/chainsaw")}"
CHAINSAW_VERSION="${CHAINSAW_VERSION:-v0.2.12}"

SOLEN_IMAGE="${SOLEN_IMAGE:-solen:kind-test}"
OPERATOR_IMAGE="${OPERATOR_IMAGE:-solen-operator:kind-test}"
PROBE_IMAGE="${PROBE_IMAGE:-solen-probe:kind-test}"
SKIP_BUILD="${SKIP_BUILD:-0}"
KEEP_CLUSTER="${KEEP_CLUSTER:-0}"
TEST_FILTER="${TEST_FILTER:-}"
CHAINSAW_PARALLEL="${CHAINSAW_PARALLEL:-}"

export KUBECONFIG="${KUBECONFIG_PATH}"
export KUBECONFIG_PATH="${KUBECONFIG_PATH}"
export KUBE_CONTEXT="${KUBE_CONTEXT}"
export KUBECTL_BIN="${KUBECTL_BIN}"
export SOLEN_IMAGE OPERATOR_IMAGE PROBE_IMAGE

ensure_chainsaw() {
    if [ -x "${CHAINSAW_BIN}" ]; then
        return 0
    fi
    mkdir -p "$(dirname "${CHAINSAW_BIN}")"
    local os arch
    os="$(uname -s | tr '[:upper:]' '[:lower:]')"
    arch="$(uname -m)"
    case "${arch}" in
        x86_64|amd64) arch="amd64" ;;
        aarch64|arm64) arch="arm64" ;;
        *) echo "Unsupported architecture for chainsaw: ${arch}" >&2; exit 1 ;;
    esac
    local url="https://github.com/kyverno/chainsaw/releases/download/${CHAINSAW_VERSION}/chainsaw_${os}_${arch}.tar.gz"
    echo "==> Downloading Kyverno Chainsaw ${CHAINSAW_VERSION} (${os}/${arch})..."
    local tmpdir
    tmpdir="$(mktemp -d)"
    curl -fsSL "${url}" -o "${tmpdir}/chainsaw.tar.gz"
    tar -xzf "${tmpdir}/chainsaw.tar.gz" -C "${tmpdir}"
    mv "${tmpdir}/chainsaw" "${CHAINSAW_BIN}"
    chmod +x "${CHAINSAW_BIN}"
    rm -rf "${tmpdir}"
}

build_images() {
    if [ "${SKIP_BUILD}" = "1" ]; then
        echo "==> Skipping image builds (SKIP_BUILD=1)"
        return 0
    fi
    echo "==> Building ${SOLEN_IMAGE}..."
    DOCKER_BUILDKIT=1 docker build -f "${REPO_ROOT}/deploy/Dockerfile" -t "${SOLEN_IMAGE}" "${REPO_ROOT}"
    echo "==> Building ${OPERATOR_IMAGE}..."
    DOCKER_BUILDKIT=1 docker build -f "${REPO_ROOT}/operator/Dockerfile" -t "${OPERATOR_IMAGE}" "${REPO_ROOT}/operator"
    echo "==> Building ${PROBE_IMAGE}..."
    DOCKER_BUILDKIT=1 docker build -t "${PROBE_IMAGE}" "${CHAINSAW_DIR}/probe"
}

cleanup() {
    local rc=$?
    if [ "${KEEP_CLUSTER}" = "1" ]; then
        echo "==> Keeping Kind cluster '${KIND_CLUSTER}' (KEEP_CLUSTER=1, kubeconfig=${KUBECONFIG_PATH})"
        exit "${rc}"
    fi
    echo "==> Tearing down Kind cluster '${KIND_CLUSTER}'..."
    "${KIND_BIN}" delete cluster --name "${KIND_CLUSTER}" --kubeconfig "${KUBECONFIG_PATH}" >/dev/null 2>&1 || true
    rm -f "${KUBECONFIG_PATH}"
    exit "${rc}"
}
trap cleanup EXIT

ensure_chainsaw
echo "==> Using Chainsaw: $("${CHAINSAW_BIN}" version 2>&1 | head -n 1)"

build_images

echo "==> Creating isolated Kind cluster '${KIND_CLUSTER}' (${KIND_IMAGE})..."
"${KIND_BIN}" delete cluster --name "${KIND_CLUSTER}" --kubeconfig "${KUBECONFIG_PATH}" >/dev/null 2>&1 || true
rm -f "${KUBECONFIG_PATH}"
"${KIND_BIN}" create cluster \
    --name "${KIND_CLUSTER}" \
    --image "${KIND_IMAGE}" \
    --kubeconfig "${KUBECONFIG_PATH}" \
    --wait 120s

echo "==> Loading local single-arch images into Kind..."
"${KIND_BIN}" load docker-image --name "${KIND_CLUSTER}" "${SOLEN_IMAGE}" "${OPERATOR_IMAGE}" "${PROBE_IMAGE}"

echo "==> Installing Solen CRDs and 2-replica HA solen-operator..."
"${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" apply -f "${REPO_ROOT}/operator/crds/"
"${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" create namespace solen-system --dry-run=client -o yaml \
    | "${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" apply -f -

if command -v helm >/dev/null 2>&1; then
    helm template solen "${REPO_ROOT}/deploy/charts/solen" \
        -s templates/operator.yaml \
        --namespace solen-system \
        --set operator.enabled=true \
        --set auth.clusterSecretEnabled=false \
        --set operator.replicas=2 \
        --set operator.image.repository="${OPERATOR_IMAGE%:*}" \
        --set operator.image.tag="${OPERATOR_IMAGE#*:}" \
        --set operator.image.pullPolicy=IfNotPresent \
        --set operator.leaseName=solen-operator-leader \
        | "${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" apply -f -
else
    "${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" apply -f "${CHAINSAW_DIR}/operator-install.yaml"
fi

echo "==> Waiting for HA solen-operator pods (2/2 Ready) and active Lease..."
"${KUBECTL_BIN}" --kubeconfig "${KUBECONFIG_PATH}" --context "${KUBE_CONTEXT}" \
    -n solen-system rollout status deployment -l app.kubernetes.io/component=operator --timeout=120s

# Make sure kubectl is on PATH for Chainsaw script steps alongside explicit KUBE_CONTEXT.
export PATH="$(dirname "${KUBECTL_BIN}"):${PATH}"

TEST_DIR="${CHAINSAW_DIR}/tests"
if [ -n "${TEST_FILTER}" ]; then
    TEST_DIR="${CHAINSAW_DIR}/tests/${TEST_FILTER}"
fi

echo "==> Running Kyverno Chainsaw suite in ${TEST_DIR}..."
CHAINSAW_ARGS=(
    --config "${CHAINSAW_DIR}/.chainsaw.yaml"
    --kube-context "${KUBE_CONTEXT}"
)
if [ -n "${CHAINSAW_PARALLEL}" ]; then
    CHAINSAW_ARGS+=(--parallel "${CHAINSAW_PARALLEL}")
fi
"${CHAINSAW_BIN}" test "${CHAINSAW_ARGS[@]}" "${TEST_DIR}"
