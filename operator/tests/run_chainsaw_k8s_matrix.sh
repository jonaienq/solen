#!/usr/bin/env bash
# Runs the Kyverno Chainsaw E2E suite across a matrix of Kubernetes versions
# (default: v1.27 -> v1.37) using isolated Kind clusters.
#
# Usage:
#   operator/tests/run_chainsaw_k8s_matrix.sh
#   K8S_VERSIONS="v1.27.16 v1.31.9 v1.37.0" operator/tests/run_chainsaw_k8s_matrix.sh
#   SKIP_BUILD=1 TEST_FILTER=03-elastic-scale-rebalance operator/tests/run_chainsaw_k8s_matrix.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

K8S_VERSIONS="${K8S_VERSIONS:-v1.27.16 v1.29.14 v1.31.9 v1.33.1 v1.35.8 v1.37.0}"
SOLEN_IMAGE="${SOLEN_IMAGE:-solen:kind-test}"
OPERATOR_IMAGE="${OPERATOR_IMAGE:-solen-operator:kind-test}"
PROBE_IMAGE="${PROBE_IMAGE:-solen-probe:kind-test}"
SKIP_BUILD="${SKIP_BUILD:-0}"

if [ "${SKIP_BUILD}" != "1" ]; then
    echo "==> Building images once for K8s matrix (${K8S_VERSIONS})..."
    DOCKER_BUILDKIT=1 docker build -f "${REPO_ROOT}/deploy/Dockerfile" -t "${SOLEN_IMAGE}" "${REPO_ROOT}"
    DOCKER_BUILDKIT=1 docker build -f "${REPO_ROOT}/operator/Dockerfile" -t "${OPERATOR_IMAGE}" "${REPO_ROOT}/operator"
    DOCKER_BUILDKIT=1 docker build -t "${PROBE_IMAGE}" "${SCRIPT_DIR}/chainsaw/probe"
fi

declare -a RESULTS=()
FAILED=0

for ver in ${K8S_VERSIONS}; do
    slug="$(echo "${ver}" | tr -cd 'a-zA-Z0-9' | tr '[:upper:]' '[:lower:]')"
    cluster_name="solen-cs-${slug}"
    kubeconfig_path="/tmp/${cluster_name}.kubeconfig"
    t0="$(date +%s)"
    echo ""
    echo "========================================================================"
    echo "==> K8s Matrix: testing solen-operator on kindest/node:${ver}"
    echo "========================================================================"
    if KIND_IMAGE="kindest/node:${ver}" \
       KIND_CLUSTER="${cluster_name}" \
       KUBECONFIG_PATH="${kubeconfig_path}" \
       SKIP_BUILD=1 \
       SOLEN_IMAGE="${SOLEN_IMAGE}" \
       OPERATOR_IMAGE="${OPERATOR_IMAGE}" \
       PROBE_IMAGE="${PROBE_IMAGE}" \
       "${SCRIPT_DIR}/run_chainsaw_kind.sh"; then
        dt=$(( $(date +%s) - t0 ))
        RESULTS+=("${ver}|PASS|${dt}s")
    else
        dt=$(( $(date +%s) - t0 ))
        RESULTS+=("${ver}|FAIL|${dt}s")
        FAILED=1
    fi
done

echo ""
echo "========================================================================"
echo "Solen Operator Kubernetes Multi-Version Chainsaw Matrix Summary"
echo "========================================================================"
printf "%-12s %-8s %-8s\n" "K8S_VERSION" "STATUS" "ELAPSED"
printf "%-12s %-8s %-8s\n" "-----------" "------" "-------"
for row in "${RESULTS[@]}"; do
    IFS='|' read -r v st dt <<< "${row}"
    printf "%-12s %-8s %-8s\n" "${v}" "${st}" "${dt}"
done

exit "${FAILED}"
