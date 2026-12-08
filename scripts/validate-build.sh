#!/usr/bin/env bash
# Konflux-equivalent PR build validation for odh-kuberay-operator-controller.
# Mirrors .tekton/odh-kuberay-operator-controller-pull-request.yaml (Dockerfile.rhoai, ray-operator).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPONENT="${COMPONENT:-odh-kuberay-operator-controller}"
CONTEXT_DIR="${CONTEXT_DIR:-ray-operator}"
DOCKERFILE="${DOCKERFILE:-Dockerfile.rhoai}"
IMAGE_REF="${IMAGE_REF:-localhost/odh-kuberay-operator-controller:pr-build-check}"
COMMIT_SHA1="${COMMIT_SHA1:-$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo unknown)}"

SKIP_DOCKER="${SKIP_DOCKER:-0}"
RUN_KIND="${RUN_KIND:-0}"
FAULT_INJECT="${FAULT_INJECT:-}"

log() { printf '==> %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

run_fault_inject() {
  case "${FAULT_INJECT}" in
    go-sum-missing)
      if [[ -f "${REPO_ROOT}/${CONTEXT_DIR}/go.sum" ]]; then
        mv "${REPO_ROOT}/${CONTEXT_DIR}/go.sum" "${REPO_ROOT}/${CONTEXT_DIR}/go.sum.bak"
        trap 'mv "${REPO_ROOT}/${CONTEXT_DIR}/go.sum.bak" "${REPO_ROOT}/${CONTEXT_DIR}/go.sum" 2>/dev/null || true' EXIT
      fi
      ;;
    dockerfile-copy-missing)
      export VALIDATE_BUILD_FAULT_DOCKERFILE=1
      ;;
    kustomize-broken)
      export VALIDATE_BUILD_FAULT_KUSTOMIZE=1
      ;;
    "")
      ;;
    *)
      die "Unknown FAULT_INJECT=${FAULT_INJECT}"
      ;;
  esac
}

inventory_tekton_targets() {
  log "Inventory Konflux PR pipeline for ${COMPONENT}"
  local pr_file="${REPO_ROOT}/.tekton/${COMPONENT}-pull-request.yaml"
  [[ -f "${pr_file}" ]] || die "Missing ${pr_file}"

  grep -q 'name: dockerfile' "${pr_file}" || die "Missing dockerfile param in ${pr_file}"
  grep -q 'name: path-context' "${pr_file}" || die "Missing path-context param in ${pr_file}"
  local df ctx
  df="$(awk '/- name: dockerfile/{getline; gsub(/^[[:space:]]*value:[[:space:]]*/, ""); print; exit}' "${pr_file}")"
  ctx="$(awk '/- name: path-context/{getline; gsub(/^[[:space:]]*value:[[:space:]]*/, ""); print; exit}' "${pr_file}")"
  [[ "${df}" == "${DOCKERFILE}" ]] || die "Tekton dockerfile (${df}) != ${DOCKERFILE}"
  [[ "${ctx}" == "${CONTEXT_DIR}" ]] || die "Tekton path-context (${ctx}) != ${CONTEXT_DIR}"
  log "Matched ${COMPONENT}: dockerfile=${df}, path-context=${ctx}"
}

hermetic_go_preflight() {
  log "Hermetic preflight (Go modules)"
  local mod_dir="${REPO_ROOT}/${CONTEXT_DIR}"
  [[ -f "${mod_dir}/go.mod" ]] || die "Missing ${CONTEXT_DIR}/go.mod"
  [[ -f "${mod_dir}/go.sum" ]] || die "Missing ${CONTEXT_DIR}/go.sum (required for Konflux/Cachi2)"
  if command -v go >/dev/null 2>&1; then
    (cd "${mod_dir}" && go mod verify)
    (cd "${mod_dir}" && go mod download >/dev/null)
  else
    log "go not installed; skipped go mod verify (CI will run this)"
  fi
}

validate_dockerfile_inputs() {
  log "Validate Dockerfile COPY paths exist"
  local dockerfile_path="${REPO_ROOT}/${CONTEXT_DIR}/${DOCKERFILE}"
  [[ -f "${dockerfile_path}" ]] || die "Missing ${CONTEXT_DIR}/${DOCKERFILE}"

  if [[ "${VALIDATE_BUILD_FAULT_DOCKERFILE:-}" == 1 ]]; then
    die "Fault inject: simulated missing COPY source"
  fi

  local line path
  while IFS= read -r line; do
    [[ "${line}" =~ ^COPY[[:space:]] ]] || continue
    [[ "${line}" == *"--from="* ]] && continue
    # shellcheck disable=SC2086
    path="$(echo "${line}" | awk '{print $2}' | sed 's/\r$//')"
    [[ "${path}" == "." ]] && continue
    [[ -e "${REPO_ROOT}/${CONTEXT_DIR}/${path}" ]] || die "Dockerfile references missing path: ${path}"
  done < "${dockerfile_path}"
}

kustomize_cmd() {
  if [[ -n "${KUSTOMIZE_BIN:-}" ]]; then
    echo "${KUSTOMIZE_BIN} build"
    return
  fi
  if [[ -x "${REPO_ROOT}/${CONTEXT_DIR}/bin/kustomize" ]]; then
    echo "${REPO_ROOT}/${CONTEXT_DIR}/bin/kustomize build"
    return
  fi
  if command -v kubectl >/dev/null 2>&1; then
    echo "kubectl kustomize"
    return
  fi
  if command -v kustomize >/dev/null 2>&1; then
    echo "kustomize build"
    return
  fi
  die "Need kubectl kustomize, kustomize, or KUSTOMIZE_BIN"
}

validate_manifests_and_rbac() {
  log "Kustomize: CRD, default, and OpenShift overlays"
  if [[ "${VALIDATE_BUILD_FAULT_KUSTOMIZE:-}" == 1 ]]; then
    die "Fault inject: simulated kustomize failure"
  fi

  local kcmd
  kcmd="$(kustomize_cmd)"
  local overlay out tmp
  for overlay in "config/crd" "config/default" "config/openshift"; do
    tmp="$(mktemp)"
    # shellcheck disable=SC2086
    (cd "${REPO_ROOT}/${CONTEXT_DIR}" && ${kcmd} "${overlay}" > "${tmp}") || die "kustomize build failed: ${overlay}"
    log "OK ${overlay}"
    rm -f "${tmp}"
  done

  out="$(mktemp)"
  # shellcheck disable=SC2086
  (cd "${REPO_ROOT}/${CONTEXT_DIR}" && ${kcmd} config/openshift > "${out}")

  grep -q 'kind: CustomResourceDefinition' "${out}" || die "OpenShift overlay missing CRDs"
  grep -q 'kind: ClusterRole' "${out}" || die "OpenShift overlay missing ClusterRole"
  grep -q 'kind: ServiceAccount' "${out}" || die "OpenShift overlay missing ServiceAccount"
  grep -q 'serviceAccountName: kuberay-operator' "${out}" || die "Deployment missing kuberay-operator serviceAccountName"

  if python3 -c "import pytest" >/dev/null 2>&1; then
    log "OpenShift overlay regression tests (scripts/openshift_kustomize_test.py)"
    (cd "${REPO_ROOT}" && python3 -m pytest -q scripts/openshift_kustomize_test.py)
  else
    log "pytest not available; skipped openshift_kustomize_test.py (CI installs it)"
  fi
  rm -f "${out}"
}

validate_helm_crds_sync() {
  log "Helm chart CRD directory present"
  local chart_crds="${REPO_ROOT}/helm-chart/kuberay-operator/crds"
  [[ -d "${chart_crds}" ]] || die "Missing helm-chart/kuberay-operator/crds"
  local count
  count="$(find "${chart_crds}" -name '*.yaml' | wc -l | tr -d ' ')"
  [[ "${count}" -gt 0 ]] || die "No CRD YAML files under helm-chart"
}

docker_build_image() {
  [[ "${SKIP_DOCKER}" == 1 ]] && { log "SKIP_DOCKER=1; skipping image build"; return; }
  command -v docker >/dev/null 2>&1 || die "docker required (or set SKIP_DOCKER=1)"

  log "Docker build (Konflux-equivalent): -f ${DOCKERFILE}, context ${CONTEXT_DIR}"
  docker build \
    --file "${REPO_ROOT}/${CONTEXT_DIR}/${DOCKERFILE}" \
    --build-arg "COMMIT_SHA1=${COMMIT_SHA1}" \
    --tag "${IMAGE_REF}" \
    "${REPO_ROOT}/${CONTEXT_DIR}"
}

image_runtime_checks() {
  [[ "${SKIP_DOCKER}" == 1 ]] && return

  log "Image runtime checks: non-root, entrypoint, help output"
  local user
  user="$(docker inspect --format '{{.Config.User}}' "${IMAGE_REF}")"
  [[ "${user}" == "65532:65532" ]] || die "Expected USER 65532:65532, got ${user}"

  docker run --rm --entrypoint /manager "${IMAGE_REF}" -h >/dev/null

  if [[ "${RUN_KIND}" == 1 ]]; then
    kind_cluster_smoke
  else
    log "RUN_KIND=0; skipped Kind deployment (set RUN_KIND=1 for full reconcile smoke)"
  fi
}

kind_cluster_smoke() {
  log "Kind: load image and apply default overlay"
  command -v kind >/dev/null 2>&1 || die "kind required when RUN_KIND=1"
  command -v kubectl >/dev/null 2>&1 || die "kubectl required when RUN_KIND=1"

  local cluster="${KIND_CLUSTER_NAME:-kuberay-build-check}"
  if ! kind get clusters 2>/dev/null | grep -qx "${cluster}"; then
    kind create cluster --name "${cluster}" --wait 120s
  fi

  kind load docker-image "${IMAGE_REF}" --name "${cluster}"

  local kcmd manifest
  kcmd="$(kustomize_cmd)"
  manifest="$(mktemp)"
  # shellcheck disable=SC2086
  (cd "${REPO_ROOT}/${CONTEXT_DIR}" && ${kcmd} config/default > "${manifest}")
  # shellcheck disable=SC2086
  kubectl apply --context "kind-${cluster}" -f "${manifest}"
  kubectl set image deployment/kuberay-operator kuberay-operator="${IMAGE_REF}" \
    --context "kind-${cluster}" -n default

  local ready=false
  for _ in $(seq 1 60); do
    if kubectl rollout status deployment/kuberay-operator \
      --context "kind-${cluster}" -n default --timeout=10s 2>/dev/null; then
      ready=true
      break
    fi
    sleep 5
  done
  rm -f "${manifest}"
  [[ "${ready}" == true ]] || {
    kubectl logs deployment/kuberay-operator --context "kind-${cluster}" -n default --tail=80 || true
    die "KubeRay operator did not become ready on Kind"
  }
  log "Kind deployment ready"
}

main() {
  log "component-build-release-check for ${COMPONENT}"
  run_fault_inject
  inventory_tekton_targets
  hermetic_go_preflight
  validate_dockerfile_inputs
  validate_manifests_and_rbac
  validate_helm_crds_sync
  docker_build_image
  image_runtime_checks
  log "Build validation passed"
}

main "$@"
