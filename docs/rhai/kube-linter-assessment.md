# RHAI kube-linter assessment (RHAI-138235)

## Scope

| Profile | Entry file | Render command | Purpose |
| --- | --- | --- | --- |
| `ray-operator-openshift` | `ray-operator/config/openshift/kustomization.yaml` | `kustomize build --enable-helm ray-operator/config/openshift` | ODH/OpenShift distribution install |
| `ray-operator-default-with-webhooks` | `ray-operator/config/default-with-webhooks/kustomization.yaml` | `kustomize build --enable-helm ray-operator/config/default-with-webhooks` | Upstream cert-manager webhook install |
| `apiserver-secure` | `apiserver/deploy/base/secure/kustomization.yaml` | `kustomize build apiserver/deploy/base/secure` | Secure API server base |
| `apiserver-insecure` | `apiserver/deploy/base/insecure/kustomization.yaml` | `kustomize build apiserver/deploy/base/insecure` | Insecure API server base |
| `apiserver-prometheus` | `apiserver/deploy/prometheus/kustomization.yaml` | `kustomize build apiserver/deploy/prometheus` | Secure base + `ServiceMonitor` manifests |

**Canonical local/CI command:** `make lint-manifests` (or `make lint-manifests/<profile>`).

**Pins:** kube-linter `golang.stackrox.io/kube-linter@v0.8.3`, Kustomize `sigs.k8s.io/kustomize/kustomize/v5@v5.8.1`.

## Exclusions (not lint profiles)

- `ray-operator/config/samples/`, `config/overlays/test-overrides/`, benchmark/chaos/local Kind assets
- `apiserver/deploy/local/*` (developer overlays)
- `historyserver/config/` — example operand CRs only, not an install bundle (no kustomize root)
- Generated CRD bases under `ray-operator/config/crd/bases/` are linted via parent overlays, not standalone
- Helm charts validated separately (`scripts/validate-helm.sh` / kubeconform)

## Check adaptations

| Check | Disposition | Evidence |
| --- | --- | --- |
| `access-to-secrets` | Global exclude | KubeRay controller watches operand secrets |
| `access-to-create-pods` | Global exclude | Controller creates Ray worker pods and jobs |
| Other baseline checks | Enabled | See `.kube-linter.yaml` |

## Manifest fixes applied for green lint

- RBAC: drop hardcoded `redhat-ods-applications` subject namespace on configmap/gateway
  `ClusterRoleBinding` fragments so Kustomize namespace transformation matches the operator
  `ServiceAccount`
- Operator webhooks profile: include `../network-policy` for controller isolation
- API server bases: `ClusterIP` services, pod/container `securityContext`, probes for
  security-proxy, `NetworkPolicy`, subject namespaces completed by Kustomize
- Prometheus: `ServiceMonitor` namespace selector aligned with `ray-system`

## Custom check evidence

Run `bash scripts/kube-linter-custom-checks.sh` — positive/negative fixtures under `scripts/kube-linter-fixtures/`.

## Coverage limits

- Effective runtime RBAC aggregation and platform-injected identities are not statically verified
- `historyserver` sample CRs and dashboard UI manifests are out of scope for this lane
- Branch protection must list each `kube-linter (<profile>)` job when enabling required checks
