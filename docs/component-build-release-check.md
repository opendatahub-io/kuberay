# Component build release check (RHAI-138630)

L2 PR validation that mirrors Konflux **odh-kuberay-operator-controller** before changes merge.

## Konflux target

| Field | Value |
|-------|--------|
| Component | `odh-kuberay-operator-controller` |
| Pipeline | `.tekton/odh-kuberay-operator-controller-pull-request.yaml` |
| Dockerfile | `ray-operator/Dockerfile.rhoai` |
| Build context | `ray-operator/` |

Other `.tekton` components in this repo (**history-server**, **collector**) are **not** covered yet. See [Coverage limits](#coverage-limits).

## What runs

1. **Tekton inventory** — PR pipeline params match `Dockerfile.rhoai` and `ray-operator`.
2. **Hermetic preflight** — `go.mod` / `go.sum`, `go mod verify`, `go mod download`.
3. **Dockerfile inputs** — every `COPY` source exists under the build context.
4. **Manifests / RBAC** — `kustomize build` for `config/crd`, `config/default`, `config/openshift`;
   deployment uses `serviceAccountName: kuberay-operator`.
5. **Helm CRDs** — chart `crds/` directory is non-empty.
6. **Image build** — `docker build -f Dockerfile.rhoai` with `COMMIT_SHA1` (same as Konflux).
7. **Image smoke** — image `USER 65532:65532`, `/manager -h` succeeds.
8. **Kind (optional)** — load image and rollout `config/default` when `RUN_KIND=1`.

Existing repo checks (unit tests, consistency-check, disconnected-readiness, Konflux PAC,
`/run-kuberay-e2e`) stay authoritative for their scopes; this lane does not duplicate them.

## Local commands

From the repository root:

```bash
chmod +x scripts/validate-build.sh

# Fast path (no Docker / no Kind): hermetic + manifests + pytest overlay tests
SKIP_DOCKER=1 ./scripts/validate-build.sh

# Full Konflux-equivalent image build (needs Red Hat registry access for UBI bases)
./scripts/validate-build.sh

# Image build + Kind rollout smoke
RUN_KIND=1 ./scripts/validate-build.sh
```

Requires **Go 1.26**, **kubectl** (or **kustomize**), and **docker** for full runs. OpenShift overlay tests
need **python3**, **pytest**, and **pyyaml** (`pip install pyyaml pytest`).

## CI

Workflow: `.github/workflows/component-build-release-check.yml`

- **Required check name (after branch protection):** `Build Validation Summary`
- The workflow runs on **every** pull request so the summary check is always reported (safe as a required check).
- **Skips** full validation (summary still succeeds):
  - Draft pull requests
  - PR title contains `[skip build-check]`
  - `skip-build-check` label
  - PR diff does not touch watched paths (see below)

**Watched paths** (full validation runs only when the PR changes at least one):

- `.tekton/odh-kuberay-operator-controller-*.yaml`
- `ray-operator/**`
- `helm-chart/kuberay-operator/**`
- `scripts/validate-build.sh`, `scripts/openshift_kustomize_test.py`
- `.github/workflows/component-build-release-check.yml`
- `docs/component-build-release-check.md`

Manual run: **Actions → Component build release check → Run workflow** (optional `run_kind`, `skip_docker`).

## Fault injection (evidence for RHAI-138630)

Each failure class should be demonstrated once:

```bash
FAULT_INJECT=go-sum-missing SKIP_DOCKER=1 ./scripts/validate-build.sh   # hermetic
FAULT_INJECT=dockerfile-copy-missing SKIP_DOCKER=1 ./scripts/validate-build.sh
FAULT_INJECT=kustomize-broken SKIP_DOCKER=1 ./scripts/validate-build.sh
```

## Coverage limits

| Catchable on PR | Not covered (use other lanes) |
|-----------------|-------------------------------|
| Broken `Dockerfile.rhoai`, missing sources | Multi-arch Konflux builds |
| Missing / corrupt `go.sum` | Konflux cert-preflight, SAST, CHI |
| Kustomize / OpenShift overlay regressions | History-server & collector images |
| Wrong image user / binary won’t start | Full RHOAI install, L3 Hypershift e2e (`odh-konflux-central`) |
| Optional Kind reconcile smoke | Release sign-off |

## References

- Jira: [RHAI-138630](https://redhat.atlassian.net/browse/RHAI-138630)
- Skill: [component-build-release-check](https://github.com/red-hat-data-services/rhoai-guardrail-skills/tree/main/.agents/skills/component-build-release-check)
