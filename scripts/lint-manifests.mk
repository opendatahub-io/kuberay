# Manifest lint profile registry for kube-linter (RHAI-138235).
#
# Included from the root Makefile. One explicit target per deployment
# context calls scripts/lint-manifests.sh.
#
# Profile names are slash-free (lint-manifests.sh validates a single path
# segment); see docs/rhai/kube-linter-assessment.md for kustomize roots.

LINT_PROFILES := \
	ray-operator-openshift \
	ray-operator-default-with-webhooks \
	apiserver-secure \
	apiserver-insecure \
	apiserver-prometheus

.PHONY: lint-manifests print-lint-profiles $(addprefix lint-manifests/,$(LINT_PROFILES))

KUSTOMIZE_MODULE := sigs.k8s.io/kustomize/kustomize/v5@v5.8.1

lint-manifests/ray-operator-openshift:
	bash ./scripts/lint-manifests.sh ray-operator-openshift \
	  ray-operator/config/openshift/kustomization.yaml \
	  $(KUSTOMIZE_MODULE) build --enable-helm ray-operator/config/openshift

lint-manifests/ray-operator-default-with-webhooks:
	bash ./scripts/lint-manifests.sh ray-operator-default-with-webhooks \
	  ray-operator/config/default-with-webhooks/kustomization.yaml \
	  $(KUSTOMIZE_MODULE) build --enable-helm ray-operator/config/default-with-webhooks

lint-manifests/apiserver-secure:
	bash ./scripts/lint-manifests.sh apiserver-secure \
	  apiserver/deploy/base/secure/kustomization.yaml \
	  $(KUSTOMIZE_MODULE) build apiserver/deploy/base/secure

lint-manifests/apiserver-insecure:
	bash ./scripts/lint-manifests.sh apiserver-insecure \
	  apiserver/deploy/base/insecure/kustomization.yaml \
	  $(KUSTOMIZE_MODULE) build apiserver/deploy/base/insecure

lint-manifests/apiserver-prometheus:
	bash ./scripts/lint-manifests.sh apiserver-prometheus \
	  apiserver/deploy/prometheus/kustomization.yaml \
	  $(KUSTOMIZE_MODULE) build apiserver/deploy/prometheus

lint-manifests: ## Lint every manifest profile (all run; fails afterwards)
	@failed=0; for profile in $(LINT_PROFILES); do \
	  $(MAKE) --no-print-directory lint-manifests/$$profile || failed=1; done; exit $$failed

print-lint-profiles: ## Print the lint profile list, one per line
	@printf '%s\n' $(LINT_PROFILES)
