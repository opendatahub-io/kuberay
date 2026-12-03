#!/bin/bash

# Precedence for settings (highest first):
#   1. values supplied by the caller (podman --env-file / -e, e.g. Jenkins)
#   2. .env-odh-<arch> for the cluster architecture (only when all nodes agree)
#   3. .env-odh defaults
# Without step 1, sourcing the files below would overwrite the caller's
# KUBERAY_TEST_RAY_IMAGE.
CALLER_RAY_IMAGE="${KUBERAY_TEST_RAY_IMAGE:-}"

# Print the cluster architecture when all nodes agree, otherwise print nothing.
# KUBERAY_TEST_CLUSTER_ARCH skips the lookup (use it when oc or kubectl is unavailable).
detect_cluster_arch() {
    if [[ -n "${KUBERAY_TEST_CLUSTER_ARCH:-}" ]]; then
        echo "${KUBERAY_TEST_CLUSTER_ARCH}"
        return
    fi

    local cli=""
    if command -v oc >/dev/null 2>&1; then
        cli="oc"
    elif command -v kubectl >/dev/null 2>&1; then
        cli="kubectl"
    else
        echo "Warning: neither oc nor kubectl found; cannot detect cluster architecture. Set KUBERAY_TEST_CLUSTER_ARCH to override." >&2
        return
    fi

    local archs
    if command -v timeout >/dev/null 2>&1; then
        archs=$(timeout 30 $cli get nodes -o jsonpath='{range .items[*]}{.status.nodeInfo.architecture}{"\n"}{end}' 2>/dev/null | grep -v '^$' | sort -u)
    else
        archs=$($cli get nodes -o jsonpath='{range .items[*]}{.status.nodeInfo.architecture}{"\n"}{end}' 2>/dev/null | grep -v '^$' | sort -u)
    fi

    if [[ -n "$archs" && $(wc -w <<< "$archs") -eq 1 ]]; then
        echo "$archs"
    else
        # Replace newlines with spaces for a clean warning message
        local formatted_archs
        formatted_archs=$(echo "$archs" | tr '\n' ' ' | xargs)
        echo "Warning: could not determine a single cluster architecture (nodes: ${formatted_archs:-none}); using .env-odh defaults." >&2
    fi
}

set -o allexport
# shellcheck disable=SC1091
source .env-odh

CLUSTER_ARCH="$(detect_cluster_arch)"
echo "Cluster architecture: ${CLUSTER_ARCH:-unknown}"
if [[ -n "$CLUSTER_ARCH" && -f ".env-odh-${CLUSTER_ARCH}" ]]; then
    echo "Applying architecture-specific settings from .env-odh-${CLUSTER_ARCH}"
    # shellcheck disable=SC1090
    source ".env-odh-${CLUSTER_ARCH}"
fi

if [[ -n "$CALLER_RAY_IMAGE" ]]; then
    KUBERAY_TEST_RAY_IMAGE="$CALLER_RAY_IMAGE"
fi
set +o allexport
echo "Ray image: ${KUBERAY_TEST_RAY_IMAGE:-<unset>}"

# Jenkins shift-left: podman --userns=keep-id --user <agent-uid>.
# WORKDIR /kuberay/tests is root-owned; Go defaults GOCACHE to
# $HOME/.cache/go-build (HOME often equals WORKDIR), which fails with:
#   mkdir /kuberay/tests/.cache: permission denied
export HOME="${KUBERAY_TEST_HOME:-/tmp/kuberay-test-home}"
export GOCACHE="${GOCACHE:-${HOME}/go-build}"
export GOTMPDIR="${GOTMPDIR:-${HOME}/tmp}"
export TMPDIR="${TMPDIR:-${GOTMPDIR}}"

# Absolute artifact parent for all packages (Jenkins volume, Prow/Konflux cp results/).
KUBERAY_TEST_ROOT="$(cd "$(pwd)" && pwd)"
export KUBERAY_TEST_ROOT
OUTPUT_REL="${KUBERAY_TEST_OUTPUT_DIR:-results}"
if [[ "$OUTPUT_REL" = /* ]]; then
  OUTPUT_PARENT="$OUTPUT_REL"
else
  OUTPUT_PARENT="${KUBERAY_TEST_ROOT}/${OUTPUT_REL}"
fi
export KUBERAY_TEST_OUTPUT_DIR="$OUTPUT_PARENT"
mkdir -p "$OUTPUT_PARENT" "${HOME}" "${GOCACHE}" "${GOTMPDIR}"

# Initialize variables
PARSED_TEST_TAGS=""
EXTRA_ARGS=()

# Tier definitions: each tier maps to Go package paths and a test-name regex fragment.
declare -A TIER_PACKAGES TIER_REGEX

TIER_PACKAGES[Tier1]="./test/e2erayjob ./test/e2eautoscaler ./test/e2e"
TIER_REGEX[Tier1]="TestRayJobWithClusterSelector|TestRayJob|TestRayJobSuspend|TestRayJobLightWeightMode|TestRayClusterAutoscaler|TestRayClusterOpenShiftNetworkPolicy"

TIER_PACKAGES[Smoke]="./test/e2e"
TIER_REGEX[Smoke]="TestRayClusterAuthenticationRhoai|TestRayClusterAuthOptions|TestRayClusterRHOAIImages"

# Function to show usage
show_usage() {
    echo "Usage: $0 [OPTIONS]"
    echo "Options:"
    echo "  -testTier=VALUE    Specify test tier(s): Tier1, Smoke"
    echo "  -h, -help          Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 -testTier=Tier1"
    echo "  $0 -testTier=Smoke"
    echo "  $0 -testTier=Tier1,Smoke"
    echo ""
    echo "Each tier runs tests from explicit package paths; combined tiers produce one JUnit report."
    exit 0
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -testTier=*)
            PARSED_TEST_TAGS="${1#*=}"
            shift
            ;;
        -h|-help|--help)
            show_usage
            ;;
        *)
            # Collect unknown arguments to pass to gotestsum
            EXTRA_ARGS+=("$1")
            shift
            ;;
    esac
done

# Set TEST_TAGS only from command line arguments
TEST_TAGS="$PARSED_TEST_TAGS"

# If no TEST_TAGS provided via command line, show usage and exit
if [[ -z "$TEST_TAGS" ]]; then
    echo "Info: No test tier specified."
    echo ""
    show_usage
fi

REGEX_PARTS=()
TEST_PACKAGES=()
SELECTED_TIERS=()

IFS=',' read -ra TIER_LIST <<< "$TEST_TAGS"
for TIER in "${TIER_LIST[@]}"; do
    # trim leading/trailing whitespace
    TIER="${TIER#"${TIER%%[![:space:]]*}"}"
    TIER="${TIER%"${TIER##*[![:space:]]}"}"
    [[ -z "$TIER" ]] && continue
    case "$TIER" in
        Tier1|Smoke)
            if [[ "$TIER" == "Tier1" ]]; then
                echo "Adding Tier1 kuberay e2e tests (including autoscaler, packages: ${TIER_PACKAGES[$TIER]})"
            else
                echo "Adding $TIER kuberay e2e tests (packages: ${TIER_PACKAGES[$TIER]})"
            fi
            REGEX_PARTS+=("${TIER_REGEX[$TIER]}")
            SELECTED_TIERS+=("$TIER")
            read -ra tier_pkgs <<< "${TIER_PACKAGES[$TIER]}"
            for pkg in "${tier_pkgs[@]}"; do
                [[ -z "$pkg" ]] && continue
                already_added=false
                for existing in "${TEST_PACKAGES[@]}"; do
                    if [[ "$existing" == "$pkg" ]]; then
                        already_added=true
                        break
                    fi
                done
                if [[ "$already_added" == false ]]; then
                    TEST_PACKAGES+=("$pkg")
                fi
            done
            ;;
        Sanity)
            echo "Warning: 'Sanity' tier is no longer supported. Use 'Tier1' or 'Smoke'."
            echo ""
            show_usage
            ;;
        *)
            echo "Info: Invalid test tier '$TIER'. Supported tiers: Tier1, Smoke."
            echo ""
            show_usage
            ;;
    esac
done

if [[ ${#REGEX_PARTS[@]} -eq 0 ]]; then
    echo "Error: No valid test tiers resolved."
    show_usage
fi

if [[ ${#TEST_PACKAGES[@]} -eq 0 ]]; then
    echo "Error: No test packages resolved for selected tiers."
    show_usage
fi

TEST_RUN_REGEX="^($(IFS='|'; echo "${REGEX_PARTS[*]}"))$"

TEST_TIMEOUT="30m"
for tier in "${SELECTED_TIERS[@]}"; do
    if [[ "$tier" == "Tier1" ]]; then
        TEST_TIMEOUT="60m"
        break
    fi
done

echo "Selected tiers: ${SELECTED_TIERS[*]}"
echo "Test packages: ${TEST_PACKAGES[*]}"
echo "Running e2e tests matching: $TEST_RUN_REGEX"
echo "Test timeout: $TEST_TIMEOUT"
echo "Test output directory: $OUTPUT_PARENT"

# Run tests with junit XML output (single invocation across all packages)
gotestsum --format standard-verbose --junitfile "${OUTPUT_PARENT}/xunit_report.xml" --junitfile-testsuite-name short --junitfile-testcase-classname relative -- -timeout "$TEST_TIMEOUT" -run "$TEST_RUN_REGEX" "${TEST_PACKAGES[@]}" -p 1 -parallel 1 "${EXTRA_ARGS[@]}"
