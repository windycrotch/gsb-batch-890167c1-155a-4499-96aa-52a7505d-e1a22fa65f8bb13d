#!/usr/bin/env bash
#
# Repeatable local verification of the Pipeline rolling-release behaviour.
#
# The suite runs against a real kube-apiserver + etcd supplied by
# controller-runtime's envtest, so no Docker or full cluster is required.
#
# 1. Provide the envtest binaries. Either point KUBEBUILDER_ASSETS at an
#    existing install:
#
#      export KUBEBUILDER_ASSETS=/path/to/envtest/bin
#
#    or let the script download them into ./bin/envtest via `setup-envtest`
#    (needs network access once):
#
#      make envtest-assets
#
#    The directory must contain kube-apiserver, etcd and kubectl (the .exe
#    variants on Windows are accepted too).
#
# 2. Run:
#
#      ./hack/verify.sh
#
# Set VERIFY_VERBOSE=1 to stream the full test output.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -z "${KUBEBUILDER_ASSETS:-}" && -d "${ROOT}/bin/envtest" ]]; then
  KUBEBUILDER_ASSETS="${ROOT}/bin/envtest"
fi

if [[ -z "${KUBEBUILDER_ASSETS:-}" ]]; then
  echo "KUBEBUILDER_ASSETS is not set." >&2
  echo "Point it at a directory containing kube-apiserver, etcd and kubectl," >&2
  echo "or run 'make envtest-assets' first (see hack/verify.sh header)." >&2
  exit 2
fi

if [[ ! -x "${KUBEBUILDER_ASSETS}/kube-apiserver" && ! -x "${KUBEBUILDER_ASSETS}/kube-apiserver.exe" ]]; then
  echo "No kube-apiserver found under KUBEBUILDER_ASSETS=${KUBEBUILDER_ASSETS}" >&2
  exit 2
fi
export KUBEBUILDER_ASSETS

VERBOSITY=""
if [[ "${VERIFY_VERBOSE:-0}" == "1" ]]; then
  VERBOSITY="-v"
fi

# envtest on Windows cannot signal the kube-apiserver/etcd it spawned, so the
# processes outlive the test run. Clean them up so repeated runs do not
# accumulate control planes.
cleanup_envtest() {
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*)
      taskkill //F //IM kube-apiserver.exe >/dev/null 2>&1 || true
      taskkill //F //IM etcd.exe >/dev/null 2>&1 || true
      ;;
  esac
}
trap cleanup_envtest EXIT

echo "==> Building the operator and tests"
go build ./...
go vet ./...

echo "==> Running resource unit tests (hashing, naming, strategy, templating)"
go test ./internal/pkg/resource/ -count=1 ${VERBOSITY}

echo "==> Running controller unit tests (status decision helpers)"
go test ./internal/controller/ -count=1 ${VERBOSITY} \
  -run 'TestDeploymentConverged|TestDeploymentFailureReason|TestRolloutExpired|TestRolloutTimeoutDefault'

echo "==> Running rolling-release acceptance tests (envtest)"
echo "    TestRolloutNormal    A1/A7 controlled rollout, availability never < desired-1 or 0"
echo "    TestRolloutFailure   A2/A3 bounded failure detection, stable failed phase"
echo "    TestDeletionCleanup  A4/A8 cleanup on delete, including mid-rollout"
echo "    TestConcurrentUpdate A5 latest-submit consistency"
echo "    TestRolloutBudget    A6 latency P95<=2s, convergence P95<=5s, heap growth<=64MB"
go test ./internal/controller/ -count=1 -timeout 20m ${VERBOSITY} \
  -run 'TestRolloutNormal|TestRolloutFailure|TestDeletionCleanup|TestConcurrentUpdate|TestRolloutBudget'

echo "==> All verification tests passed"
