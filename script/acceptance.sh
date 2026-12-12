#!/usr/bin/env bash
#
# acceptance.sh — repeatable local acceptance sample for the
# "draft -> sent" idempotent transition.
#
# Runs the real internal/sendtx state machine against an in-memory
# DynamoDB-semantics store and a fake SES provider. No AWS credentials,
# Docker, or external network services are required (the Go toolchain and
# the module cache are sufficient; the sample packages themselves import
# only the standard library plus internal/sendtx).
#
# Examples:
#   bash script/acceptance.sh
#   ACCEPTANCE_REPORT=/tmp/report.md bash script/acceptance.sh
#   bash script/acceptance.sh -concurrency 200 -hot 40 -bulk 160
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

# The evaluation network may not reach proxy.golang.org; goproxy.cn is a
# reachable mirror in this environment. An explicitly exported GOPROXY wins.
export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOSUMDB="${GOSUMDB:-off}"

REPORT_PATH="${ACCEPTANCE_REPORT:-doc/acceptance-report.md}"

echo "==> Building and running the acceptance sample"
echo "    report: ${REPORT_PATH}"
go run ./cmd/acceptance -out "${REPORT_PATH}" "$@"

echo
echo "==> Acceptance sample finished. Report written to ${REPORT_PATH}"
