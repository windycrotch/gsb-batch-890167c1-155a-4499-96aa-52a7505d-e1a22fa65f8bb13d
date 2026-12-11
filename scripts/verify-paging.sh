#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Local verification helper for LDAP paged results (RFC 2696).
#
# Runs the deterministic test suite which covers the normal, concurrent and
# abandon paths. No external directory or network access is required.
#
# Usage:
#   scripts/verify-paging.sh          # unit + end-to-end tests (includes perf)
#   scripts/verify-paging.sh --short  # skip the performance/memory test

set -eu

cd "$(dirname "$0")/.."

GO="${GO:-go}"

if [ "${1:-}" = "--short" ]; then
	SHORT="-short"
	shift
else
	SHORT=""
fi

echo "==> paging store unit tests (race detector)"
"$GO" test ./server/handler/ldif/ -run 'TestPaging|TestNewPaging' -race -count=1

echo "==> paging end-to-end tests (race detector)"
"$GO" test ./server/handler/ldif/ -run 'TestPagingEndToEnd' -race -count=1 -v $SHORT

if [ -z "$SHORT" ]; then
	echo "==> paging performance and memory bounds"
	"$GO" test ./server/handler/ldif/ -run 'TestPagingEndToEndPerformanceAndMemory' -count=1 -v
fi

echo "==> paging verification passed"
