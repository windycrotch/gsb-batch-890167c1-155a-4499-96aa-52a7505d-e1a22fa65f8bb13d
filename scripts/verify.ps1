# Repeatable acceptance sample for idempotent packaging triggers.
# Usage: powershell -File scripts/verify.ps1 [-Requests 500] ...
$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

go run ./cmd/verify @args
exit $LASTEXITCODE
