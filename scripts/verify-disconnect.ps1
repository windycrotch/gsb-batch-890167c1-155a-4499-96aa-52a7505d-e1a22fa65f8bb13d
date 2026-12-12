# Reproducible verification for the disconnect / migration convergence work.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\verify-disconnect.ps1 [-Repeat 3]
param(
    [int]$Repeat = 3
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "== go build ./... =="
go build ./...
if ($LASTEXITCODE -ne 0) { throw "go build failed" }

Write-Host "== go vet (changed packages) =="
go vet ./channel ./mnet ./world ./login ./cashshop ./common
if ($LASTEXITCODE -ne 0) { throw "go vet failed" }

Write-Host "== probe: TestDisconnectConvergence x$Repeat =="
for ($i = 1; $i -le $Repeat; $i++) {
    Write-Host "-- convergence run $i/$Repeat --"
    go test ./channel -run TestDisconnectConvergence -count=1 -v
    if ($LASTEXITCODE -ne 0) { throw "TestDisconnectConvergence failed on run $i" }
}

Write-Host "== probe: TestDisconnectBudget =="
go test ./channel -run TestDisconnectBudget -count=1 -v
if ($LASTEXITCODE -ne 0) { throw "TestDisconnectBudget failed" }

Write-Host "== full test suite =="
go test ./... -count=1
if ($LASTEXITCODE -ne 0) { throw "go test ./... failed" }

Write-Host "== local sample lab =="
go run ./cmd/disconnectlab
if ($LASTEXITCODE -ne 0) { throw "disconnectlab failed" }

Write-Host "ALL VERIFICATION STEPS PASSED"
