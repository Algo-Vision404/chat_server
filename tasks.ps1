# PowerShell equivalent of the Makefile targets.
# Usage: ./tasks.ps1 <target>
param([Parameter(Mandatory = $true)][string]$Target)

$ErrorActionPreference = 'Stop'
switch ($Target) {
    'db-up'         { docker compose up -d --wait }
    'db-down'       { docker compose down }
    'run'           { go run ./cmd/chatserver }
    'build'         { go build -o bin/chatserver.exe ./cmd/chatserver }
    'vet'           { go vet ./...; go vet -tags faultinject ./... }
    'test'          { go test -count=1 ./... }
    'test-fault'    { go test -count=1 -tags faultinject ./... }
    'test-crash'    { go test -count=1 -tags faultinject -run Crash -v ./test/crash/ }
    'matrix'        { ./scripts/faultmatrix.ps1 }
    'demo-recovery' { go run ./cmd/demorecovery }
    'demo-receipts' { go run ./cmd/demo receipts }
    'demo-edits'    { go run ./cmd/demo edits }
    'demo-typing'   { go run ./cmd/demo typing }
    'demo-presence' { go run ./cmd/demo presence }
    'demo-limits'   { go run ./cmd/demo limits }
    'demo-shutdown' { go run ./cmd/demo shutdown }
    'loadtest'      { go run ./cmd/loadgen -users 500 -duration 60s -db-pool 32 }
    'loadtest-2n'   { go run ./cmd/loadgen -users 500 -duration 60s -nodes 2 -db-pool 16 }
    default         { throw "unknown target '$Target'" }
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
