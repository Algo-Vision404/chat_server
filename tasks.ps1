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
    'matrix'        { go run -tags faultinject ./cmd/faultmatrix }
    'demo-recovery' { go run -tags faultinject ./cmd/demorecovery }
    'loadtest'      { go run ./cmd/loadgen -users 500 -duration 60s }
    default         { throw "unknown target '$Target'" }
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
