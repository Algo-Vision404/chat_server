# Task 5 demo: run the crash-injection matrix and print pass/fail per row.
# Requires Postgres (docker compose up -d).
$ErrorActionPreference = 'Continue'
$out = go test -count=1 -tags faultinject -run 'TestFaultMatrix' -v ./internal/gateway/ 2>&1 | Out-String

$rows = [regex]::Matches($out, '--- (PASS|FAIL): TestFaultMatrix/(\S+) \(([\d.]+)s\)')
if ($rows.Count -eq 0) { Write-Output $out; exit 1 }

"{0,-6} {1,-62} {2}" -f 'RESULT', 'SCENARIO', 'TIME'
foreach ($r in $rows) {
    $name = $r.Groups[2].Value -replace '^\d+_', '' -replace '_', ' '
    "{0,-6} {1,-62} {2}s" -f $r.Groups[1].Value, $name, $r.Groups[3].Value
}
$failed = ($rows | Where-Object { $_.Groups[1].Value -eq 'FAIL' }).Count
if ($failed -gt 0) { Write-Output "`n$failed row(s) failed:`n$out"; exit 1 }
"`nall $($rows.Count) rows passed"
