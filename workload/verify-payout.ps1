$ErrorActionPreference = 'Stop'
$project = Split-Path $PSScriptRoot -Parent
$query = Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot 'verify_payout.sql')
$client = 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --user="$MYSQL_USER" --batch --raw --skip-column-names "$MYSQL_DATABASE"'

Push-Location $project
try {
    $actual = $query | docker compose exec -T primary sh -c $client
    if ($LASTEXITCODE -ne 0) {
        throw "MySQL verification exited with code $LASTEXITCODE."
    }
} finally {
    Pop-Location
}

$expected = @(
    "initial`t1000"
    "first`tAPPLIED`t1100"
    "retry`tREPLAYED`t1100"
    "before_rollback`t1300"
    "after_rollback`t1100"
    "rolled_back_request_count`t0"
    "committed_request_count`t1"
    "ledger_count_and_delta`t1`t100"
    "balance_matches_ledger`t1"
)

$actual | Write-Output
if (($actual -join "`n") -cne ($expected -join "`n")) {
    throw 'Unexpected payout verification results.'
}
Write-Output 'PASS: payout, retry, rollback, and ledger reconciliation'
