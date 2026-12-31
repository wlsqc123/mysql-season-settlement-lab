param([switch]$StatusOnly)

$ErrorActionPreference = 'Stop'
$project = Split-Path $PSScriptRoot -Parent

function Invoke-LabSql([string]$Service, [string]$Sql, [switch]$AppUser, [switch]$Vertical) {
    $client = 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --protocol=SOCKET --user=root --batch --raw --skip-column-names'
    if ($AppUser) {
        $client = 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --protocol=SOCKET --user="$MYSQL_USER" --batch --raw --skip-column-names "$MYSQL_DATABASE"'
    }
    if ($Vertical) {
        $client += ' --column-names --vertical'
    }
    $Sql | docker compose exec -T $Service sh -c $client
    if ($LASTEXITCODE -ne 0) { throw "SQL command failed on $Service (exit $LASTEXITCODE)." }
}

function Write-ReplicaStatus([string]$Status) {
    $Status -split "`n" | Where-Object {
        $_ -match '^\s*(Replica_IO_Running|Replica_SQL_Running|Seconds_Behind_Source|Auto_Position|Last_IO_Errno|Last_IO_Error|Last_SQL_Errno|Last_SQL_Error|Retrieved_Gtid_Set|Executed_Gtid_Set):'
    }
}

Push-Location $project
try {
    if (-not $StatusOnly) {
        $password = $env:LAB_REPLICATION_PASSWORD
        if (-not $password) { $password = 'ops-lab-replication-local' }
        if ($password -cnotmatch '\A[A-Za-z0-9_-]{1,32}\z') {
            throw 'LAB_REPLICATION_PASSWORD must contain 1-32 letters, digits, underscores, or hyphens.'
        }
    }

    $status = (Invoke-LabSql replica 'SHOW REPLICA STATUS;' -Vertical) -join "`n"
    if ($StatusOnly) {
        if (-not $status) { throw 'Replica returned no replication channel.' }
        Write-ReplicaStatus $status
        return
    }

    if (-not $status) {
        $purged = Invoke-LabSql primary "SELECT @@GLOBAL.gtid_purged <> '';"
        if ($purged -ne '0') {
            throw 'Primary has purged GTIDs. Seed the new replica from a consistent backup before attaching it.'
        }

        Invoke-LabSql primary @"
SET SESSION sql_log_bin = 0;
CREATE USER IF NOT EXISTS 'ops_repl'@'%' IDENTIFIED BY '$password' REQUIRE SSL;
ALTER USER 'ops_repl'@'%' IDENTIFIED BY '$password' REQUIRE SSL;
GRANT REPLICATION SLAVE ON *.* TO 'ops_repl'@'%';
"@

        Invoke-LabSql replica @"
SET PERSIST super_read_only = ON;
CHANGE REPLICATION SOURCE TO
    SOURCE_HOST = 'primary', SOURCE_PORT = 3306,
    SOURCE_USER = 'ops_repl', SOURCE_PASSWORD = '$password',
    SOURCE_SSL = 1, SOURCE_AUTO_POSITION = 1;
START REPLICA;
"@
    } else {
        if ($status -notmatch '(?m)^\s*Source_Host: primary\r?$' -or
            $status -notmatch '(?m)^\s*Source_Port: 3306\r?$' -or
            $status -notmatch '(?m)^\s*Source_User: ops_repl\r?$' -or
            $status -notmatch '(?m)^\s*Auto_Position: 1\r?$') {
            throw 'Replica points to an unexpected source or does not use GTID auto-positioning.'
        }
        Invoke-LabSql replica 'SET PERSIST super_read_only = ON;'
        if ($status -match '(?m)^\s*Replica_(IO|SQL)_Running: No\r?$') {
            Invoke-LabSql replica 'START REPLICA;'
        }
    }

    $requestId = [guid]::NewGuid().ToString()
    $fixture = @(Invoke-LabSql primary @"
INSERT INTO accounts (balance) VALUES (1000);
SET @account_id = LAST_INSERT_ID();
CALL apply_payout('$requestId', @account_id, 100, @result);
SELECT @result, HEX(@@GLOBAL.gtid_executed);
"@ -AppUser)
    if ($fixture.Count -ne 1 -or $fixture[0] -cnotmatch '\AAPPLIED\t([0-9A-F]+)\z') {
        throw "Expected a committed payout and a nonempty Primary GTID set for $requestId."
    }
    $gtidHex = $Matches[1]

    $applied = Invoke-LabSql replica "SELECT WAIT_FOR_EXECUTED_GTID_SET(CONVERT(UNHEX('$gtidHex') USING ascii), 30);"
    Write-Output "GTID wait result: $applied"
    $status = (Invoke-LabSql replica 'SHOW REPLICA STATUS;' -Vertical) -join "`n"
    if (-not $status) { throw "Replica returned no replication channel. Request: $requestId." }
    Write-ReplicaStatus $status
    if ($applied -ne '0' -or
        $status -notmatch '(?m)^\s*Replica_IO_Running: Yes\r?$' -or
        $status -notmatch '(?m)^\s*Replica_SQL_Running: Yes\r?$') {
        throw "Replica did not reach the Primary GTID or one replication thread is unhealthy. Request: $requestId."
    }

    $readPayout = @"
SELECT r.account_id, a.balance, r.amount, r.status, l.ledger_id, l.delta
FROM ops_lab.payout_requests AS r
JOIN ops_lab.accounts AS a ON a.account_id = r.account_id
JOIN ops_lab.payout_ledger AS l ON l.request_id = r.request_id AND l.account_id = r.account_id
WHERE r.request_id = '$requestId';
"@
    $primaryRow = @(Invoke-LabSql primary $readPayout -AppUser)
    $replicaRow = @(Invoke-LabSql replica $readPayout)
    if ($primaryRow.Count -ne 1 -or $primaryRow[0] -cnotmatch '\A[0-9]+\t1100\t100\tAPPLIED\t[0-9]+\t100\z' -or
        $replicaRow.Count -ne 1 -or $replicaRow[0] -cne $primaryRow[0]) {
        throw "Primary and Replica payout rows failed reconciliation for $requestId."
    }
    Write-Output "PASS: GTID applied and payout reconciled on both nodes ($requestId)"
    Write-Output "account_id`tbalance`tamount`tstatus`tledger_id`tdelta"
    Write-Output $replicaRow[0]
} finally {
    Pop-Location
}
