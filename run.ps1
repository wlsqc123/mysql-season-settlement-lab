#requires -Version 7.0
[CmdletBinding()]
param(
 [ValidateSet('SelfTest','Smoke','Boundary','Faults','Matrix','Report','Diagnose','Latency','Extended','Fixed','Swap')][string]$Stage='Smoke',
 [ValidateSet('mysql','sqlite')][string]$Engine='mysql',
 [int]$Guilds=100000,[int]$Repeats=0,[int]$Rps=50,[int]$Workers=12,
 [switch]$AllowLabFaults,[string]$Folder,[switch]$ReuseMatrix
)
$ErrorActionPreference='Stop'
$lab=$PSScriptRoot
function Assert-Native {if($LASTEXITCODE -ne 0){throw "Process exited $LASTEXITCODE"}}
function Invoke-RootQuery([string]$Query,[string]$Service='primary'){
 $Query | docker compose exec -T $Service sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B'
 Assert-Native
}
function Invoke-Trial([string]$Label,[int]$Count,[string]$Path,[int]$Batch,[string]$Fault='',[int]$PauseMS=0){
 $project="settlement-"+[guid]::NewGuid().ToString("N")
 $out=Join-Path $Folder $Label
 if($ReuseMatrix -and $Stage -eq 'Matrix' -and (Test-Path "$out/replica-audit.tsv")){
   Write-Host "Already verified $Label"
   return
 }
 $up=$false
 try{
 if($Engine -eq 'mysql'){
 $env:COMPOSE_PROJECT_NAME=$project
 $env:COMPOSE_FILE=(Join-Path $lab docker-compose.yml)+[IO.Path]::PathSeparator+(Join-Path $PSScriptRoot compose.settlement.yml)
 foreach($key in 'LAB_PRIMARY_ROOT_PASSWORD','LAB_REPLICA_ROOT_PASSWORD','LAB_MYSQL_PASSWORD','LAB_REPLICATION_PASSWORD','SETTLE_TOKEN'){
 Set-Item "Env:$key" ([guid]::NewGuid().ToString('N'))
 }
 if($Stage -eq 'Fixed'){$env:COMPOSE_FILE+=[IO.Path]::PathSeparator+(Join-Path $lab 'compose.fixed.yml')}
 $resolved=docker compose config --format json | ConvertFrom-Json
 Assert-Native
 if($resolved.name -ne $project -or $resolved.volumes.'primary-data'.name -notlike "$project*" -or $resolved.volumes.'replica-data'.name -notlike "$project*"){throw "Isolation check failed"}
 $up=$true
 docker compose up -d --wait primary replica
 Assert-Native
 & (Join-Path $lab workload/verify-payout.ps1)
 & (Join-Path $lab workload/verify-replication.ps1)
 $env:SETTLE_PRIMARY=((docker compose port primary 3306) -split ':')[-1]
 $env:SETTLE_REPLICA=((docker compose port replica 3306) -split ':')[-1]
 Invoke-RootQuery "CREATE TABLE ops_lab.settlement_guard(token VARCHAR(64)); INSERT INTO ops_lab.settlement_guard VALUES('$env:SETTLE_TOKEN'); CREATE USER 'settle_reader'@'%' IDENTIFIED BY '$env:LAB_MYSQL_PASSWORD'; GRANT SELECT ON ops_lab.* TO 'settle_reader'@'%';"
 if($Stage -in 'Diagnose','Latency','Extended','Fixed'){
 Invoke-RootQuery "GRANT SELECT ON performance_schema.global_status TO 'ops_lab'@'%'; GRANT SELECT ON performance_schema.data_lock_waits TO 'ops_lab'@'%'; GRANT SELECT ON performance_schema.replication_connection_status TO 'settle_reader'@'%';"
 }
 $gtid=Invoke-RootQuery 'SELECT HEX(@@GLOBAL.gtid_executed);'
 if((Invoke-RootQuery "SELECT WAIT_FOR_EXECUTED_GTID_SET(CONVERT(UNHEX('$gtid') USING ascii),60);" replica) -ne '0'){throw 'Replica not ready'}
 }
 if($Stage -eq 'Fixed'){
 Invoke-RootQuery "SET sql_log_bin=0; UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='events_statements_history_long'; UPDATE performance_schema.setup_instruments SET ENABLED='YES',TIMED='YES' WHERE NAME IN ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file','statement/sql/commit'); GRANT SELECT ON performance_schema.file_summary_by_event_name TO 'ops_lab'@'%';"
 $env:SETTLE_TRACE='split'
 & $exe probe $out $Batch $PauseMS
 Assert-Native
 Invoke-RootQuery "SELECT THREAD_ID,EVENT_ID,TIMER_START,TIMER_END,TIMER_WAIT FROM performance_schema.events_statements_history_long WHERE EVENT_NAME='statement/sql/commit' ORDER BY THREAD_ID,EVENT_ID" |Set-Content "$out/server.tsv"
 Assert-Native
 Invoke-RootQuery "SELECT VERSION(),@@global.sync_binlog,@@global.innodb_flush_log_at_trx_commit,@@innodb_buffer_pool_size,@@transaction_isolation" |Set-Content "$out/settings.tsv"
 Assert-Native
 return
 }
 $opts=@('run','-out',$out,'-engine',$Engine,'-n',$Count,'-path',$Path,'-b',$Batch,'-workers',$Workers)
 if($Stage -eq 'Latency'){
    $env:SETTLE_TRACE=if($Label -like 'Split-*'){'split'}else{'auto'}
    $opts+=@('-warm',10,'-base',20,'-tail',5,'-rps',50,'-observe')
    if($Label -like 'Paced-*'){$opts+=@('-pause',180)}
 }
 elseif($Stage -eq 'Extended'){
   $opts+=@('-warm',60,'-base',60,'-tail',30,'-rps',$Rps)
   if($Label -notlike 'Off-*'){$opts+='-observe'}
 }
 elseif($Stage -eq 'Matrix'){$opts+=@('-warm',60,'-base',60,'-tail',30,'-rps',$Rps)}
 elseif($Stage -eq 'Diagnose'){$opts+=@('-rps',$Rps,'-base',2,'-tail',1);if($Engine -eq 'mysql'){$opts+='-observe'}}
 else{$opts+='-pay'}
 if($Fault){$opts+=@('-fault',$Fault,'-allow-lab-faults','-rps',$Rps)}
 & $exe @opts
 $rc=$LASTEXITCODE
 if($Engine -eq 'mysql' -and (Test-Path $out)){
 Invoke-RootQuery (Get-Content -Raw sql/observe.sql) | Set-Content "$out/mysql.tsv"
 if($Stage -eq 'Diagnose'){Invoke-RootQuery (Get-Content -Raw sql/diagnose.sql) | Set-Content "$out/diagnose.tsv"}
 Invoke-RootQuery 'SHOW REPLICA STATUS\G' replica | Select-String 'Replica_IO_Running:|Replica_SQL_Running:|Seconds_Behind_Source:|Last_SQL_Errno:' | Set-Content "$out/replica.txt"
 }
 if($rc){throw "Trial failed $Label"}
 & $exe verify $out
 Assert-Native
 if($Engine -eq 'mysql'){
 $audit=Get-Content -Raw sql/audit.sql
 $source=@(Invoke-RootQuery $audit primary)
 $copy=@(Invoke-RootQuery $audit replica)
 $source | Set-Content "$out/primary-audit.tsv"
 $copy | Set-Content "$out/replica-audit.tsv"
 if($source.Count -ne 9 -or ($source -join "`n") -cne ($copy -join "`n") -or $source[7] -ne "wrong_balance`t0"){throw "Independent audit failed $Label"}
 }
 }finally{
 if($up -and $env:COMPOSE_PROJECT_NAME -eq $project -and $project -match '^settlement-[a-f0-9]{32}$'){
 docker compose -p $project down -v
 Assert-Native
 }
 }
}
$vars=@('SETTLE_TRACE','COMPOSE_PROJECT_NAME','COMPOSE_FILE','LAB_PRIMARY_ROOT_PASSWORD','LAB_REPLICA_ROOT_PASSWORD','LAB_MYSQL_PASSWORD','LAB_REPLICATION_PASSWORD','SETTLE_TOKEN','SETTLE_PRIMARY','SETTLE_REPLICA')
$old=@{};foreach($key in $vars){$old[$key]=[Environment]::GetEnvironmentVariable($key)}
Push-Location $PSScriptRoot
try{
 $env:SETTLE_TRACE='auto'
 if($Stage -eq 'Report'){python src/report.py $Folder;Assert-Native;return}
 if($Stage -in 'Smoke','Faults' -and !$AllowLabFaults){throw 'Use -AllowLabFaults for isolated child termination'}
 if(!$Folder){$Folder="evidence/$Engine-$Stage-"+(Get-Date -Format yyyyMMdd-HHmmss)}
 if($Stage -ne 'SelfTest'){New-Item -ItemType Directory -Path $Folder | Out-Null}
 if($ReuseMatrix){
   if($Stage -ne 'Matrix' -or $Engine -ne 'mysql' -or $Guilds -ne 100000 -or $Workers -ne 12 -or $Rps -ne 50){throw 'Unexpected matrix parameters'}
   python src/resume_matrix.py $Folder
   Assert-Native
 }
 $exe=Join-Path $PSScriptRoot 'bin/settlelab.exe'
 [void][IO.Directory]::CreateDirectory((Split-Path $exe))
 Push-Location go
 try{
 go build -mod=vendor -buildvcs=false -o $exe .
 Assert-Native
 if($Stage -eq 'SelfTest'){go test -mod=vendor -buildvcs=false ./...;Assert-Native;go vet -mod=vendor ./...;Assert-Native;return}
 }finally{Pop-Location}
 if($Engine -eq 'mysql'){docker version --format '{{.Server.Version}}';Assert-Native}
 switch($Stage){
 Fixed {
   if($Engine -ne 'mysql' -or $Workers -ne 12 -or $Rps -ne 50){throw 'Fixed requires MySQL, 12 workers and 50 RPS'}
   foreach($case in '0-0','1000-0','1000-180','100-0'){
     $b,$ms=$case.Split('-')
     Invoke-Trial $case 100000 C ([int]$b) -PauseMS ([int]$ms)
   }
   python src/check_fixed.py $Folder
   Assert-Native
   return
 }
 Swap {
   if(!$AllowLabFaults -or $Engine -ne 'mysql'){throw 'Swap requires MySQL and -AllowLabFaults'}
   Invoke-Trial F7 203 C 100 F7
   python src/audit_mysql.py $Folder
   Assert-Native
 }
 Latency {
   if($Engine -ne 'mysql' -or $Workers -ne 12 -or $Rps -ne 50){throw 'Latency requires MySQL, 12 workers and 50 RPS'}
   $cases=@('Auto-100','Auto-1000','Paced-1000','Split-100','Split-1000')
   foreach($i in 1..3){
     foreach($j in 0..4){
       $case=$cases[($j+2*($i-1))%5]
       Write-Host "Starting $case-$i"
       Invoke-Trial "$case-$i" 100000 C ([int]($case.Split('-')[1]))
     }
   }
   python src/verify_latency.py $Folder
   Assert-Native
   python src/check_latency.py $Folder
   Assert-Native
   python src/sampled_io.py $Folder
   Assert-Native
 }
 Extended {
   if(!$AllowLabFaults -or $Engine -ne 'mysql' -or $Rps -ne 50 -or $Workers -ne 12){throw 'Extended requires isolated MySQL and 50 RPS'}
   foreach($i in 1..3){foreach($b in 100,1000){foreach($f in 'F2','F3'){
     Invoke-Trial "Recovery-$b-$f-$i" 100000 C $b $f
   }}}
   foreach($b in 100,1000){foreach($m in 'Off','On'){Invoke-Trial "$m-$b" 100000 C $b}}
   foreach($i in 1..5){
    $order=if($i%2){100,1000}else{1000,100}
    foreach($b in $order){Invoke-Trial "Measured-$b-$i" 100000 C $b}
   }
   python src/verify_extended.py $Folder
   Assert-Native
   python src/analyze_extended.py $Folder --complete
   Assert-Native
   python src/matched_latency.py $Folder
   Assert-Native
 }

 Smoke {Invoke-Trial normal 203 C 100;Invoke-Trial F2 203 C 100 F2}
 Boundary {foreach($n in 0,1,99,100,101,203,1003){Invoke-Trial "E0-$n" $n C 100}}
 Faults {if(!$Repeats){$Repeats=3};foreach($i in 1..$Repeats){foreach($f in 1..6){Invoke-Trial "F$f-$i" 203 C 100 "F$f"}}}
 Diagnose {Invoke-Trial diagnostic $Guilds C 100}
 Matrix {
 if(!$Repeats){$Repeats=5}
 $rng=[Random]::new(20261230)
 foreach($i in 1..$Repeats){
 foreach($case in (@('A','B','10','100','1000','10000') | Sort-Object {$rng.Next()})){
 if($case -eq 'A'){Invoke-Trial "A-$i" $Guilds A 1}
 elseif($case -eq 'B'){Invoke-Trial "B-$i" $Guilds B $Guilds}
 elseif([int]$case -lt $Guilds){Invoke-Trial "C$case-$i" $Guilds C ([int]$case)}
 }
 }
 }
 }
 if($Stage -in 'Extended','Latency'){
   python src/audit_mysql.py $Folder
   Assert-Native
 }
 python src/report.py $Folder
 Assert-Native
}finally{Pop-Location;foreach($key in $vars){[Environment]::SetEnvironmentVariable($key,$old[$key])}}
