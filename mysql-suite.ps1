#requires -Version 7.0
param([switch]$Quick,[switch]$Resume,[switch]$ContinueMatrix)
$ErrorActionPreference='Stop'
Push-Location $PSScriptRoot
$base="evidence/mysql-suite-"+(Get-Date -Format yyyyMMdd-HHmmss)
New-Item -ItemType Directory -Path $base | Out-Null
try {
  Start-Transcript -Path "$base/session.txt"
  docker version --format '{{.Server.Version}}'
  if($LASTEXITCODE){throw 'Docker server unavailable'}
  $env:PYTHONUTF8='1'
  & ./run.ps1 -Stage SelfTest
  $stages=@('Smoke','Boundary','Faults','Diagnose','Matrix')
  if($Resume){$stages=@('Diagnose','Matrix')}
  if($ContinueMatrix){$stages=@('Matrix')}
  if($Quick){$stages=@('Smoke')}
  foreach($s in $stages){
    Write-Host "Running $s in $base"
    try { & ./run.ps1 -Stage $s -Engine mysql -Folder "$base/$s" -AllowLabFaults -ReuseMatrix:$ContinueMatrix }
    catch {
      if ($s -ne 'Diagnose'){throw}
      $_ | Out-String | Set-Content "$base/diagnose-error.txt"
      Write-Warning 'Diagnose failed. Proceeding with independent matrix.'
      continue
    }
    $expected=@{Smoke=2;Boundary=7;Faults=18;Diagnose=1;Matrix=30}
    $data=@(Get-ChildItem "$base/$s" -File -Recurse -Filter verdict.json)
    if ($data.Count -ne $expected[$s]){throw "Missing results for $s"}
    foreach($v in $data){
      $r=Get-Content -Raw $v.FullName | ConvertFrom-Json
      if($r.Engine -ne 'mysql' -or $r.Status -ne 'PASS' -or !$r.Replica -or !$r.GTID -or $r.Rows -ne $r.N -or $r.Load.errors){throw "Check $($v.FullName)"}
    }
    Set-Content -Path "$base/$s/verified.txt" -Value "$s $($data.Count) trials complete"
  }
  if(Test-Path "$base/diagnose-error.txt"){throw "Diagnose failed, inspect logs"}
  python src/report.py $base
  if($LASTEXITCODE){throw 'Summary check failed'}
  Set-Content "$base/completed.txt" ($stages -join ',')
  Write-Host "Results in $base"
} catch {
  $_ | Out-String | Set-Content "$base/error.txt"
  throw
} finally {Stop-Transcript;Pop-Location}
