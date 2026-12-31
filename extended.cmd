@echo off
setlocal
set "PWSH=%ProgramFiles%\PowerShell\7\pwsh.exe"
if not exist "%PWSH%" set "PWSH=pwsh.exe"
cd /d "%~dp0" || exit /b 1
if not exist evidence mkdir evidence
"%PWSH%" -NoProfile -Command "$ErrorActionPreference='Stop'; docker version --format '{{.Server.Version}}'; if($LASTEXITCODE){throw 'Docker unavailable'}; $f='evidence/extended-'+(Get-Date -Format yyyyMMdd-HHmmss); Start-Transcript -Path ($f+'.log'); try { & ./run.ps1 -Stage Extended -AllowLabFaults -Folder $f; Write-Host 'Completed all 26 trials' } finally {Stop-Transcript}"
exit /b %errorlevel%
