@echo off
setlocal
cd /d "%~dp0"
echo End the simulation and wait for Completed in the dashboard to finalize a report.
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\start.ps1" -Stop
set "result=%ERRORLEVEL%"
pause
exit /b %result%
