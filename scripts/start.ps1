param([switch]$Stop, [switch]$NoBrowser)
$ErrorActionPreference = "Stop"
Set-Location -LiteralPath (Split-Path $PSScriptRoot -Parent)
. "$PSScriptRoot/images.ps1"
. "$PSScriptRoot/sql-start.ps1"
. "$PSScriptRoot/reset-storage.ps1"

function Check-Exit($step) {
    if ($LASTEXITCODE -ne 0) { throw "$step failed. Inspect docker compose ps -a and docker compose logs --tail 40." }
}
function Get-Model {
    $json = docker compose config --format json
    Check-Exit "Compose configuration"
    return (($json -join [Environment]::NewLine) | ConvertFrom-Json)
}
function Get-Engine {
    try {
        $id = docker info --format '{{.ID}}' 2>$null
        if ($LASTEXITCODE -eq 0) { return $id }
    } catch {}
}
function Lock-Project {
    while (!$script:lockFile) {
        try { $script:lockFile = [IO.File]::Open($lockPath, 'OpenOrCreate', 'ReadWrite', 'None') }
        catch [IO.IOException] {
            if (!(Test-Path $lockPath)) { throw }
            Start-Sleep -Milliseconds 500
        }
    }
}
function Unlock-Project {
    if ($script:lockFile) { $script:lockFile.Dispose(); $script:lockFile = $null }
}

try {
    Write-Host "Restaurant Kitchen Order Monitoring"
    Get-Command docker -ErrorAction Stop | Out-Null
    docker compose version
    Check-Exit "Docker Compose"
    $engine = Get-Engine
    if (!$engine -and !$Stop -and $env:OS -eq 'Windows_NT') {
        Start-Process (Join-Path $env:ProgramFiles 'Docker\Docker\Docker Desktop.exe')
        $deadline = (Get-Date).AddMinutes(3)
        do { Start-Sleep 3; $engine = Get-Engine } until ($engine -or (Get-Date) -gt $deadline)
    }
    if (!$engine) { throw "Start Docker's Linux container engine, then run the launcher again." }

    # Resolve project and volume names before generating any local credentials.
    $original = $env:MSSQL_SA_PASSWORD
    try {
        if (!$original -and !(Test-Path '.env')) { $env:MSSQL_SA_PASSWORD = 'project-name-lookup' }
        $model = Get-Model
    } finally { $env:MSSQL_SA_PASSWORD = $original }
    $name = $model.name
    $key = ($engine -replace '[^a-zA-Z0-9-]', '') + "-$name"
    $stateDir = Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) "RestaurantKitchen/$key"
    $null = [IO.Directory]::CreateDirectory($stateDir)
    $lockPath = Join-Path $stateDir 'operation.lock'
    Lock-Project
    $owner = Join-Path $stateDir 'launcher'
    $pending = Join-Path $stateDir 'reset-clearing'
    $starting = Join-Path $stateDir 'reset-starting'
    if ($Stop) {
        [IO.File]::WriteAllText($owner, '')
        if (!$original -and !(Test-Path '.env')) { $env:MSSQL_SA_PASSWORD = 'stop-only' }
        docker compose stop
        Check-Exit "Stop project"
        return
    }
    Initialize-Login $model
    $model = Get-Model
    Prepare-Images $model $stateDir

    $control = Join-Path $PWD ".local/control-$name"
    $null = [IO.Directory]::CreateDirectory($control)
    $listener = Join-Path $control 'listener'
    $busy = Join-Path $control 'resetting'
    $openBrowser = !$NoBrowser
    while ($true) {
        [IO.File]::WriteAllText($owner, '')
        [IO.File]::Delete($listener)
        if (Test-Path $pending) {
            [IO.File]::WriteAllText($busy, '')
            Write-Host "[reset] Removing containers and data volumes for $name..."
            Clear-ProjectStorage $model
            [IO.File]::Move($pending, $starting)
        }
        $resetting = Test-Path $starting
        if ($resetting) { [IO.File]::WriteAllText($busy, '') }
        docker compose up -d --no-build --pull never kafka nifi sql
        Check-Exit "Start Kafka, NiFi and SQL Server"
        Wait-Sql
        docker compose up -d --no-build --pull never --wait --wait-timeout 600
        Check-Exit "Service startup"
        $checks = @()
        if ($resetting) { $checks += '--empty' }
        docker compose exec -T dashboard python -m scripts.readiness @checks
        Check-Exit "Pipeline readiness"
        $pages = [ordered]@{"Dashboard"="http://localhost:8501"; "NiFi canvas"="http://localhost:8081/nifi/";
                            "Spark application"="http://localhost:4040"; "Kafka UI"="http://localhost:8085"}
        foreach ($entry in $pages.GetEnumerator()) {
            $response = Invoke-WebRequest -UseBasicParsing -TimeoutSec 15 -Uri $entry.Value
            Write-Host ("[OK] {0}   {1}   HTTP {2}" -f $entry.Key,$entry.Value,$response.StatusCode)
        }
        [IO.File]::Delete($starting)
        [IO.File]::Delete($busy)
        $token = [guid]::NewGuid().ToString()
        $request = Join-Path $control "request-$token"
        [IO.File]::WriteAllText($owner, $token)
        [IO.File]::WriteAllText($listener, $token)
        Write-Host "SQL Server (SSMS)   localhost,1433   RestaurantDB"
        Write-Host "Ready. Keep this window open for Reset All. Use Stop_Project.bat to stop."
        if ($openBrowser) { Start-Process $pages.Dashboard; $openBrowser = $false }
        Unlock-Project
        while ((Test-Path $owner) -and [IO.File]::ReadAllText($owner) -eq $token -and !(Test-Path $request)) {
            [IO.File]::SetLastWriteTimeUtc($listener, [datetime]::UtcNow)
            Start-Sleep 2
        }
        Lock-Project
        if (!(Test-Path $owner) -or [IO.File]::ReadAllText($owner) -ne $token) { return }
        # Only the currently displayed confirmation can request deletion. Rotate its token after use.
        [IO.File]::WriteAllText($pending, '')
        [IO.File]::Delete($request)
    }
} catch {
    Write-Error $_ -ErrorAction Continue
    exit 1
} finally {
    Unlock-Project
}
