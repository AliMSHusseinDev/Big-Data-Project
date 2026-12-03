function Initialize-Login($model) {
    if (Test-Path -LiteralPath '.env') { return }
    $password = $env:MSSQL_SA_PASSWORD
    # Compose can find the old SQL container by project label even after a ZIP moves.
    $ids = @(docker ps -aq --filter "label=com.docker.compose.project=$($model.name)" --filter "label=com.docker.compose.service=sql")
    Check-Exit "Find existing SQL container"
    if (!$password -and $ids.Count -eq 1) {
        $container = (docker inspect $ids[0] | ConvertFrom-Json)[0]
        Check-Exit "Inspect existing SQL container"
        $line = $container.Config.Env | Where-Object { $_ -like 'MSSQL_SA_PASSWORD=*' } | Select-Object -First 1
        if ($line) {
            $password = $line.Substring('MSSQL_SA_PASSWORD='.Length)
            Write-Host "Recovering this project's SQL login from its existing container."
        }
    }
    if (!$password) {
        $volumes = @(docker volume ls --format '{{.Name}}')
        Check-Exit "Find existing SQL storage"
        if ($volumes -contains $model.volumes.'sql-data'.name) {
            throw "Existing SQL storage found. Copy the original .env into this folder or supply its MSSQL_SA_PASSWORD, then restart."
        }
        $bytes = New-Object byte[] 20
        $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
        $password = 'K9a!' + ([BitConverter]::ToString($bytes)).Replace('-','')
    }
    if ($password -match '[\r\n]') { throw "Restore the original .env for this SQL login." }
    $escaped = $password.Replace('\', '\\').Replace('"', '\"').Replace('$', '$$')
    [IO.File]::WriteAllText((Join-Path $PWD '.env'), 'MSSQL_SA_PASSWORD="' + $escaped + '"' + [Environment]::NewLine)
}

function Wait-Sql {
    $id = docker compose ps -aq sql
    Check-Exit "Find SQL container"
    if (!$id) { throw "SQL container was not created. Run docker compose logs --tail 40 sql." }
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt 600) {
        $state = docker inspect --format '{{json .State}}' $id | ConvertFrom-Json
        Check-Exit "SQL health inspection"
        if ($state.Health.Status -eq 'healthy' -and $state.Running) {
            Write-Host "[ready] SQL Server accepted a login and SELECT 1."
            return
        }
        $probes = @($state.Health.Log | Select-Object -Last 2)
        if ($probes.Count -eq 2 -and @($probes | Where-Object { $_.Output -match 'Login failed|18456' }).Count -eq 2) {
            throw "SQL Server rejected the configured sa password twice. Restore the .env from the folder that created this SQL volume, or correct MSSQL_SA_PASSWORD. Your database is still on disk."
        }
        if ($state.OOMKilled) { throw "Docker reports SQL Server ran out of memory. Increase Docker Desktop / WSL memory, then restart." }
        if (!$state.Running -or $state.Health.Status -eq 'unhealthy') { break }
        Write-Host ("[waiting] SQL Server is starting ({0}s). Checking its database login..." -f [int]$timer.Elapsed.TotalSeconds)
        Start-Sleep 5
    }
    docker compose logs --tail 30 sql
    $last = $state.Health.Log | Select-Object -Last 1
    if ($last) { Write-Host "Last SQL health probe: $($last.Output.Trim())" }
    throw "SQL Server did not become ready ($($state.Status), $($state.Health.Status)). See the SQL messages above."
}
