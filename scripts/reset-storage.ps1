function Clear-ProjectStorage($model) {
    $project = $model.name
    $existing = @(docker volume ls --format '{{.Name}}')
    Check-Exit "Inspect project storage"
    foreach ($vol in $model.volumes.PSObject.Properties) {
        if ($vol.Value.external) { throw "Cannot reset external volume $($vol.Name)." }
        if ($existing -contains $vol.Value.name) {
            $v = (docker volume inspect $vol.Value.name | ConvertFrom-Json)[0]
            Check-Exit "Inspect volume ownership"
            if ($v.Labels.'com.docker.compose.project' -ne $project -or $v.Labels.'com.docker.compose.volume' -ne $vol.Name) {
                throw "Volume $($vol.Value.name) is not owned by $project. Reset stopped."
            }
        }
    }
    docker compose -p $project down --volumes
    Check-Exit "Reset project storage"
    $remaining = @(docker volume ls --format '{{.Name}}')
    Check-Exit "Verify volume removal"
    foreach ($volume in $model.volumes.PSObject.Properties.Value) {
        if ($remaining -contains $volume.name) { throw "Project volume $($volume.name) is still in use." }
    }
}
