# These are the files copied into each image. Application source is mounted at runtime.
function Prepare-Images($model, $stateDir) {
    # Original v1 Docker images predate the build label. Verify their shipped recipe and copied file.
    $v1Recipes = @{schema='b8100bbd99be97a5e3fd69dbb2e36020f8cabde9033861b38caabf76f7234ab4'; spark='a68c1cf960c6393b50b9b05b1bea288921d7f6ac3230a017b52c02c87c3f82a8'}
    $v1Tags = @{schema='kitchen-python:1'; spark='kitchen-spark:1'}
    $embedded = @{schema='/build/requirements.txt'; spark='/tmp/download_jars.py'}
    $inputs = @{schema = 'requirements.txt'; spark = 'spark/download_jars.py'}
    $builders = @{}
    foreach ($entry in $model.services.PSObject.Properties) {
        if ($entry.Value.build) { $builders[$entry.Value.image] = $entry.Name }
    }
    foreach ($image in ($model.services.PSObject.Properties.Value.image | Sort-Object -Unique)) {
        $id = docker image ls --quiet $image
        Check-Exit "Image lookup for $image"
        $local = $null
        if ($id) {
            $local = (docker image inspect $image | ConvertFrom-Json)[0]
            Check-Exit "Image inspection for $image"
        }
        $available = $local -and $local.Os -eq 'linux' -and $local.Architecture -eq 'amd64'
        if (!$builders.ContainsKey($image)) {
            if ($available) { Write-Host "[local] $image"; continue }
            Write-Host "[download] $image (linux/amd64)"
            docker pull --platform linux/amd64 $image
            Check-Exit "Download of $image"
            continue
        }

        $service = $builders[$image]
        $recipe = $model.services.$service.build.dockerfile
        $files = @($recipe, '.dockerignore', $inputs[$service])
        $hashes = @($files | ForEach-Object { (Get-FileHash -Algorithm SHA256 $_).Hash })
        $signature = $hashes -join '-'
        $receipt = Join-Path $stateDir "$service-v1"
        if ($available -and !$local.Config.Labels.'kitchen.build.inputs' -and $image -eq $v1Tags[$service] -and
            $hashes[0] -eq $v1Recipes[$service] -and $hashes[1] -eq '59833dd30b82f11e4774d2819d63aeac95a601fa1943a457b13ff5f71ba96bee') {
            $match = "$($local.Id) $signature"
            if ((Test-Path $receipt) -and [IO.File]::ReadAllText($receipt) -eq $match) {
                Write-Host "[local] $image (verified v1 image)"
                continue
            }
            $sum = docker run --rm --pull never --network none --entrypoint sha256sum $image $embedded[$service]
            if ($LASTEXITCODE -eq 0 -and ($sum -split ' ')[0] -eq $hashes[2]) {
                [IO.File]::WriteAllText($receipt, $match)
                Write-Host "[local] $image (verified installed v1 dependencies)"
                continue
            }
        }
        if ($available -and $local.Config.Labels.'kitchen.build.inputs' -eq $signature) {
            Write-Host "[local] $image (build inputs match)"
            continue
        }
        Write-Host "[build] $image (missing image, legacy image or changed build inputs; using Docker cache)"
        docker compose build --build-arg "KITCHEN_BUILD_INPUTS=$signature" $service
        Check-Exit "Build of $image"
    }
}
