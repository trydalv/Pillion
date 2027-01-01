# Build a local image, run tests and validate a read-only template. No cluster access.
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$log = Join-Path $PSScriptRoot 'check.log'
$image = 'pillion:m5-local'
function Invoke-TemplateDocker {
    $ErrorActionPreference = 'Continue'
    & $docker @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE)" }
}
Push-Location (Join-Path $PSScriptRoot '../..')
try {
    'M5 local template validation' | Tee-Object -FilePath $log | Out-Host
    Invoke-TemplateDocker build --progress=plain -f deployment/confluent/Dockerfile -t $image .
    $config = Join-Path $PSScriptRoot 'config/sidecar.json'
    Invoke-TemplateDocker run --rm --network none --read-only --mount "type=bind,source=$config,target=/config.json,readonly" $image -require-cloud -action=check /config.json
    'M5_TEMPLATE_OK' | Tee-Object -FilePath $log -Append | Out-Host
} finally { Pop-Location }
