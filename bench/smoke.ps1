# Run from a normal PowerShell terminal with Docker Desktop running.
$ErrorActionPreference = 'Stop'
$cli = Get-Command docker.exe -ErrorAction SilentlyContinue
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI was not found.' }
$log = Join-Path $PSScriptRoot 'smoke.log'

function Invoke-BenchDocker {
    Write-Host "docker $args"
    & $docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed with exit code $LASTEXITCODE" }
}

Push-Location $PSScriptRoot
try {
    Start-Transcript -Path $log -Force
    try {
        Invoke-BenchDocker compose --profile run config -q
        Invoke-BenchDocker version
        Invoke-BenchDocker compose build bench
        Invoke-BenchDocker compose run --rm --no-deps bench loop
        Invoke-BenchDocker compose up -d --wait --wait-timeout 240 kafka registry
        Invoke-BenchDocker compose run --rm bench native
        Write-Host 'Both smoke tests passed. Kafka and Registry are still running.'
    } finally {
        Stop-Transcript
    }
} finally {
    Pop-Location
}
