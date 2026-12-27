# Use the existing private Compose network. No Kubernetes or cloud access.
param(
    [ValidateSet(1,2,4,6)][int[]]$Replicas = @(1,2,4,6),
    [ValidateRange(10000,200000)][int]$Rate = 100000,
    [switch]$IncludeCrash
)
$ErrorActionPreference = 'Stop'
$cli = Get-Command docker.exe -ErrorAction SilentlyContinue
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$run = [Guid]::NewGuid().ToString('N').Substring(0,8)
$log = Join-Path $PSScriptRoot "scale-$run.log"
$stack = @('compose','-f','compose.yaml','-f','scale.yaml','--profile','scale','--profile','run')
function Invoke-ScaleCompose {
    & $docker @stack @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args" }
}
$before = @{}
foreach ($key in 'SCALE_TOPIC','SCALE_RATE','SCALE_REPLICAS','SCALE_CRASH') {
    $before[$key] = [Environment]::GetEnvironmentVariable($key)
}
function Invoke-ScaleTrial([int]$members,[int]$crash) {
    $env:SCALE_TOPIC = 'm1-scale-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
    $env:SCALE_REPLICAS = "$members"
    $env:SCALE_CRASH = "$crash"
    "trial topic=$env:SCALE_TOPIC replicas=$members crash=$crash" | Tee-Object -FilePath $log -Append
    Invoke-ScaleCompose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic $env:SCALE_TOPIC --partitions 12 --replication-factor 1
    try {
        Invoke-ScaleCompose up -d --no-deps --scale "scale-worker=$members" scale-worker
        $results = @(Invoke-ScaleCompose run --rm --no-deps -T scale-load)
        $results | Tee-Object -FilePath $log -Append | Out-Host
        if (@($results | Where-Object { $_ -match "^scale replicas=$members .*verified=480000 missing=0 " }).Count -ne 1) {
            throw 'Missing verified scale result'
        }
    } finally {
        try {
            Invoke-ScaleCompose logs --no-color --tail 25 scale-worker | Tee-Object -FilePath $log -Append | Out-Host
        } finally {
            Invoke-ScaleCompose stop -t 3 scale-worker
            Invoke-ScaleCompose rm -f scale-worker
        }
    }
}
Push-Location $PSScriptRoot
try {
    $env:SCALE_RATE = "$Rate"
    $env:SCALE_TOPIC = 'm1-scale-000000000000'
    Invoke-ScaleCompose config -q
    if (Invoke-ScaleCompose ps -aq scale-worker) { throw 'Existing scale workers found. Finish the active test first.' }
    Invoke-ScaleCompose build bench
    Invoke-ScaleCompose up -d --wait --wait-timeout 240 kafka registry
    foreach ($members in $Replicas) { Invoke-ScaleTrial $members 0 }
    if ($IncludeCrash) { Invoke-ScaleTrial 4 1 }
    Write-Host "Scaling checks passed. Results in $log"
} finally {
    foreach ($key in $before.Keys) { [Environment]::SetEnvironmentVariable($key,$before[$key]) }
    Pop-Location
}
