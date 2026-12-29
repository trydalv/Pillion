# Isolated, disposable Kafka project. Never touches the M1 cluster.
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'm4-' + [Guid]::NewGuid().ToString('N').Substring(0,10)
$stack = @('compose','-p',$project,'-f','../bench/compose.yaml','-f','compose.yaml')
function Invoke-SdkTest {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath 'build/test.log' -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args" }
}
Push-Location $PSScriptRoot
try {
    New-Item -ItemType Directory -Force -Path build | Out-Null
    $project | Tee-Object -FilePath 'build/test.log' | Out-Host
    Invoke-SdkTest build sdk-test
    Invoke-SdkTest up -d --wait kafka
    Invoke-SdkTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic m3-transfers --partitions 1 --replication-factor 1
    Invoke-SdkTest run --rm --no-deps -T sdk-test
    if (!(Select-String -Path build/test.log -Pattern 'LIFECYCLE_OK' -Quiet)) { throw 'Missing sidecar restart result' }
    if (!(Select-String -Path build/test.log -Pattern 'M4_SDK_OK' -Quiet)) { throw 'Missing SDK result' }
    & (Join-Path $PSScriptRoot 'verify.ps1')
} finally {
    try { Invoke-SdkTest down -v --rmi local } finally { Pop-Location }
}
