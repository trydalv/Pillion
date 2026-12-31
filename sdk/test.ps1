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
    Invoke-SdkTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic compat-transfers --partitions 7 --replication-factor 1
    Invoke-SdkTest run --rm --no-deps -T sdk-test
    foreach ($phase in 'upgrade','missing-pin','old-pair','rollback','resume') {
        if (!(Select-String -Path build/test.log -Pattern "^COMPAT_PHASE_OK $phase$" -Quiet)) { throw "Missing compatibility phase $phase" }
    }
    if (!(Select-String -Path build/test.log -Pattern '^JVM_CONTROL_OK aborted=1$' -Quiet)) { throw 'Missing independent transaction control' }
    if (!(Select-String -Path build/test.log -Pattern '^PARTITION_OK pairs=129 keyed=127 .*partitions=7 verified=258$' -Quiet)) { throw 'Missing partition comparison' }
    if (!(Select-String -Path build/test.log -Pattern 'ADMISSION_OK schema_rejections=2 ordering_rejections=1' -Quiet)) { throw 'Missing catalog or ordering result' }
    if (!(Select-String -Path build/test.log -Pattern 'LIFECYCLE_OK' -Quiet)) { throw 'Missing sidecar restart result' }
    if (!(Select-String -Path build/test.log -Pattern 'HANDLER_FAILURE_OK attempts=3 message=Subscription ledger stopped: the event at partition 0 offset 136 failed 3 times' -Quiet)) { throw 'Missing handler failure result' }
    if (!(Select-String -Path build/test.log -Pattern 'M4_SDK_OK' -Quiet)) { throw 'Missing SDK result' }
    & (Join-Path $PSScriptRoot 'verify.ps1')
} finally {
    try { Invoke-SdkTest down -v --rmi local } finally { Pop-Location }
}
