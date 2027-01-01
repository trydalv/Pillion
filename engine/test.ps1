# Isolated, disposable Kafka project. Never touches the M1 cluster.
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'm3-' + [Guid]::NewGuid().ToString('N').Substring(0,10)
$stack = @('compose','-p',$project,'-f','../bench/compose.yaml','-f','compose.yaml')
function Invoke-EngineTest {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath 'build/test.log' -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args" }
}
Push-Location $PSScriptRoot
try {
    New-Item -ItemType Directory -Force -Path build | Out-Null
    $project | Tee-Object -FilePath 'build/test.log' | Out-Host
    Invoke-EngineTest build engine-test
    Invoke-EngineTest up -d --wait kafka
    Invoke-EngineTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic m3-transfers --partitions 1 --replication-factor 1
    Invoke-EngineTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic txn-input --partitions 1 --replication-factor 1
    Invoke-EngineTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic batch-limit --partitions 1 --replication-factor 1
    Invoke-EngineTest exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic outage --partitions 1 --replication-factor 1
    Invoke-EngineTest run --rm --no-deps -T engine-test
    if (!(Select-String -Path build/test.log -Pattern 'TXN_OK delivered=6 aborted=0 premature=0' -Quiet)) { throw 'Missing transaction visibility result' }
    if (!(Select-String -Path build/test.log -Pattern 'INPUT_BLOCK_OK .*opens=2' -Quiet)) { throw 'Missing unsupported writer result' }
    if (!(Select-String -Path build/test.log -Pattern 'M3_KAFKA_OK published=500' -Quiet)) { throw 'Missing Kafka test result' }
    if (!(Select-String -Path build/test.log -Pattern 'MISSING_TOPIC_OK' -Quiet)) { throw 'Missing result for a topic that does not exist' }
    if (!(Select-String -Path build/test.log -Pattern 'FOREIGN_OK events=5' -Quiet)) { throw 'Missing result for events from other applications' }
} finally {
    try { Invoke-EngineTest down -v --rmi local } finally { Pop-Location }
}
