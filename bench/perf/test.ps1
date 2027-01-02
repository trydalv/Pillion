param(
    [ValidateRange(64,262144)][int]$Count = 4096,
    [ValidateRange(3,10)][int]$Runs = 3,
    [ValidateRange(0,1000000)][int]$Rate = 0,
    [ValidateSet(8,16,32,64)][int]$Concurrency = 8,
    [ValidateSet(2,8,256,2048)][int]$PartitionFetchKiB = 256,
    [ValidateSet(1,12)][int]$Partitions = 1,
    [ValidateSet('none','key','partition')][string]$Ordering = 'none',
    [switch]$HotKey, [switch]$NativeFirst, [switch]$Even,
    [ValidateRange(0,262144)][int]$SlowEvery = 0,
    [ValidateRange(1,1000)][int]$SlowMs = 5,
    [ValidateRange(0,1000)][int]$LingerMs = 1,
    [ValidateSet(0,1,4,32,64,128,256)][int]$Callers = 0,
    [ValidateSet(0,1,2,4,8,16,32)][int]$Streams = 0,
    [ValidateRange(0,900000)][int]$EventBytes = 0
)
$ErrorActionPreference = 'Stop'
if ($Count % 64) { throw 'Count must be a multiple of 64.' }
if ($Callers -and ($Rate -or $HotKey)) { throw 'Callers publish as fast as they can and share the keys. Leave out Rate and HotKey.' }
if ($Streams -and ($Rate -or $HotKey -or $Callers)) { throw 'Streams publish as fast as they can and share the keys. Leave out Rate, HotKey and Callers.' }
if ($Even -and !$Rate) { throw 'Even needs a Rate.' }
if ($Rate -and $Count / $Rate -gt 60) { throw 'Limit scheduled traffic to 60 seconds per phase.' }
# With order, the simulated delays can run one after another.
$atOnce = if ($HotKey -or $Ordering -eq 'partition') { 1 } else { $Concurrency }
if ($SlowEvery -and ([Math]::Ceiling(500 / $SlowEvery) * $SlowMs -gt 5000 -or
        [Math]::Floor($Count / $SlowEvery) * $SlowMs / $atOnce -gt 30000)) {
    throw 'Reduce simulated delays to leave time for page and round deadlines.'
}
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'perf-' + [Guid]::NewGuid().ToString('N').Substring(0,10)
$stack = @('compose','-p',$project,'-f','../compose.yaml','-f','compose.yaml')
$log = "build/$project.log"
function Invoke-PerfDocker {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args. See $log" }
}
Push-Location $PSScriptRoot
try {
    New-Item -ItemType Directory -Force -Path build | Out-Null
    $arms = if ($NativeFirst) { 'native','sdk' } else { 'sdk','native' }
    "$project order=$($arms -join ',')" | Tee-Object -FilePath $log | Out-Host
    try {
        Invoke-PerfDocker build worker-bench
        Invoke-PerfDocker up -d --wait kafka
        foreach ($arm in $arms) {
            Invoke-PerfDocker exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create --topic "perf-$arm" --partitions "$Partitions" --replication-factor 1
        }
        $options = @('run','--rm','--no-deps','-T','-e',"COUNT=$Count",'-e',"RUNS=$Runs",
            '-e',"RATE=$Rate",'-e',"PARTITIONS=$Partitions",'-e',"HOT=$([int]$HotKey.IsPresent)",
            '-e',"ORDERING=$($Ordering.ToLowerInvariant())",'-e',"SLOW_EVERY=$SlowEvery",'-e',"SLOW_MS=$SlowMs",
            '-e',"CONCURRENCY=$Concurrency",'-e',"PARTITION_FETCH_KIB=$PartitionFetchKiB",'-e',"CALLERS=$Callers",'-e',"STREAMS=$Streams",'-e',"EVENT_BYTES=$EventBytes",'-e',"LINGER_MS=$LingerMs",'-e',"EVEN=$([int]$Even.IsPresent)",'worker-bench') + $arms
        Invoke-PerfDocker @options
    } finally {
        Invoke-PerfDocker down -v --rmi local
    }
    & ./report.ps1 -LogPath $log -Runs $Runs -Count $Count -Concurrency $Concurrency
} finally {
    Pop-Location
}
