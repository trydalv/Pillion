# Measure the sidecar at its deployment limits with the packaged Kotlin SDK on
# three disposable Kafka brokers. Allow about twenty minutes per run plus image builds.
param(
    [ValidateRange(1,5)][int]$Runs = 1,
    [ValidateSet('none','key','partition')][string]$Ordering = 'partition',
    [string[]]$Cases = @()
)
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }

# Unique is the share of text in each record that no other record repeats.
$all = @(
    @{ Name='plain';         Bytes=16384;  Unique=100; Backlog=12800; Rate=300 }
    @{ Name='typical';       Bytes=16384;  Unique=16;  Backlog=25600; Rate=300 }
    @{ Name='extreme';       Bytes=16384;  Unique=4;   Backlog=51200; Rate=300 }
    @{ Name='large';         Bytes=131072; Unique=16;  Backlog=4096;  Rate=40 }
    @{ Name='broker-loss';   Bytes=16384;  Unique=16;  Backlog=12800; Rate=300; Fault='coordinator' }
    @{ Name='leader-loss';   Bytes=16384;  Unique=16;  Backlog=12800; Rate=300; Fault='leader' }
    # The benchmark build with release settings also writes the Kafka client's log.
    @{ Name='leader-loss-log'; Bytes=16384; Unique=16; Backlog=12800; Rate=300; Fault='leader'; Session=12 }
    # So few events that a delayed fetch shows up as latency.
    @{ Name='quiet';         Bytes=1024;   Unique=100; Backlog=256;   Rate=5 }
    @{ Name='quiet-loss';    Bytes=1024;   Unique=100; Backlog=256;   Rate=5; Fault='leader' }
    # The SDK publishes. Backlog is an unpaced burst before the steady minute.
    @{ Name='publish';       Bytes=16384;  Unique=16;  Backlog=25600; Rate=300; Publish=1 }
    @{ Name='publish-plain'; Bytes=16384;  Unique=100; Backlog=12800; Rate=300; Publish=1 }
    @{ Name='publish-large'; Bytes=131072; Unique=16;  Backlog=4096;  Rate=40; Publish=1 }
    @{ Name='publish-max';   Bytes=900000; Unique=100; Backlog=512;   Rate=5; Publish=1 }
    # Every publish stream of the sidecar in use, the second time with the largest batches.
    @{ Name='publish-many';     Bytes=16384;  Unique=16;  Backlog=25600; Rate=300; Publish=1; Streams=32 }
    @{ Name='publish-many-max'; Bytes=900000; Unique=100; Backlog=1024;  Rate=5; Publish=1; Streams=32 }
    @{ Name='publish-loss';  Bytes=16384;  Unique=16;  Backlog=12800; Rate=300; Publish=1; Fault='any' }
    @{ Name='both';          Bytes=16384;  Unique=16;  Backlog=25600; Rate=300; Publish=1; Consume=1 }
    @{ Name='both-loss';     Bytes=16384;  Unique=16;  Backlog=12800; Rate=300; Publish=1; Consume=1; Fault='coordinator' }
    # The settings used before January 2027, for comparison.
    @{ Name='typical-old';     Bytes=16384;  Unique=16; Backlog=25600; Rate=300; FetchKiB=2048; GoLimit='off' }
    @{ Name='extreme-old';     Bytes=16384;  Unique=4;  Backlog=51200; Rate=300; FetchKiB=2048; GoLimit='off' }
    @{ Name='large-old';       Bytes=131072; Unique=16; Backlog=4096;  Rate=40; FetchKiB=2048; GoLimit='off' }
    @{ Name='broker-loss-old'; Bytes=16384;  Unique=16; Backlog=12800; Rate=300; Fault='coordinator'; FetchKiB=2048; Session=45; GoLimit='off' }
)
$names = @($all | ForEach-Object { $_.Name })
# pwsh -File passes a comma-separated list as one string.
$Cases = @($Cases | ForEach-Object { $_ -split ',' } | Where-Object { $_ })
foreach ($case in $Cases) { if ($case -notin $names) { throw "Unknown case $case. Choose from $($names -join ', ')." } }
$selected = @($all | Where-Object { !$Cases -or $_.Name -in $Cases })

$project = 'load-' + [Guid]::NewGuid().ToString('N').Substring(0,10)
$root = Split-Path (Split-Path $PSScriptRoot)
$engine = Join-Path $root 'engine'
$stack = @('compose','-p',$project,'-f',(Join-Path $engine 'recovery.yaml'),'-f',(Join-Path $PSScriptRoot 'load.yaml'))
$dir = Join-Path $PSScriptRoot "build/$project"
$log = Join-Path $dir 'compose.log'
$variables = 'M6_RUN_ID','LOAD_ORDERING','LOAD_TOPIC','LOAD_BINARY','LOAD_GOMEMLIMIT','LOAD_FETCH_KIB','LOAD_SESSION'
$previous = @{}
foreach ($name in $variables) { $previous[$name] = [Environment]::GetEnvironmentVariable($name) }
function Invoke-LoadDocker {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args. See $dir" }
}
function Get-Coordinator([string]$Group) {
    $ErrorActionPreference = 'Continue'
    $lines = & $docker @stack exec -T broker2 kafka-consumer-groups --bootstrap-server broker2:29092 --describe --group $Group --state 2>&1
    foreach ($line in $lines) { if ("$line" -match 'broker(\d):29092') { return $Matches[1] } }
    throw "No coordinator for $Group"
}
$rows = @()
try {
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
    $env:M6_RUN_ID = $project
    $env:LOAD_ORDERING = $Ordering.ToLowerInvariant()
    $project | Tee-Object -FilePath $log | Out-Host
    Invoke-LoadDocker build sidecar
    Invoke-LoadDocker build worker
    foreach ($run in 1..$Runs) {
        foreach ($case in $selected) {
            $topic = "$($case.Name)-$run"
            $group = "$topic-ledger"
            $env:LOAD_TOPIC = $topic
            $env:LOAD_BINARY = if ($case.FetchKiB -or $case.Session) { 'sidecar-bench' } else { 'sidecar' }
            $env:LOAD_GOMEMLIMIT = if ($case.GoLimit) { $case.GoLimit } else { '400MiB' }
            $env:LOAD_FETCH_KIB = "$($case.FetchKiB)"
            $env:LOAD_SESSION = "$($case.Session)"
            Invoke-LoadDocker up -d --wait broker1 broker2 broker3
            # Twelve partitions, with each broker leading four.
            $assignment = (@('1:2:3','2:3:1','3:1:2') * 4) -join ','
            Invoke-LoadDocker exec -T broker2 kafka-topics --bootstrap-server broker2:29092 --create --topic $topic --replica-assignment $assignment --config min.insync.replicas=2
            Invoke-LoadDocker up -d --no-deps --force-recreate --wait sidecar
            $sidecar = (& $docker @stack ps -a -q sidecar | Select-Object -First 1).Trim()
            $out = Join-Path $dir "$topic.log"
            $worker = "$project-$topic"
            Invoke-LoadDocker run -d --no-deps --name $worker -e "TOPIC=$topic" -e "GROUP=$group" -e "ORDERING=$env:LOAD_ORDERING" -e "RECORD_BYTES=$($case.Bytes)" `
                -e "BACKLOG=$($case.Backlog)" -e "RATE=$($case.Rate)" -e 'SECONDS=60' -e "UNIQUE_PERCENT=$($case.Unique)" `
                -e "FAULT=$([int][bool]$case.Fault)" -e "PUBLISH=$([int]$case.Publish)" -e "CONSUME=$([int]$case.Consume)" -e "STREAMS=$(if ($case.Streams) { $case.Streams } else { 4 })" worker
            $lost = ''
            if ($case.Fault) {
                $deadline = (Get-Date).AddSeconds(120)
                while (!(Test-Path -LiteralPath (Join-Path $dir "$topic.steady"))) {
                    if ((& $docker inspect -f '{{.State.Running}}' $worker) -ne 'true' -or (Get-Date) -gt $deadline) { throw "No steady state for $topic. See $dir" }
                    Start-Sleep -Milliseconds 100
                }
                # Every broker leads a third of the partitions. One also coordinates the group.
                $lost = if ($case.Fault -eq 'any') { "$(($run - 1) % 3 + 1)" } else { Get-Coordinator $group }
                if ($case.Fault -eq 'leader') { $lost = @('1','2','3' | Where-Object { $_ -ne $lost })[0] }
                Invoke-LoadDocker kill -s SIGKILL "broker$lost"
                Start-Sleep -Seconds 15
                Invoke-LoadDocker start "broker$lost"
            }
            $exit = (& $docker wait $worker).Trim()
            $ErrorActionPreference = 'Continue'
            & $docker logs $worker 2>&1 | ForEach-Object { "$_" } | Set-Content -LiteralPath $out
            & $docker logs $sidecar 2>&1 | ForEach-Object { "$_" } | Set-Content -LiteralPath (Join-Path $dir "$topic-sidecar.log")
            if ($case.Fault) {
                & $docker @stack logs --no-color broker1 broker2 broker3 2>&1 | ForEach-Object { "$_" } |
                    Where-Object { $_ -match 'Leader|Isr|ISR|GroupCoordinator|fenc' -and $_ -match "$([regex]::Escape($group))|$([regex]::Escape($topic))|fenc" } |
                    Set-Content -LiteralPath (Join-Path $dir "$topic-group.log")
            }
            $ErrorActionPreference = 'Stop'
            $state = (& $docker inspect -f '{{.State.Running}} {{.State.OOMKilled}}' $sidecar).Trim()
            $row = [ordered]@{ case=$case.Name; ordering=$env:LOAD_ORDERING; run=$run; outcome=''; fetch_kib=$(if ($case.FetchKiB) { $case.FetchKiB } else { 256 }); go_limit=$env:LOAD_GOMEMLIMIT
                session_s=$(if ($case.Session) { $case.Session } else { 12 })
                rss_peak_mib=''; container_peak_mib=''; lost_broker=$lost }
            if ($state -eq 'true false') {
                $peak = & $docker exec $sidecar sh -c 'sed -n "s/^VmHWM:[^0-9]*\([0-9]*\).*/\1/p" /proc/1/status; cat /sys/fs/cgroup/memory.peak 2>/dev/null || cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes'
                $row.rss_peak_mib = [int]([long]$peak[0] / 1024)
                $row.container_peak_mib = [int]([long]$peak[1] / 1MB)
            }
            $result = Select-String -LiteralPath $out -Pattern '^LOAD (.*)$' | Select-Object -First 1
            $row.outcome = if ($state -like '* true') { 'oom' } elseif ($exit -eq '0' -and $result) { 'ok' } else { 'failed' }
            foreach ($field in 'record_bytes','ratio','records','caught_ms','live_p50_ms','live_p99_ms','live_max_ms','stall_ms','recovered_ms','reconnects','duplicates','missing','burst_ms','unknown','unknown_stored','interrupted','reordered') {
                $row[$field] = if ($result -and $result.Line -match " $field=(\S+)") { $Matches[1] } else { '' }
            }
            $rows += [pscustomobject]$row
            $rows | Export-Csv -NoTypeInformation -Encoding ascii -Path (Join-Path $dir 'load.csv')
            "RESULT $(($row.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ' ')" | Tee-Object -FilePath $log -Append | Out-Host
            & $docker rm $worker | Out-Null
            if ($row.outcome -eq 'failed') {
                & $docker @stack logs --no-color --tail 300 broker1 broker2 broker3 2>&1 | ForEach-Object { "$_" } |
                    Set-Content -LiteralPath (Join-Path $dir "$topic-brokers.log")
            }
            # Three replicas of every case would otherwise fill the disk.
            Invoke-LoadDocker up -d --wait broker1 broker2 broker3
            Invoke-LoadDocker exec -T broker2 kafka-topics --bootstrap-server broker2:29092 --delete --topic $topic
        }
    }
    $rows | Format-Table case, run, outcome, ratio, rss_peak_mib, container_peak_mib, caught_ms, live_p99_ms, live_max_ms, reconnects, duplicates -AutoSize | Out-Host
    # OOM is a measured outcome. Any other failure is a broken test or lost work.
    if (@($rows | Where-Object { $_.outcome -eq 'failed' }).Count) { throw "Checks failed. See $dir" }
    Write-Host "LOAD_OK cases=$($rows.Count). Results in $dir"
} finally {
    try { Invoke-LoadDocker down -v --rmi local --remove-orphans }
    finally { foreach ($name in $variables) { [Environment]::SetEnvironmentVariable($name, $previous[$name]) } }
}
