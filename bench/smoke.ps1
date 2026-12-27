# Run from a normal PowerShell terminal with Docker Desktop running.
param([switch]$Measure, [switch]$Compare, [switch]$Paced, [switch]$FullPath, [switch]$Diagnose)
if ($Diagnose) { $FullPath = $true }
$readBatch = 64
$diagnostic = 0
if ($FullPath) { $Paced = $true }
if ($Compare -and $Paced) { throw 'Choose either -Compare or -Paced.' }
if ($Compare -or $Paced) { $Measure = $true }
$rate = 0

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

function Invoke-Sample([string]$mode, [string[]]$expected) {
    $runs = if ($Measure) { 3 } else { 1 }
    $warmups = if ($Measure) { 1 } else { 0 }
    $records = if ($Measure) { 100000 } else { 10000 }
    $label = $mode
    if ($Paced) {
        $records = 500000
        $label = "$mode-$rate"
    }
    $full = 0
    if ($FullPath) {
        $label = "full-$label"
        $full = 1
    }
    if ($Diagnose -and $mode -eq 'native') { $label = 'diagnose-native' }
    if ($Diagnose -and $mode -ne 'native') {
        $diagnostic = 1
        $label = "diagnose-$trial-$readBatch"
    }
    $file = Join-Path $PSScriptRoot "$label-results.log"
    # Capture stdout synchronously. Windows PowerShell transcripts can omit
    # the last native command's output when Stop-Transcript runs immediately.
    & $docker compose run --rm --no-deps -T -e "WARMUPS=$warmups" -e "RUNS=$runs" -e "COUNT=$records" -e "RATE=$rate" -e "FULL_PATH=$full" -e "READ_BATCH=$readBatch" -e "DIAGNOSE=$diagnostic" -e SIZE=256 -e BATCH=64 bench $mode |
        Tee-Object -FilePath $file | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker $mode failed with exit code $LASTEXITCODE" }
    $lines = Get-Content -LiteralPath $file
    if ($FullPath) {
        foreach ($i in 1..$runs) {
            if ($diagnostic) {
                $sender = "^round=sample-$i frames=7813 late_p99_us=\d+ credit_p99_us=\d+ credit_total_us=\d+ submit_p99_us=\d+ submit_total_us=\d+ jvm_gc_ms=\d+$"
                if (@($lines | Where-Object { $_ -match $sender }).Count -ne 1) {
                    throw "Missing sender measurements in $file"
                }
                $diag = "^round=sample-$i read_batch=$readBatch go_cpu_us=(-1|\d+) go_peak_kib=(-1|\d+) schedule_to_admit_p99_us=\d+ admit_to_verify_p99_us=\d+$"
                if (@($lines | Where-Object { $_ -match $diag }).Count -ne 1) {
                    throw "Missing diagnostic measurements in $file"
                }
            }
            $stats = "^round=sample-$i cpu_us=(-1|\d+) container_peak_bytes=(-1|\d+)$"
            if (@($lines | Where-Object { $_ -match $stats }).Count -ne 1) {
                throw "Missing resource summary in $file"
            }
        }
    }
    foreach ($name in $expected) {
        foreach ($i in 1..$runs) {
            $prefix = "^round=sample-$i mode=$name records=$records datum_bytes=256 records_per_sec=\d+ p50_us=\d+ p95_us=\d+ p99_us=\d+$"
            if (@($lines | Where-Object { $_ -match $prefix }).Count -ne 1) {
                throw "Missing or duplicate metrics for $name sample $i in $file"
            }
        }
    }
}

Push-Location $PSScriptRoot
try {
    Start-Transcript -Path $log -Force
    try {
        Invoke-BenchDocker compose --profile run config -q
        Invoke-BenchDocker version
        Invoke-BenchDocker compose build bench
        Invoke-BenchDocker compose up -d --wait --wait-timeout 240 kafka registry
        if ($Diagnose) {
            $rate = 100000
            Invoke-Sample native @('native-confirm', 'native-concurrent')
            $trial = 0
            foreach ($readBatch in 64,256,64) {
                $trial++
                Invoke-Sample franz @('franz-confirm', 'franz-concurrent')
            }
        } elseif ($Paced) {
            foreach ($rate in 50000,100000) {
                $order = if ($rate -eq 50000) { 'native','franz','confluent' } else { 'confluent','franz','native' }
                foreach ($client in $order) {
                    Invoke-Sample $client @("$client-confirm", "$client-concurrent")
                }
            }
        } else {
            Invoke-Sample loop @('loop-echo-batch-64')
            Invoke-Sample native @('native-confirm', 'native-publish-then-drain')
            if ($Compare) {
                foreach ($client in 'franz','confluent') {
                    Invoke-Sample "$client-direct" @("$client-direct-confirm")
                    Invoke-Sample $client @("$client-confirm", "$client-publish-then-drain")
                }
            }
        }
        Write-Host 'Requested checks passed. Kafka and Registry are still running.'
    } finally {
        Stop-Transcript
    }
} finally {
    Pop-Location
}
