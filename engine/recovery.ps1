# All broker stops and cleanup are scoped to a fresh disposable project.
param([ValidateRange(20,150)][int]$Seconds = 30)
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'm6-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
$stack = @('compose','-p',$project,'-f','recovery.yaml')
$previousId=$env:M6_RUN_ID
$previousSeconds=$env:M6_SECONDS
$dir=Join-Path $PSScriptRoot "build/$project"
$log=Join-Path $dir 'compose.log'
function Invoke-RecoveryDocker {
    $ErrorActionPreference='Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args" }
}
function Wait-RecoveryMarker([string]$Marker,[int]$Timeout) {
    $deadline=(Get-Date).AddSeconds($Timeout)
    while (!(Test-Path -LiteralPath "$dir/$Marker")) {
        if (Test-Path -LiteralPath "$dir/exit") { throw "Test stopped before $Marker" }
        if ((Get-Date) -gt $deadline) { throw "Timeout waiting for $Marker" }
        Start-Sleep -Milliseconds 250
    }
}
Push-Location $PSScriptRoot
try {
    $env:M6_RUN_ID=$project
    $env:M6_SECONDS="$Seconds"
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
    $project | Tee-Object -FilePath $log | Out-Host
    Invoke-RecoveryDocker build recovery
    Invoke-RecoveryDocker up -d --wait broker1 broker2 broker3
    foreach ($topic in 'm6-events','m6-quarantine','m6-target') {
        Invoke-RecoveryDocker exec -T broker2 kafka-topics --bootstrap-server broker2:29092 --create --topic $topic --replica-assignment '1:2:3' --config min.insync.replicas=2
    }
    Invoke-RecoveryDocker exec -T broker2 kafka-topics --bootstrap-server broker2:29092 --describe --topic m6-events
    if (!(Select-String -Path $log -Pattern 'Leader:\s*1\b' -Quiet)) { throw 'Broker 1 must lead the source partition' }
    Invoke-RecoveryDocker up -d --no-deps recovery
    Wait-RecoveryMarker 'busy' 150
    Invoke-RecoveryDocker kill -s SIGKILL broker1
    Start-Sleep -Seconds 12
    # A slow machine can need longer, most of all if broker 1 was the controller.
    $deadline=(Get-Date).AddSeconds(60)
    do {
        if ((Get-Date) -gt $deadline) { throw 'No replacement leader' }
        Invoke-RecoveryDocker exec -T broker2 kafka-topics --bootstrap-server broker2:29092 --describe --topic m6-events
    } until (Select-String -Path $log -Pattern 'Leader:\s*[23]\b' -Quiet)
    Invoke-RecoveryDocker start broker1
    Set-Content -Path "$dir/restored" -Value 'started'
    Write-Host 'Waiting for two forced group member losses and offset recovery. This can take several minutes.'
    Wait-RecoveryMarker 'exit' 530
    if ((Get-Content "$dir/exit" -Raw).Trim() -ne '0' -or !(Select-String -Path "$dir/tests.log" -Pattern 'M6_RECOVERY_OK' -Quiet)) { throw "Recovery assertions failed. See $dir/tests.log" }
    Write-Host "M6 checks passed. Evidence in $dir"
} finally {
    try {
        if (Test-Path "$dir/tests.log") { Get-Content "$dir/tests.log" -Tail 65 }
        # The end of the log can miss the test that failed.
        if (Test-Path "$dir/tests.log") { Select-String -Path "$dir/tests.log" -Pattern '^\s*--- FAIL|DATA RACE|^panic' -Context 15,15 | Out-Host }
        Invoke-RecoveryDocker down -v --rmi local
    } finally {
        $env:M6_RUN_ID=$previousId
        $env:M6_SECONDS=$previousSeconds
        Pop-Location
    }
}
