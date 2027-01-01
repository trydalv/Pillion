# Two sidecars with their applications handle one topic with order per key, while brokers,
# sidecars and applications are stopped or frozen. Checks that no event is lost or out of
# order. Allow a few minutes more than -Minutes. A short run is a check of the script.
param(
    [ValidateRange(5,1440)][int]$Minutes = 480,
    [ValidateRange(10,2000)][int]$Rate = 200,
    [int]$Seed = 1
)
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'soak-' + [Guid]::NewGuid().ToString('N').Substring(0,10)
$engine = Join-Path (Split-Path (Split-Path $PSScriptRoot)) 'engine'
$stack = @('compose','-p',$project,'-f',(Join-Path $engine 'recovery.yaml'),'-f',(Join-Path $PSScriptRoot 'soak.yaml'))
$dir = Join-Path $PSScriptRoot "build/$project"
$log = Join-Path $dir 'compose.log'
$previous = $env:M6_RUN_ID
function Invoke-SoakDocker {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Add-Content -LiteralPath $log
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args. See $dir" }
}
function Get-Id([string]$Service) { "$(& $docker @stack ps -a -q $Service | Select-Object -First 1)".Trim() }
function Test-Control { if ((& $docker inspect -f '{{.State.Running}}' $control) -ne 'true') { return $false } return $true }
function Get-Open {
    try { return [long](Get-Content -LiteralPath (Join-Path $dir 'open') -Raw -ErrorAction Stop) } catch { return [long]::MaxValue }
}
function Get-Memory([string]$Service) {
    $kib = & $docker exec (Get-Id $Service) sh -c 'sed -n "s/^VmRSS:[^0-9]*\([0-9]*\).*/\1/p" /proc/1/status' 2>$null
    if ("$kib" -match '^\d+$') { return [int]([long]$kib / 1024) }
    return ''
}
# Waits until events are handled as fast as they come, for three seconds in a row.
function Wait-Calm([int]$Limit) {
    $calm = 0
    $deadline = (Get-Date).AddSeconds($Limit)
    while ($calm -lt 3) {
        if (!(Test-Control)) { return $false }
        if ((Get-Date) -gt $deadline) { throw "Not caught up after $Limit seconds. See $dir" }
        Start-Sleep -Seconds 1
        if ((Get-Open) -lt 2 * $Rate) { $calm++ } else { $calm = 0 }
    }
    return $true
}
function Wait-Replicas {
    $deadline = (Get-Date).AddSeconds(180)
    do {
        if ((Get-Date) -gt $deadline) { throw 'The replicas did not catch up' }
        Start-Sleep -Seconds 3
        $behind = & $docker @stack exec -T broker1 kafka-topics --bootstrap-server broker1:29092 --describe --under-replicated-partitions 2>&1
    } while ($LASTEXITCODE -ne 0 -or "$behind" -match 'Topic:')
}
# The second sidecar is never stopped, so that growing memory would show.
$faults = @(
    @{ Name='broker-kill';     Targets=@('broker1','broker2','broker3') }
    @{ Name='sidecar-kill';    Targets=@('sidecar1') }
    @{ Name='sidecar-restart'; Targets=@('sidecar1') }
    @{ Name='sidecar-freeze';  Targets=@('sidecar1','sidecar2') }
    @{ Name='app-kill';        Targets=@('app1','app2') }
    @{ Name='app-restart';     Targets=@('app1','app2') }
    @{ Name='app-freeze';      Targets=@('app1','app2') }
    @{ Name='pod-kill';        Targets=@('app1') }
)
$random = [Random]::new($Seed)
$rows = @()
try {
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
    $env:M6_RUN_ID = $project
    Write-Host "$project rate=$Rate minutes=$Minutes seed=$Seed"
    Invoke-SoakDocker build worker
    Invoke-SoakDocker up -d --wait broker1 broker2 broker3
    $assignment = (@('1:2:3','2:3:1','3:1:2') * 4) -join ','
    foreach ($topic in 'soak-in','soak-out') {
        # Old events go away, so that a long run does not fill the disk.
        Invoke-SoakDocker exec -T broker1 kafka-topics --bootstrap-server broker1:29092 --create --topic $topic --replica-assignment $assignment --config min.insync.replicas=2 --config retention.ms=3600000 --config segment.ms=600000
    }
    Invoke-SoakDocker up -d --no-deps pod1 pod2 sidecar1 sidecar2 app1 app2
    Invoke-SoakDocker run -d --no-deps --name "$project-control" control $Rate $Minutes
    $control = "$project-control"
    $began = Get-Date
    Start-Sleep -Seconds 20
    $running = Wait-Calm 120
    $queue = @()
    # Leave the last three minutes without faults.
    while ($running -and (Get-Date) -lt $began.AddMinutes($Minutes - 3)) {
        # Every fault comes once per round, in random order.
        if (!$queue) { $queue = @($faults | Sort-Object { $random.Next() }) }
        $fault, $queue = $queue
        $target = $fault.Targets[$random.Next($fault.Targets.Count)]
        $id = Get-Id $target
        $start = Get-Date
        switch -Wildcard ($fault.Name) {
            'broker-kill' {
                Invoke-SoakDocker kill -s SIGKILL $target
                Start-Sleep -Seconds 20
                Invoke-SoakDocker up -d --no-deps --no-recreate --wait $target
            }
            'pod-kill' {
                & $docker kill (Get-Id 'sidecar1') $id | Out-Null
                & $docker start (Get-Id 'sidecar1') $id | Out-Null
            }
            '*-kill' { & $docker kill $id | Out-Null; & $docker start $id | Out-Null }
            '*-restart' { & $docker restart -t 25 $id | Out-Null }
            '*-freeze' { & $docker pause $id | Out-Null; Start-Sleep -Seconds 25; & $docker unpause $id | Out-Null }
        }
        if ($LASTEXITCODE -ne 0) { throw "$($fault.Name) of $target failed" }
        Start-Sleep -Seconds 5
        $running = Wait-Calm 240
        if ($fault.Name -eq 'broker-kill') { Wait-Replicas }
        $row = [pscustomobject][ordered]@{ minute=[int]($start - $began).TotalMinutes; fault=$fault.Name; target=$target
            caught_up_s=[int]((Get-Date) - $start).TotalSeconds; sidecar1_mib=(Get-Memory 'sidecar1'); sidecar2_mib=(Get-Memory 'sidecar2') }
        $rows += $row
        $rows | Export-Csv -NoTypeInformation -Encoding ascii -Path (Join-Path $dir 'faults.csv')
        Write-Host "FAULT $(($row.PSObject.Properties | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join ' ')"
        Start-Sleep -Seconds $random.Next(15, 60)
    }
    $exit = (& $docker wait $control).Trim()
    $ErrorActionPreference = 'Continue'
    foreach ($name in 'sidecar1','sidecar2') {
        $state = & $docker inspect -f '{{.State.OOMKilled}}' (Get-Id $name)
        if ($state -ne 'false') { throw "$name ran out of memory" }
    }
    $result = & $docker logs $control 2>&1 | ForEach-Object { "$_" } | Where-Object { $_ -match '^SOAK_OK' }
    if ($exit -ne '0' -or !$result) { throw "The check failed. See $dir/control.log" }
    $kinds = @($rows | Group-Object fault | ForEach-Object { "$($_.Name)=$($_.Count)" }) -join ' '
    Write-Host "$result faults=$($rows.Count) $kinds"
} finally {
    $ErrorActionPreference = 'Continue'
    foreach ($name in 'sidecar1','sidecar2','app1','app2','broker1','broker2','broker3') {
        $id = Get-Id $name
        if (!$id) { continue }
        & $docker logs $id 2>&1 | ForEach-Object { "$_" } | Set-Content -LiteralPath (Join-Path $dir "$name.log")
    }
    & $docker logs "$project-control" 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath (Join-Path $dir 'control.log') | Select-Object -Last 12 | Out-Host
    & $docker rm -f "$project-control" 2>&1 | Out-Null
    try { Invoke-SoakDocker down -v --rmi local --remove-orphans } finally { $env:M6_RUN_ID = $previous }
}
