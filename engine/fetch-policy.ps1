# Compare fetch settings on a fresh, disposable three-broker project.
# Allow roughly eight minutes per run, plus image builds.
param([ValidateRange(1,5)][int]$Runs = 1)
$ErrorActionPreference = 'Stop'
$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
$project = 'fetch-' + [Guid]::NewGuid().ToString('N').Substring(0,12)
$stack = @('compose','-p',$project,'-f','recovery.yaml','-f','fetch-policy.yaml')
$previousId = $env:M6_RUN_ID
$previousRuns = $env:FETCH_POLICY_RUNS
$dir = Join-Path $PSScriptRoot "build/$project"
$log = Join-Path $dir 'compose.log'
$tests = Join-Path $dir 'tests.log'
function Invoke-PolicyDocker {
    $ErrorActionPreference = 'Continue'
    & $docker @stack @args 2>&1 | ForEach-Object { "$_" } | Tee-Object -FilePath $log -Append | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Docker failed ($LASTEXITCODE) $args. See $dir" }
}
Push-Location $PSScriptRoot
try {
    $env:M6_RUN_ID = $project
    $env:FETCH_POLICY_RUNS = "$Runs"
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
    $project | Tee-Object -FilePath $log | Out-Host
    Invoke-PolicyDocker build fetch-policy
    Invoke-PolicyDocker up -d --wait broker1 broker2 broker3
    Write-Host "Running. Follow progress in $tests"
    Invoke-PolicyDocker run --rm --no-deps -T fetch-policy
    if (!(Select-String -Path $tests -Pattern 'FETCH_POLICY_OK' -Quiet)) { throw "Checks failed. See $tests" }
    $rows = Select-String -Path $tests -Pattern 'CATCH (topic=.*)$' | ForEach-Object {
        $row = [ordered]@{}
        foreach ($pair in $_.Matches[0].Groups[1].Value.Trim() -split ' ') {
            $name, $value = $pair -split '=', 2
            $row[$name] = $value
        }
        [pscustomobject]$row
    }
    $rows | Export-Csv -NoTypeInformation -Encoding ascii -Path (Join-Path $dir 'fetch-policy.csv')
    $rows | Format-Table topic, complete, undelivered, caught_ms, live_p99_ms, fetches, buffered_peak_kib, rss_peak_kib -AutoSize | Out-Host
    Write-Host "All $(@($rows).Count) cases recorded in $dir"
} finally {
    try {
        if (Test-Path -LiteralPath $tests) { Get-Content $tests -Tail 5 | Out-Host }
        Invoke-PolicyDocker down -v --rmi local
    } finally {
        $env:M6_RUN_ID = $previousId
        $env:FETCH_POLICY_RUNS = $previousRuns
        Pop-Location
    }
}
