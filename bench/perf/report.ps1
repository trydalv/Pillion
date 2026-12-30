param(
    [Parameter(Mandatory)][string]$LogPath,
    [int]$Runs = 3, [int]$Count = 4096, [int]$Concurrency = 0
)
$ErrorActionPreference = 'Stop'
$lines = Get-Content -LiteralPath $LogPath
$rows = foreach ($line in $lines -cmatch '^PERF ') {
    $row = [ordered]@{}
    foreach ($pair in $line.Substring(5).Split(' ')) {
        $key,$value = $pair.Split('=')
        if (!$value -or $row.Contains($key)) { throw "Invalid field $pair" }
        $row[$key] = $value
    }
    [pscustomobject]$row
}
if (@($rows).Count -ne 6 * ($Runs + 1)) { throw 'Incomplete phase results.' }
if ($Concurrency -and ($rows | Where-Object { $_.concurrency -ne "$Concurrency" })) {
    throw 'Unexpected benchmark concurrency.'
}
function Get-MedianValue($Values) {
    $sorted = @($Values | Sort-Object)
    $mid = [int][Math]::Floor($sorted.Count / 2)
    if ($sorted.Count % 2) { return $sorted[$mid] }
    return ($sorted[$mid-1] + $sorted[$mid]) / 2
}
$summary = foreach ($arm in 'sdk','native') {
    $expected = ($Runs + 1) * (2 * $Count + 1)
    if (@($lines -ceq "WORKER_OK arm=$arm audited=$expected").Count -ne 1) { throw "Missing completion for $arm" }
    foreach ($size in $Count,($Count + 1)) {
        if (@($lines -cmatch "^AUDIT_OK topic=perf-$arm records=$size offsets=").Count -ne ($Runs + 1)) {
            throw "Incomplete audits for $arm"
        }
    }
    foreach ($mode in 'publish','consume','duplex') {
        $phase = @($rows | Where-Object { $_.arm -eq $arm -and $_.mode -eq $mode })
        $latency = switch ($mode) {
            publish { 'receipt_p99_us' }
            consume { 'handler_p99_us' }
            duplex { 'end_to_end_p99_us' }
        }
        foreach ($i in 0..$Runs) {
            $sample = @($phase | Where-Object { $_.run -ceq "$i" })
            if ($sample.Count -ne 1 -or $sample[0].records -ne "$Count" -or
                [long]$sample[0].rps -le 0 -or $sample[0].$latency -notmatch '^\d+$' -or
                ($mode -ne 'publish' -and [long]$sample[0].commits -le 0) -or
                ($mode -ne 'consume' -and [long]$sample[0].batches -le 0)) {
                throw "Invalid sample for $arm $mode run $i"
            }
        }
        $measured = @($phase | Where-Object { $_.run -ne '0' })
        $rates = @($measured | ForEach-Object { [long]$_.rps } | Sort-Object)
        [pscustomobject]@{
            Arm=$arm; Mode=$mode; MinRps=$rates[0]; MedianRps=Get-MedianValue $rates
            MaxRps=$rates[-1]; Metric=$latency
            MedianP99=Get-MedianValue ($measured | ForEach-Object { [long]$_.$latency })
        }
    }
}
$csv = [IO.Path]::ChangeExtension($LogPath,'csv')
$columns = $rows | ForEach-Object { $_.PSObject.Properties.Name } | Select-Object -Unique
$rows | Select-Object -Property $columns | Export-Csv -NoTypeInformation -Path $csv
$summary | Format-Table -AutoSize
Write-Host "Verified both workers. Raw results including warm-up in $csv"
