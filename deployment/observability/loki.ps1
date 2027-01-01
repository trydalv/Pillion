# Loads the log alerts into a real Loki, sends one line for each event that the sidecar
# can log, and checks which alerts match. Takes about half a minute. Needs Docker.
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
# A new event in the sidecar belongs in one of these lists.
$alerts = [ordered]@{
    KafkaSidecarRetentionRisk = 'offset_missing','offset_out_of_range','retention_risk'
    KafkaSidecarProcessingBlocked = 'handler_outage','kafka_unreachable','publish_refused','quarantine_refused','quarantine_uncertain','record_blocked','subscription_missing','subscription_stopped','subscription_waiting'
    KafkaSidecarQuarantined = @('quarantine_confirmed')
}
$silent = 'consumer_lost','consumer_resumed','handler_failed','handler_failed_more','subscription_closed','subscription_interrupted'

$known = @($alerts.Values | ForEach-Object { $_ }) + $silent | Sort-Object
$logged = @(Get-ChildItem (Join-Path $PSScriptRoot '../../engine') -Recurse -Filter *.go | Where-Object Name -NotLike '*_test.go' |
    Select-String -Pattern 'event=([a-z_]+)' -AllMatches | ForEach-Object { $_.Matches } | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
$different = Compare-Object $known $logged
if ($different) { throw "Decide whether these events need an alert, and update the lists: $($different.InputObject -join ', ')" }

$cliName = if ($env:OS -eq 'Windows_NT') { 'docker.exe' } else { 'docker' }
$cli = Get-Command $cliName -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
$image = 'grafana/loki:3.5.0@sha256:4c431d2e6b9b38718694b31c5d56be7c80dc69c513215fde1aeb5b02cd4e2665'
$rules = Join-Path $PSScriptRoot 'recovery.loki.yaml'
$id = & $docker run -d --rm -p 127.0.0.1::3100 -v "${rules}:/loki/rules/fake/rules.yaml:ro" $image '-config.file=/etc/loki/local-config.yaml' '-reporting.enabled=false' '-ingester.min-ready-duration=0s'
if ($LASTEXITCODE -ne 0) { throw 'Loki did not start' }
try {
    $address = 'http://' + "$(& $docker port $id 3100/tcp | Select-Object -First 1)".Trim()
    # Repeats a request until it gives an answer.
    function Wait-Loki([scriptblock]$Request, [string]$Problem) {
        $deadline = (Get-Date).AddSeconds(60)
        while ($true) {
            try { $answer = & $Request; if ($answer) { return $answer } } catch { $reason = $_ }
            if ((Get-Date) -gt $deadline) { & $docker logs --tail 20 $id | Out-Host; throw "$Problem $reason" }
            Start-Sleep -Milliseconds 500
        }
    }
    Wait-Loki { Invoke-RestMethod "$address/ready" } 'Loki is not ready.' | Out-Null
    # Loki leaves out the whole file if it cannot read one of the rules.
    $loaded = @(Wait-Loki { (Invoke-RestMethod "$address/prometheus/api/v1/rules").data.groups.rules } 'Loki refused the rules.')
    if (Compare-Object @($alerts.Keys) @($loaded.name)) { throw "Unexpected alerts: $($loaded.name -join ', ')" }

    $now = "$([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds())000000"
    $streams = @(foreach ($event in $known) {
        $line = @{ level = 'INFO'; msg = "event=$event subscription=`"orders`" partition=0" } | ConvertTo-Json -Compress
        @{ stream = @{ container = 'pillion'; namespace = 'test'; pod = $event }; values = @(, @($now, $line)) }
    })
    $body = @{ streams = $streams } | ConvertTo-Json -Depth 6 -Compress
    Invoke-RestMethod "$address/loki/api/v1/push" -Method Post -ContentType 'application/json' -Body $body | Out-Null
    function Get-Pods([string]$Query) {
        $answer = Invoke-RestMethod "$address/loki/api/v1/query?query=$([Uri]::EscapeDataString($Query))"
        @($answer.data.result | ForEach-Object { $_.metric.pod } | Sort-Object)
    }
    $all = 'sum by (pod) (count_over_time({container="pillion"}[5m]))'
    Wait-Loki { @(Get-Pods $all).Count -eq $known.Count } 'The lines did not arrive.' | Out-Null
    foreach ($rule in $loaded) {
        $fired = @(Get-Pods $rule.query)
        $expected = @($alerts[$rule.name] | Sort-Object)
        if ("$fired" -ne "$expected") { throw "$($rule.name) should fire for '$expected' but fires for '$fired'" }
        Write-Output "ALERT_OK $($rule.name) events=$($fired.Count)"
    }
    Write-Output "LOKI_OK alerts=$($loaded.Count) events=$($known.Count)"
} finally {
    & $docker rm -f $id | Out-Null
}
