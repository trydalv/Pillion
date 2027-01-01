# Render only. Does not use a cluster or apply any objects.
$ErrorActionPreference='Stop'
$cli=Get-Command kubectl -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
$kubectl=if ($cli) { $cli.Source } else { Join-Path $HOME 'AppData/Local/Programs/DockerDesktop/resources/bin/kubectl.exe' }
function Get-RenderedManifest([string]$Path) {
    $yaml=& $kubectl kustomize (Join-Path $PSScriptRoot $Path)
    if ($LASTEXITCODE -ne 0) { throw "Render failed for $Path" }
    return ($yaml -join [char]10)
}
$base=Get-RenderedManifest 'confluent'
$scaled=Get-RenderedManifest 'scaled'
if ($base -notmatch '(?m)^  replicas: 0$' -or $base -match 'kind: ScaledObject') { throw 'Unsafe default replica ownership' }
$objects=$scaled -split '(?m)^---$'
$deployment=@($objects | Where-Object { $_ -match '(?m)^kind: Deployment$' })
$scaler=@($objects | Where-Object { $_ -match '(?m)^kind: ScaledObject$' })
if ($deployment.Count -ne 1 -or $deployment[0] -match '(?m)^  replicas:' -or $scaler.Count -ne 1 -or $scaled -match 'kind: Application') { throw 'Unexpected controller ownership' }
$config=Get-Content -Raw (Join-Path $PSScriptRoot 'confluent/config/sidecar.json') | ConvertFrom-Json
foreach ($value in @($config.Broker,$config.Subscriptions.incoming.Group,$config.Subscriptions.incoming.Topic,'replace-worker','replace-lag-reader')) {
    if (!$scaler[0].Contains($value)) { throw "Scaler mismatch for $value" }
}
$dashboard=Get-Content -Raw -Encoding utf8 (Join-Path $PSScriptRoot 'observability/dashboard.json') | ConvertFrom-Json
if ($dashboard.panels.Count -ne 9) { throw "Expected 9 dashboard panels but found $($dashboard.panels.Count)" }
# The test application: both variants must render and pin the schemas that the application has.
foreach ($name in 'local','confluent') {
    $files=Join-Path $PSScriptRoot "../bench/pilot/k8s/$name"
    $yaml=Get-RenderedManifest "../bench/pilot/k8s/$name"
    if (([regex]::Matches($yaml,'(?m)^kind: Deployment$')).Count -lt 3) { throw "Missing deployments in $name" }
    $pilot=Get-Content -Raw (Join-Path $files 'sidecar.json') | ConvertFrom-Json
    foreach ($version in 1,2) {
        $sum=(Get-FileHash -Algorithm SHA256 (Join-Path $PSScriptRoot "../bench/pilot/schemas/$version.avsc")).Hash.ToLowerInvariant()
        $pin=if ($name -eq 'local') { $pilot.WriterSHA256."pilot/$version" } else { ($pilot.Cloud.Pins | Where-Object { $_.Version -eq $version }).SHA256 }
        if ($pin -ne $sum) { throw "The digest of schema $version does not match in $name" }
    }
}
Write-Output 'M7_RENDER_OK'
