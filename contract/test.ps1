# Windows PowerShell 5.1+ with Docker Desktop running Linux containers.
$ErrorActionPreference = 'Stop'
$cli = Get-Command docker.exe -ErrorAction SilentlyContinue
$docker = if ($cli) { $cli.Source } else {
    Join-Path $HOME 'AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
}
if (!(Test-Path -LiteralPath $docker)) { throw 'Docker Desktop CLI not found.' }
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $run = [guid]::NewGuid().ToString('N')
    $dest = "contract/build/$run"
    $log = Join-Path $PSScriptRoot 'interop.log'
    # Docker build progress goes to stderr even on success.
    $ErrorActionPreference = 'Continue'
    & $docker build --progress=plain -f contract/Dockerfile --build-arg "TEST_RUN=$run" --output "type=local,dest=$dest" . 2>&1 |
        ForEach-Object { "$_" } | Tee-Object -FilePath $log | Out-Host
    $code = $LASTEXITCODE
    $ErrorActionPreference = 'Stop'
    if ($code -ne 0) { throw "Contract build failed. See $log" }
    if (!(Test-Path "$dest/result.txt") -or !(Select-String -Path "$dest/result.txt" -Pattern '^M2_INTEROP_OK$' -Quiet)) {
        throw 'No successful cross-language result'
    }
    Get-Content "$dest/result.txt"
    Write-Host "Generated bindings and descriptor in $dest"
} finally {
    Pop-Location
}
