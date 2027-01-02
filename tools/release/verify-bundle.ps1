# Validate the versioned files in the actual upload. No private key or network access.
param(
    [Parameter(Mandatory)][ValidatePattern('^\d+\.\d+\.\d+(-(alpha|beta|rc)\.\d+)?$')][string]$Version,
    [Parameter(Mandatory)][string]$Bundle
)
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
if (!$env:SIGNING_PUBLIC_KEY -or !$env:SIGNING_PUBLIC_KEY.StartsWith('-----BEGIN PGP PUBLIC KEY BLOCK-----')) {
    throw 'Set SIGNING_PUBLIC_KEY to the release public key'
}
$hash = (Get-FileHash -LiteralPath $Bundle -Algorithm SHA256).Hash
$work = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString()))
try {
    $base = "pillion-kotlin-$Version"
    $path = "io/github/trydalv/pillion-kotlin/$Version/"
    $files = foreach ($suffix in '.jar','-sources.jar','-javadoc.jar','.pom','.module') {
        "$base$suffix"
        "$base$suffix.asc"
    }
    $zip = [IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $Bundle).Path)
    try {
        foreach ($entry in $zip.Entries) {
            if (!$entry.Name -and $entry.FullName.EndsWith('/')) { continue }
            $name = $entry.Name
            $artifact = $name -creplace '\.(md5|sha1|sha256|sha512)$',''
            if ($entry.FullName -cne "$path$name" -or $artifact -cnotin $files) {
                throw "Unexpected bundle entry $($entry.FullName)"
            }
            # Extract only exact names. A duplicate fails instead of replacing a verified file.
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, (Join-Path $work.FullName $name))
        }
    } finally { $zip.Dispose() }

    $ring = Join-Path $work.FullName 'release.gpg'
    $env:SIGNING_PUBLIC_KEY | gpg --batch --dearmor --output $ring
    if ($LASTEXITCODE) { throw 'Invalid release public key' }
    foreach ($file in $files) {
        $local = Join-Path $work.FullName $file
        if (!(Test-Path -LiteralPath $local -PathType Leaf)) { throw "Missing $file" }
        if (!$file.EndsWith('.asc')) {
            if (!(Test-Path -LiteralPath "$local.asc" -PathType Leaf)) { throw "Missing $file.asc" }
            gpgv --keyring $ring "$local.asc" $local
            if ($LASTEXITCODE) { throw "Invalid signature for $file" }
        }
        foreach ($alg in 'sha256','sha512','sha1','md5') {
            if (!(Test-Path -LiteralPath "$local.$alg")) {
                if ($alg -eq 'sha256' -and !$file.EndsWith('.asc')) { throw "Missing SHA256 for $file" }
                continue
            }
            if ((Get-FileHash -LiteralPath $local -Algorithm $alg).Hash -ne [IO.File]::ReadAllText("$local.$alg").Trim()) {
                throw "Wrong $alg for $file"
            }
        }
    }
    $prefix = Join-Path $work.FullName $base
    $pom = ([xml][IO.File]::ReadAllText("$prefix.pom")).project
    $module = (ConvertFrom-Json ([IO.File]::ReadAllText("$prefix.module"))).component
    if ($pom.groupId -cne 'io.github.trydalv' -or $pom.artifactId -cne 'pillion-kotlin' -or $pom.version -cne $Version -or
        $module.group -cne 'io.github.trydalv' -or $module.module -cne 'pillion-kotlin' -or $module.version -cne $Version) {
        throw 'Wrong Maven coordinates'
    }
    & "$PSScriptRoot/../../sdk/verify.ps1" -Version $Version -Folder $work.FullName
    if ((Get-FileHash -LiteralPath $Bundle -Algorithm SHA256).Hash -ne $hash) { throw 'Bundle changed during verification' }
    if ($env:GITHUB_ENV) { Add-Content -LiteralPath $env:GITHUB_ENV -Value "BUNDLE_SHA256=$hash" }
    Write-Output "BUNDLE_OK $Version $hash"
} finally {
    Remove-Item -LiteralPath $work.FullName -Recurse -Force
}
