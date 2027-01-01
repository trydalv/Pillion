# Check the actual Maven artifact, including sources, against this checkout.
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
$version = '0.1.0-SNAPSHOT'
$folder = Join-Path $PSScriptRoot "build/maven/io/github/trydalv/pillion-kotlin/$version"
$prefix = Join-Path $folder "pillion-kotlin-$version"
foreach ($suffix in '.jar','-sources.jar','.pom','.module') {
    if (!(Test-Path -LiteralPath "$prefix$suffix" -PathType Leaf)) { throw "Missing $prefix$suffix" }
}
foreach ($suffix in '.jar','-sources.jar') {
    $jar = [IO.Compression.ZipFile]::OpenRead("$prefix$suffix")
    try { foreach ($name in 'LICENSE', 'NOTICE') { if (!$jar.GetEntry("META-INF/$name")) { throw "$name missing from $prefix$suffix" } } } finally { $jar.Dispose() }
}
$source = Join-Path $PSScriptRoot 'kotlin/src/main/kotlin'
$archive = [IO.Compression.ZipFile]::OpenRead("$prefix-sources.jar")
try {
    foreach ($file in Get-ChildItem -LiteralPath $source -Filter '*.kt' -Recurse -File) {
        $name = $file.FullName.Substring($source.Length + 1).Replace('\','/')
        $entry = $archive.GetEntry($name)
        if (!$entry) { throw "Source missing from SDK artifact: $name" }
        $reader = [IO.StreamReader]::new($entry.Open())
        try { $packed = $reader.ReadToEnd() } finally { $reader.Dispose() }
        $local = [IO.File]::ReadAllText($file.FullName)
        if ($packed.Replace("`r`n","`n") -cne $local.Replace("`r`n","`n")) {
            throw "SDK source changed since build: $name"
        }
    }
} finally {
    $archive.Dispose()
}
Write-Output "M4_ARTIFACT_OK $version"
