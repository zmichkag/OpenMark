param(
    [string]$GoExe = (Join-Path $PSScriptRoot '.tools/go-win7/bin/go.exe')
)

$ErrorActionPreference = 'Stop'

function Get-WindowsImageTarget {
    param([string]$Path)

    $reader = [IO.BinaryReader]::new([IO.File]::OpenRead($Path))
    try {
        if ($reader.ReadUInt16() -ne 0x5a4d) { throw 'Missing MZ signature.' }
        $reader.BaseStream.Position = 0x3c
        $reader.BaseStream.Position = $reader.ReadUInt32()
        if ($reader.ReadUInt32() -ne 0x00004550 -or $reader.ReadUInt16() -ne 0x8664) {
            throw 'The target is not a Windows AMD64 image.'
        }
        $reader.BaseStream.Position += 18
        if ($reader.ReadUInt16() -ne 0x20b) { throw 'Missing PE32+ optional header.' }
        $reader.BaseStream.Position += 38
        $os = [version]::new($reader.ReadUInt16(), $reader.ReadUInt16())
        $reader.BaseStream.Position += 4
        $subsystem = [version]::new($reader.ReadUInt16(), $reader.ReadUInt16())
        return [PSCustomObject]@{ OS = $os; Subsystem = $subsystem }
    } finally {
        $reader.Dispose()
    }
}

if (-not (Test-Path -LiteralPath $GoExe -PathType Leaf)) {
    throw 'Install XTLS/go-win7 patched-1.27.4 in .tools/go-win7 or pass -GoExe. See docs/build-windows-legacy.md.'
}
$GoExe = (Resolve-Path -LiteralPath $GoExe).Path
$toolchainRoot = Split-Path -Parent (Split-Path -Parent $GoExe)
$settings = @{
    GOROOT      = $toolchainRoot
    GOTOOLCHAIN = 'local'
    GOWORK      = 'off'
    GOOS        = 'windows'
    GOARCH      = 'amd64'
    GOAMD64     = 'v1'
    CGO_ENABLED = '0'
}
$saved = @{}
$outputDir = Join-Path $PSScriptRoot 'bin'
$output = Join-Path $outputDir 'AstraPrint-windows-legacy-amd64.exe'
$staged = Join-Path $outputDir ('.legacy-' + [guid]::NewGuid().ToString('N') + '.exe')

Push-Location $PSScriptRoot
try {
    foreach ($name in $settings.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, $settings[$name], 'Process')
    }
    & $GoExe version
    if ($LASTEXITCODE -ne 0) { throw 'Cannot run the selected Go SDK.' }

    $version = git describe --tags --always --dirty
    if ($LASTEXITCODE -ne 0) { throw 'Cannot determine Git version.' }
    $commit = git rev-parse --short HEAD
    if ($LASTEXITCODE -ne 0) { throw 'Cannot determine Git commit.' }
    $date = [DateTime]::UtcNow.ToString('yyyy-MM-ddTHH:mm:ssZ')
    $flags = @(
        '-s -w'
        "-X rovnoMark/internal/version.Version=$version-legacy"
        "-X rovnoMark/internal/version.GitCommit=$commit"
        "-X rovnoMark/internal/version.BuildDate=$date"
        '-X rovnoMark/internal/brand.Name=AstraPrint'
        '-X rovnoMark/internal/brand.Vendor=AstraForce'
        '-X rovnoMark/internal/brand.SupportURL=support@AstraForce.ru'
    ) -join ' '

    New-Item -ItemType Directory -Force -Path $outputDir | Out-Null
    & $GoExe run ./tools/winbuild "$version-legacy" AstraPrint AstraForce (Split-Path -Leaf $output) -buildvcs=false -mod=readonly -trimpath -ldflags $flags -o $staged ./cmd/gateway
    if ($LASTEXITCODE -ne 0) { throw 'Legacy build failed.' }

    $target = Get-WindowsImageTarget -Path $staged
    $server2012R2 = [version]'6.3'
    if ($target.OS -gt $server2012R2 -or $target.Subsystem -gt $server2012R2) {
        throw "PE requires OS $($target.OS), subsystem $($target.Subsystem). Use the patched Go SDK for Windows Server 2012 R2."
    }
    Write-Host "PE target: AMD64, OS $($target.OS), subsystem $($target.Subsystem)"
    Move-Item -LiteralPath $staged -Destination $output -Force
    Get-Item -LiteralPath $output
} finally {
    foreach ($name in $saved.Keys) {
        [Environment]::SetEnvironmentVariable($name, $saved[$name], 'Process')
    }
    Pop-Location
    if (Test-Path -LiteralPath $staged -PathType Leaf) {
        Remove-Item -LiteralPath $staged
    }
}
