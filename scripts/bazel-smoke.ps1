#requires -Version 7.0
# Windows Bazel 7.6.1. The input nonce forces a cold miss even on a reused server.
param(
    [string]$Url = 'http://127.0.0.1:8080',
    [string]$Bazel = 'bazel',
    [string]$Scratch = [IO.Path]::GetTempPath()
)
$ErrorActionPreference = 'Stop'
$Bazel = (Get-Command $Bazel -CommandType Application).Source
$nonce = [guid]::NewGuid().ToString('N')
$base = (Resolve-Path -LiteralPath $Scratch).Path
$root = (New-Item -ItemType Directory -Path (Join-Path $base "bz$($nonce.Substring(0,8))")).FullName
Push-Location $root
try {
    Set-Content WORKSPACE 'workspace(name="smoke")'
    Set-Content BUILD 'genrule(name="copy",srcs=["in.txt"],outs=["out.txt"],cmd_bat="copy /Y $(location in.txt) $@ >nul")'
    Set-Content in.txt $nonce
    $expected = (Get-FileHash in.txt).Hash
    foreach ($pass in 'cold','warm') {
        $log = & $Bazel --ignore_all_rc_files --batch "--output_user_root=$root/u" "--output_base=$root/$pass" build `
            --noenable_bzlmod --repository_disable_download --color=no --noshow_progress `
            --noexperimental_remote_cache_async "--remote_cache=$Url" //:copy 2>&1 | Out-String
        Write-Host $log
        if ($LASTEXITCODE -ne 0) { throw "$pass build failed" }
        if (($log -match '\b1 remote cache hit\b') -ne ($pass -eq 'warm')) {
            throw "Unexpected remote cache result on $pass build"
        }
        if ((Get-FileHash bazel-bin/out.txt).Hash -ne $expected) { throw "$pass output mismatch" }
    }
    Write-Host "PASS: cold build, warm remote hit, both outputs SHA-256 $expected"
} finally {
    Pop-Location
    if ([IO.Path]::GetDirectoryName($root) -eq [IO.Path]::TrimEndingDirectorySeparator($base) -and
        [IO.Path]::GetFileName($root) -eq "bz$($nonce.Substring(0,8))") {
        Remove-Item -LiteralPath $root -Recurse -Force
    }
}
