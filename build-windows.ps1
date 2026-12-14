$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
cargo build --workspace --release --locked
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host 'Executables: target\release\sftp-gui.exe and sftp-cli.exe'
