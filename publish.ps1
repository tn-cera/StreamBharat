$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
function Invoke-CheckedCommand {
    param([string]$CommandName, [string[]]$Arguments)
    & $CommandName @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$CommandName failed" }
}
gh auth status
if ($LASTEXITCODE -ne 0) { Invoke-CheckedCommand gh @('auth','login','--web') }
if (-not (Test-Path .git)) {
    Invoke-CheckedCommand git @('init','-b','main')
    Invoke-CheckedCommand git @('add','.')
    Invoke-CheckedCommand git @('-c','user.name=StreamBharat','-c','user.email=streambharat@localhost','commit','-m','Build StreamBharat streaming analytics platform')
}
Invoke-CheckedCommand gh @('repo','create','StreamBharat','--private','--source=.','--remote=origin','--push')
