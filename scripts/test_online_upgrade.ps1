# Run with pwsh on Unix. Keep all task, installer and control operations local.
$ErrorActionPreference = 'Stop'
function Stop-ScheduledTask { param($TaskName) }
function Start-ScheduledTask { param($TaskName) }
function Get-Process { param($Name) }
function Start-Sleep { param($Seconds) $global:clock = $global:clock.AddSeconds(301) }
function Get-Date {
    param($Format)
    if ($Format) { return $global:clock.ToString($Format) }
    return $global:clock
}
function python {
    $global:LASTEXITCODE = 0
    if ($args -contains '--prebuilt') {
        Set-Content $binary 'replacement'
        if ($scenario -eq 'installer') { $global:LASTEXITCODE = 1 }
    } elseif ($args[0] -eq '-') {
        $null = $input | Out-String
        $expected = if ((Get-Content $binary) -eq 'replacement') { 'release+1234567' } else { 'old' }
        if ($args[1] -ne $expected -or ($scenario -eq 'wrong-version' -and $expected -ne 'old')) {
            $global:LASTEXITCODE = 1
        }
    }
}
foreach ($scenario in 'commit','installer','wrong-version','rollback','disconnected') {
    $global:clock = [datetime]::Now
    $dir = [IO.Directory]::CreateTempSubdirectory().FullName
    Push-Location $dir
    try {
        $binary = "$dir/bridge"
        Set-Content $binary "#!/bin/sh`necho old"
        chmod +x $binary
        Copy-Item "$PSScriptRoot/online_upgrade.ps1" ./run.ps1
        if ($scenario -ne 'disconnected') {
            Set-Content run.decision $(if ($scenario -eq 'rollback') { 'rollback' } else { 'commit' })
        }
        & ./run.ps1 -Root $dir -Task test -Bin $binary -Tag release -Commit 123456789
        $state = Get-Content run.state
        if ($scenario -eq 'commit') {
            if ($state -ne 'COMMITTED release+1234567') { throw "Unexpected state $state" }
        } elseif ($state -ne 'ROLLED_BACK' -or (Compare-Object (Get-Content run.prev) (Get-Content $binary))) {
            throw "Rollback failed for $scenario"
        }
        Write-Output "$scenario -> $state"
    } finally {
        Pop-Location
        Remove-Item -LiteralPath $dir -Recurse -Force
    }
}
