# Runs as a detached task. The uploaded script and executable share a unique stem.
param(
    [string]$Root, [string]$Bin, [string]$Task,
    [string]$Tag, [string]$Commit
)
$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $Root
$stem = Join-Path $PSScriptRoot ([IO.Path]::GetFileNameWithoutExtension($PSCommandPath))
$version = "$Tag+" + $Commit.Substring(0, 7)
$logPath = Join-Path $PSScriptRoot 'upgrade.log'

function Write-Log($message) {
    "[$(Get-Date -Format s)] $stem $message" | Out-File $logPath -Append -Encoding utf8 -ErrorAction SilentlyContinue
}

function Publish-State($value) {
    Write-Log $value
    Set-Content -LiteralPath "$stem.state" -Value $value -Encoding ASCII
}

function Stop-Bridge {
    Stop-ScheduledTask -TaskName $Task
    for ($i = 0; $i -lt 10; $i++) {
        $running = Get-Process mesh-bridge -ErrorAction SilentlyContinue | Where-Object { $_.Path -eq $Bin }
        if (!$running) { return }
        Start-Sleep 1
    }
    $running | Stop-Process -Force
    $running | Wait-Process -Timeout 5
}

# Check the running process via the bridge control protocol, including its build ID.
function Wait-Bridge($expected) {
    $probe = @'
import json, os, socket, sys
from dotenv import load_dotenv
load_dotenv('.env')
port = int(os.getenv('TAILCAT_CONTROL_PORT') or 19102)
with socket.create_connection(('127.0.0.1', port), timeout=2) as conn:
    conn.sendall(b'{"op":"hello","mux_id":"upgrade"}\n')
    event = json.loads(conn.makefile('rb').readline(65536))
    sys.exit(0 if event.get('type') == 'hello' and event.get('version') == sys.argv[1] else 1)
'@
    $deadline = (Get-Date).AddSeconds(45)
    do {
        $probe | python - $expected
        if ($LASTEXITCODE -eq 0) { return }
        Start-Sleep 1
    } while ((Get-Date) -lt $deadline)
    throw "No hello for $expected"
}

function Set-Maintenance($action) {
    python -c "from pathlib import Path; from bot.mesh.store import LocalMaintenanceBeacon; LocalMaintenanceBeacon(Path('.mesh/bridge_maintenance.json')).$action"
    if ($LASTEXITCODE -ne 0) { throw "Maintenance beacon failed" }
}

$previous = & $Bin --version
if ($LASTEXITCODE -ne 0 -or !$previous) { throw 'Cannot read previous version' }
Copy-Item -LiteralPath $Bin -Destination "$stem.prev"
Set-Maintenance 'mark(120)'
try {
    Stop-Bridge
    $out = python "$Root\.agents\skills\bridge-build\scripts\bridge_build.py" --prebuilt "$stem.exe" --tag $Tag --commit $Commit --json
    if ($LASTEXITCODE -ne 0) { throw "bridge_build failed ($LASTEXITCODE) $out" }
    Start-ScheduledTask -TaskName $Task
    Wait-Bridge $version
    Set-Maintenance 'clear()'
    Publish-State "READY $version"

    # Losing the mesh or the coordinator must not strand the new installation.
    $deadline = (Get-Date).AddSeconds(300)
    while ((Get-Date) -lt $deadline) {
        $decision = Get-Content -LiteralPath "$stem.decision" -ErrorAction SilentlyContinue
        if ($decision -eq 'commit') {
            Wait-Bridge $version
            Publish-State "COMMITTED $version"
            return
        }
        if ($decision -eq 'rollback') { throw 'Coordinator requested rollback' }
        Start-Sleep 2
    }
    throw 'Confirmation timed out'
} catch {
    Write-Log "Rolling back: $_"
    try {
        try { Set-Maintenance 'mark(120)' } catch { Write-Log "$_" }
        Stop-Bridge
        Copy-Item -LiteralPath "$stem.prev" -Destination $Bin -Force
        Start-ScheduledTask -TaskName $Task
        Wait-Bridge $previous
        Set-Maintenance 'clear()'
        Publish-State 'ROLLED_BACK'
    } catch {
        Write-Log "Recovery failed: $_"
        Publish-State 'FAILED'
        throw
    }
} finally {
    Remove-Item -LiteralPath "$stem.exe" -ErrorAction SilentlyContinue
}
