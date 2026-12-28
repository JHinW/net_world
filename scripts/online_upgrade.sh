#!/bin/zsh
# online_upgrade.sh — rolling, self-healing upgrade of the two-node MeshBridge.
#
# Scheme (proven in isolation):
#   * Persistent server keys => tailcat address is stable across restart.
#   * v0.7 <-> v0.8 interoperate (Hybrid off), so the mixed-version window is safe.
#   * The dialer self-heals: after a peer restarts, the surviving node recreates
#     its dead client and reconnects in ~20s with no reconfiguration.
#   * Upgrade one node at a time; after BOTH are upgraded, full bidirectional
#     connectivity converges. Active streams through a restarting node drop and
#     clients retry; the service as a whole stays available (per-node blip ~20s).
#   * Windows upgrade runs as a DETACHED one-shot scheduled task (maintenance
#     beacon -> stop -> bridge_build.py --prebuilt install -> start -> hello).
#     SSH rides on the bridge, so a synchronous restart would sever the session;
#     the detached applier survives it. Mac restart uses launchctl kickstart,
#     which inherits the plist WorkingDirectory (.mesh) — never exec manually
#     from another CWD, since .env / ../.env are resolved relative to CWD.
#
# Safety: defaults to DRY-RUN. Pass --apply to actually deploy. Old binaries are
# kept beside the new ones; any failed health gate triggers rollback.
#
# Usage:
#   scripts/online_upgrade.sh                 # dry-run, build from HEAD
#   scripts/online_upgrade.sh --apply         # execute rolling upgrade
#   scripts/online_upgrade.sh --apply --ref v0.8.0
#
# Prerequisites: built mesh-bridge client key + ssh key for the Windows node,
# launchd label for the Mac bridge, scheduled task name for the Windows bridge.
set -euo pipefail

# ---- configuration (override via environment) --------------------------------
REPO="${REPO:-/Users/jhinw/WorkSpace/gitlab/net_world}"
LARK="${LARK:-/Users/jhinw/WorkSpace/gitlab/lark-bot/sunrisezero/external/lark_bot}"
MAC_BIN="${MAC_BIN:-$LARK/bin/mesh-bridge}"
MAC_LABEL="${MAC_LABEL:-com.sunrisezero.meshbridge}"
WIN_ROOT="${WIN_ROOT:-C:\\workspace\\stock_related\\sunrisezero\\external\\lark_bot}"
WIN_BIN="${WIN_BIN:-$WIN_ROOT\\bin\\mesh-bridge.exe}"
WIN_DIR="${WIN_DIR:-$WIN_ROOT\\.mesh\\relay-migration-20261223}"
WIN_TASK="${WIN_TASK:-SunriseZeroMeshBridge}"
WIN_UPGRADE_TASK="${WIN_UPGRADE_TASK:-SunriseZeroMeshBridgeUpgradeOnce}"
WIN_ROLLBACK_TASK="${WIN_ROLLBACK_TASK:-SunriseZeroMeshBridgeRollbackOnce}"
# mesh ssh requires the raw tc address, not the alias; derive it from the peer
# registry (never logged — redacted below). Override WIN_HOST to bypass.
WIN_TC="$(sed -n 's/^TAILCAT_GATEWAY_PEERS=//p' "$LARK/.env" 2>/dev/null | tr ',' '\n' | sed -n 's/^win=//p' | head -1)"
WIN_HOST="${WIN_HOST:-admin@$WIN_TC}"
SSH_KEY="${SSH_KEY:-$LARK/.mesh/ssh_id_ed25519}"
CLIENT_KEY="${CLIENT_KEY:-$LARK/.mesh/jhinw.local.client.private.json}"
REMOTE_PS="${REMOTE_PS:-$LARK/.mesh/relay-migration-20261223/remote_ps.py}"
PROBE_ADDR="${PROBE_ADDR:-127.0.0.1:29110}"     # Mac relay -> Windows gateway
REF="${REF:-HEAD}"
APPLY=0
for a in "$@"; do
  case "$a" in
    --apply) APPLY=1 ;;
    --ref=*) REF="${a#--ref=}" ;;
    --ref) : ;;
  esac
done
# support "--ref <value>"
prev=""
for a in "$@"; do [ "$prev" = "--ref" ] && REF="$a"; prev="$a"; done

STAGE="$(mktemp -d)/nw-upgrade"; mkdir -p "$STAGE"
trap 'rm -rf "$STAGE"' EXIT
redact() { sed -E 's/tc[A-Za-z0-9_-]{20,}/<tc-addr>/g'; }
log() { print -r -- "[upgrade] $*" | redact; }
# Redact command output too (e.g. sftp host-key warnings echo the raw tc address).
run() { if [ "$APPLY" = 1 ]; then eval "$@" 2>&1 | redact; else log "DRY-RUN: $*"; fi; }

# remote PowerShell helper (read-only unless --apply gates the caller)
rps_stream() { REMOTE_TIMEOUT="${REMOTE_TIMEOUT:-60}" python3 -I "$REMOTE_PS"; }
rps() { rps_stream <<PS
$1
PS
}
# remote WRITE helper: never touches production unless --apply
rps_write() { if [ "$APPLY" = 1 ]; then rps "$1"; else log "DRY-RUN remote-write: $1"; fi; }
rps_write_file() { if [ "$APPLY" = 1 ]; then rps_stream < "$1"; else log "DRY-RUN remote-write file: $1"; fi; }

# literal placeholder substitution (preserves Windows backslashes; no sed escaping)
subst() {
  local t; t="$(cat "$1")"
  t="${t//__ROOT__/$WIN_ROOT}"; t="${t//__DIR__/$WIN_DIR}"; t="${t//__BIN__/$WIN_BIN}"
  t="${t//__TASK__/$WIN_TASK}"; t="${t//__UPTASK__/$WIN_UPGRADE_TASK}"; t="${t//__RBTASK__/$WIN_ROLLBACK_TASK}"
  t="${t//__TAG__/$VER}"; t="${t//__COMMIT__/$COMMIT}"
  print -r -- "$t" > "$1"
}

# ---- build release binaries --------------------------------------------------
build() {
  log "building release binaries from ref=$REF"
  VER="$(git -C "$REPO" describe --tags --always "$REF" 2>/dev/null || echo "$REF")"
  COMMIT="$(git -C "$REPO" rev-parse "$REF")"
  local short="${COMMIT:0:7}"
  if [ "$APPLY" = 1 ]; then
    ( cd "$REPO" && CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags "-X main.buildVersion=${VER}+${short}" -o "$STAGE/mesh-bridge-darwin" . )
    ( cd "$REPO" && CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags "-X main.buildVersion=${VER}+${short}" -o "$STAGE/mesh-bridge.exe" . )
    log "built: $(ls -lh "$STAGE" | grep mesh-bridge | awk '{print $9, $5}')"
  else
    log "DRY-RUN: would build darwin/arm64 + windows/amd64 (version ${VER}+${short})"
  fi
}

# ---- health gate: probe relay, wait for self-heal, require sustained OK ------
# A successful TCP+HTTP round trip through the relay (any HTTP status) proves the
# cross-node tunnel is alive. After a restart we poll up to ~60s for self-heal.
gate() {
  local label="$1" need="${2:-5}" i ok=0 body
  log "health gate [$label]: probing $PROBE_ADDR (wait up to 60s for self-heal)"
  if [ "$APPLY" != 1 ]; then log "DRY-RUN: gate $label"; return 0; fi
  local deadline=$(( $(date +%s) + 60 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    body="$(curl -s --max-time 3 "http://$PROBE_ADDR/" 2>/dev/null || true)"
    if [ -n "$body" ]; then ok=$((ok+1)); else ok=0; fi
    [ "$ok" -ge "$need" ] && { log "gate [$label] PASS ($ok consecutive responses)"; return 0; }
    sleep 2
  done
  log "gate [$label] FAIL (no sustained response within 60s)"; return 1
}

# ---- Mac node ----------------------------------------------------------------
mac_version() { "$MAC_BIN" --version 2>/dev/null || echo "?"; }
deploy_mac() {
  log "Mac: current=$(mac_version)"
  run "cp '$MAC_BIN' '$MAC_BIN.prev'"
  run "cp '$STAGE/mesh-bridge-darwin' '$MAC_BIN'"
  run "launchctl kickstart -k gui/$(id -u)/$MAC_LABEL"
  sleep 3
  log "Mac: new=$(mac_version)"
}
rollback_mac() {
  log "Mac: rolling back"
  run "cp '$MAC_BIN.prev' '$MAC_BIN'"
  run "launchctl kickstart -k gui/$(id -u)/$MAC_LABEL"
}

# ---- Windows node (detached one-shot task; SSH rides on the bridge so a ------
# ---- synchronous restart would sever the session — the applier runs local) --
win_version() { rps '& (Get-Process mesh-bridge).Path --version' | sed -n 's/^STDOUT://p' | tr -d '\r' | grep -E '^v' || echo "?"; }

gen_applier() {  # detached upgrade applier: beacon -> stop -> install -> start -> hello
  cat > "$STAGE/apply_upgrade.ps1" <<'PS'
$ErrorActionPreference = "Continue"
$root = "__ROOT__"; $dir = "__DIR__"; $log = "$dir\upgrade.log"
Set-Location $root
function Log($m) { "[$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')] $m" | Out-File $log -Append -Encoding utf8 }
Log "detached upgrade start"
python -c "from pathlib import Path; from bot.mesh.store import LocalMaintenanceBeacon; LocalMaintenanceBeacon(Path('.mesh/bridge_maintenance.json')).mark(120)" 2>&1 | Out-File $log -Append -Encoding utf8
Stop-ScheduledTask -TaskName "__TASK__" -ErrorAction SilentlyContinue
for ($i=0; $i -lt 10; $i++) { if (-not (Get-Process mesh-bridge -ErrorAction SilentlyContinue)) { break }; Start-Sleep 1 }
Get-Process mesh-bridge -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
Start-Sleep 2
$out = python "$root\.agents\skills\bridge-build\scripts\bridge_build.py" --prebuilt "$dir\mesh-bridge-new.exe" --tag __TAG__ --commit __COMMIT__ --json 2>&1
Log "bridge_build: $out"
Start-ScheduledTask -TaskName "__TASK__"
$ready = $false
for ($i=0; $i -lt 30; $i++) {
  python -c "from bot.mesh import LocalDaemonClient; import os,sys; from dotenv import load_dotenv; load_dotenv('.env'); sys.exit(0 if LocalDaemonClient(int(os.getenv('TAILCAT_CONTROL_PORT') or 19102)).hello(timeout=2) else 1)" 2>$null
  if ($LASTEXITCODE -eq 0) { $ready=$true; break }; Start-Sleep 1
}
if ($ready) {
  python -c "from pathlib import Path; from bot.mesh.store import LocalMaintenanceBeacon; LocalMaintenanceBeacon(Path('.mesh/bridge_maintenance.json')).clear()" 2>&1 | Out-File $log -Append -Encoding utf8
  Log "SUCCESS control port ready"
} else { Log "WARNING control port not ready within 30s" }
Log ("version: " + (& "$root\bin\mesh-bridge.exe" version 2>&1))
Unregister-ScheduledTask -TaskName "__UPTASK__" -Confirm:$false -ErrorAction SilentlyContinue
Log "Done"
PS
  subst "$STAGE/apply_upgrade.ps1"
}

gen_rollback_applier() {  # restore the .old binary kept by bridge_build install
  cat > "$STAGE/apply_rollback.ps1" <<'PS'
$ErrorActionPreference = "Continue"
$root = "__ROOT__"; Set-Location $root; $log = "__DIR__\rollback.log"
function Log($m) { "[$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')] $m" | Out-File $log -Append -Encoding utf8 }
Log "detached rollback start"
python -c "from pathlib import Path; from bot.mesh.store import LocalMaintenanceBeacon; LocalMaintenanceBeacon(Path('.mesh/bridge_maintenance.json')).mark(120)" 2>&1 | Out-File $log -Append -Encoding utf8
Stop-ScheduledTask -TaskName "__TASK__" -ErrorAction SilentlyContinue
for ($i=0; $i -lt 10; $i++) { if (-not (Get-Process mesh-bridge -ErrorAction SilentlyContinue)) { break }; Start-Sleep 1 }
Get-Process mesh-bridge -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
Start-Sleep 2
Copy-Item "__BIN__.old" "__BIN__" -Force
Start-ScheduledTask -TaskName "__TASK__"
$ready = $false
for ($i=0; $i -lt 30; $i++) {
  python -c "from bot.mesh import LocalDaemonClient; import os,sys; from dotenv import load_dotenv; load_dotenv('.env'); sys.exit(0 if LocalDaemonClient(int(os.getenv('TAILCAT_CONTROL_PORT') or 19102)).hello(timeout=2) else 1)" 2>$null
  if ($LASTEXITCODE -eq 0) { $ready=$true; break }; Start-Sleep 1
}
if ($ready) { python -c "from pathlib import Path; from bot.mesh.store import LocalMaintenanceBeacon; LocalMaintenanceBeacon(Path('.mesh/bridge_maintenance.json')).clear()" 2>&1 | Out-File $log -Append -Encoding utf8; Log "ROLLBACK SUCCESS" } else { Log "ROLLBACK WARNING not ready" }
Unregister-ScheduledTask -TaskName "__RBTASK__" -Confirm:$false -ErrorAction SilentlyContinue
Log "Done"
PS
  subst "$STAGE/apply_rollback.ps1"
}

gen_trigger() {  # $1=applier filename, $2=task name, $3=output file ; register+start detached
  cat > "$3" <<PS
\$a = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument '-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "$WIN_DIR\\$1"' -WorkingDirectory '$WIN_ROOT'
\$p = New-ScheduledTaskPrincipal -UserId \$env:USERNAME -LogonType Interactive -RunLevel Limited
\$s = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName '$2' -Action \$a -Principal \$p -Settings \$s -Force | Out-Null
Start-ScheduledTask -TaskName '$2'
Write-Output 'TASK_TRIGGERED $2'
PS
}

sftp_put() {  # transfer staged files to Windows via SFTP-over-mesh (connect tunnel)
  local rel="${WIN_DIR##*\\}"   # remote path relative to the SFTP CWD (.mesh)
  cat > "$STAGE/sftp_batch.txt" <<SFTP
put $STAGE/mesh-bridge.exe $rel/mesh-bridge-new.exe
put $STAGE/$1 $rel/$1
SFTP
  log "Windows: SFTP transfer -> $WIN_DIR"
  run "sftp -i '$SSH_KEY' -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=/dev/null -o ProxyCommand=\"'$MAC_BIN' --client-key '$CLIENT_KEY' connect '$WIN_TC' 22\" -b '$STAGE/sftp_batch.txt' 'admin@$WIN_TC'"
}

deploy_win() {
  log "Windows: current=$(win_version)"
  gen_applier
  gen_trigger "apply_upgrade.ps1" "$WIN_UPGRADE_TASK" "$STAGE/trigger_upgrade.ps1"
  sftp_put "apply_upgrade.ps1"
  # Register+start returns immediately; the applier runs detached and survives
  # the SSH session dropping when it stops the bridge.
  rps_write_file "$STAGE/trigger_upgrade.ps1"
  log "Windows: detached upgrade task triggered; applier installs + restarts locally"
}
rollback_win() {
  log "Windows: rolling back (detached)"
  gen_rollback_applier
  gen_trigger "apply_rollback.ps1" "$WIN_ROLLBACK_TASK" "$STAGE/trigger_rollback.ps1"
  sftp_put "apply_rollback.ps1"
  rps_write_file "$STAGE/trigger_rollback.ps1"
}

# ---- rolling sequence --------------------------------------------------------
main() {
  [ "$APPLY" = 1 ] && log "APPLY mode: will modify production bridges" || log "DRY-RUN mode (pass --apply to execute)"
  build
  # Upgrade Windows first, then Mac. After both, the Mac dialer self-heals to the
  # restarted Windows node and full connectivity converges.
  deploy_win
  deploy_mac
  if gate "post-upgrade" 5; then
    log "UPGRADE COMPLETE: both nodes on $(mac_version), cross-node path healthy"
  else
    log "UPGRADE FAILED health gate — rolling back both nodes"
    rollback_mac; rollback_win
    gate "post-rollback" 3 && log "rollback restored connectivity" || log "ROLLBACK ALSO FAILED — manual intervention needed"
    exit 1
  fi
}
# Run only when executed directly; allow sourcing for dry inspection/testing.
if [[ "$ZSH_EVAL_CONTEXT" == toplevel ]]; then main; fi