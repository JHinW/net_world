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
WIN_BIN="${WIN_BIN:-C:\\workspace\\stock_related\\sunrisezero\\external\\lark_bot\\bin\\mesh-bridge.exe}"
WIN_TASK="${WIN_TASK:-SunriseZeroMeshBridge}"
WIN_HOST="${WIN_HOST:-admin@jhinw-pc}"          # resolved via mesh, not DNS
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
log() { print -r -- "[upgrade] $*"; }
run() { if [ "$APPLY" = 1 ]; then eval "$@"; else log "DRY-RUN: $*"; fi; }

# remote PowerShell helper (read-only unless --apply gates the caller)
rps() { cat <<PS | REMOTE_TIMEOUT="${REMOTE_TIMEOUT:-60}" python3 -I "$REMOTE_PS"
$1
PS
}
# remote WRITE helper: never touches production unless --apply
rps_write() { if [ "$APPLY" = 1 ]; then rps "$1"; else log "DRY-RUN remote-write: $1"; fi; }

# ---- build release binaries --------------------------------------------------
build() {
  log "building release binaries from ref=$REF"
  local ver; ver="$(git -C "$REPO" describe --tags --always "$REF" 2>/dev/null || echo "$REF")"
  local commit; commit="$(git -C "$REPO" rev-parse --short "$REF")"
  if [ "$APPLY" = 1 ]; then
    ( cd "$REPO" && GOOS=darwin GOARCH=arm64 go build -ldflags "-X main.buildVersion=${ver}+${commit}" -o "$STAGE/mesh-bridge-darwin" . )
    ( cd "$REPO" && GOOS=windows GOARCH=amd64 go build -ldflags "-X main.buildVersion=${ver}+${commit}" -o "$STAGE/mesh-bridge.exe" . )
    log "built: $(ls -lh "$STAGE" | grep mesh-bridge | awk '{print $9, $5}')"
  else
    log "DRY-RUN: would build darwin/arm64 + windows/amd64 (version ${ver}+${commit})"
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

# ---- Windows node ------------------------------------------------------------
win_version() { rps '& (Get-Process mesh-bridge).Path --version' | sed -n 's/^STDOUT://p' | tr -d '\r' | grep -E '^v' || echo "?"; }
transfer_win() {
  # Transfer via SFTP over the mesh (ProxyCommand uses the mesh ssh transport).
  log "Windows: transferring binary via SFTP-over-mesh"
  run "sftp -i '$SSH_KEY' -o ProxyCommand=\"'$MAC_BIN' --client-key '$CLIENT_KEY' ssh -i '$SSH_KEY' $WIN_HOST\" -b - '$WIN_HOST' <<'SFTP'
put '$STAGE/mesh-bridge.exe' '$WIN_BIN.new'
SFTP"
}
deploy_win() {
  log "Windows: current=$(win_version)"
  transfer_win
  rps_write "Copy-Item '$WIN_BIN' '$WIN_BIN.prev' -Force; Move-Item '$WIN_BIN.new' '$WIN_BIN' -Force; Stop-ScheduledTask -TaskName '$WIN_TASK'; Start-Sleep 2; Start-ScheduledTask -TaskName '$WIN_TASK'"
  sleep 5
  log "Windows: new=$(win_version)"
}
rollback_win() {
  log "Windows: rolling back"
  rps_write "Move-Item '$WIN_BIN.prev' '$WIN_BIN' -Force; Stop-ScheduledTask -TaskName '$WIN_TASK'; Start-Sleep 2; Start-ScheduledTask -TaskName '$WIN_TASK'"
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
main