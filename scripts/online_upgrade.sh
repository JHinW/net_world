#!/bin/zsh
# Rolling upgrade for the macOS launchd / Windows scheduled-task deployment.
# See README.md for prerequisites. Defaults to a local dry run.
set -euo pipefail
SCRIPT_DIR=${0:A:h}
REPO="${REPO:-$SCRIPT_DIR:h}"
LARK="${LARK:-/Users/jhinw/WorkSpace/gitlab/lark-bot/sunrisezero/external/lark_bot}"
MAC_BIN="${MAC_BIN:-$LARK/bin/mesh-bridge}"
MAC_LABEL="${MAC_LABEL:-com.sunrisezero.meshbridge}"
WIN_ROOT="${WIN_ROOT:-C:\\workspace\\stock_related\\sunrisezero\\external\\lark_bot}"
WIN_BIN="${WIN_BIN:-$WIN_ROOT\\bin\\mesh-bridge.exe}"
WIN_DIR="${WIN_DIR:-$WIN_ROOT\\.mesh\\relay-migration-20261223}"
WIN_TASK="${WIN_TASK:-SunriseZeroMeshBridge}"
WIN_UPGRADE_TASK="${WIN_UPGRADE_TASK:-SunriseZeroMeshBridgeUpgradeOnce}"
SSH_KEY="${SSH_KEY:-$LARK/.mesh/ssh_id_ed25519}"
CLIENT_KEY="${CLIENT_KEY:-$LARK/.mesh/jhinw.local.client.private.json}"
REMOTE_PS="${REMOTE_PS:-$LARK/.mesh/relay-migration-20261223/remote_ps.py}"
PROBE_ADDR="${PROBE_ADDR:-127.0.0.1:29110}"     # Mac relay -> Windows gateway
REF="${REF:-HEAD}"
APPLY=0
while (( $# )); do
  case "$1" in
    --apply) APPLY=1 ;;
    --ref=*) REF="${1#--ref=}" ;;
    --ref) (( $# >= 2 )) && [[ "$2" != -* ]] || { print -u2 'Missing --ref value'; exit 2; }
           shift; REF="$1" ;;
    *) print -u2 'Unknown option'; exit 2 ;;
  esac
  shift
done

redact() { sed -E 's/tc[A-Za-z0-9_-]{20,}/<tc-addr>/g'; }
log() { print -r -- "[upgrade] $*" | redact; }

build() {
  COMMIT=$(git -C "$REPO" rev-parse --verify --end-of-options "$REF^{commit}")
  VER=$(git -C "$REPO" describe --tags --always "$COMMIT")
  [[ "$VER" =~ '^[a-zA-Z0-9._+/-]+$' ]] || { log "Unsupported version label"; return 1; }
  VERSION="$VER+${COMMIT:0:7}"
  log "Target $VERSION ($COMMIT), darwin/arm64 and windows/amd64"
  (( APPLY )) || return 0

  # An isolated snapshot also excludes local edits and untracked Go files.
  git -C "$REPO" archive "$COMMIT" | tar -x -C "$STAGE/src"
  (
    cd "$STAGE/src"
    export GOWORK=off CGO_ENABLED=0
    GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags "-X main.buildVersion=$VERSION" -o "$STAGE/mesh-bridge-darwin" .
    GOOS=windows GOARCH=amd64 go build -trimpath -ldflags "-X main.buildVersion=$VERSION" -o "$STAGE/mesh-bridge.exe" .
  )
  [[ "$("$STAGE/mesh-bridge-darwin" --version)" == "$VERSION" ]]
}

probe() {
  local code
  code=$(curl --noproxy '*' -s --max-time 3 -o /dev/null -w '%{http_code}' "http://$PROBE_ADDR/") || return 1
  [[ "$code" == [23][0-9][0-9] ]]
}

gate() {
  local label="$1" need="$2" ok=0 deadline=$((SECONDS + 60))
  log "Checking $label via $PROBE_ADDR"
  while (( SECONDS < deadline )); do
    if probe; then
      (( ++ok >= need )) && return 0
    else
      ok=0
    fi
    sleep 2
  done
  log "$label failed"
  return 1
}

install_mac() {
  # Replace the executable atomically, keeping launchd's working directory.
  cp "$1" "$MAC_BIN.next" && mv -f "$MAC_BIN.next" "$MAC_BIN" &&
    launchctl kickstart -k "gui/$(id -u)/$MAC_LABEL"
}

rps() { REMOTE_TIMEOUT="${REMOTE_TIMEOUT:-10}" python3 -I "$REMOTE_PS" 2>&1 | redact; }

deploy_win() {
  local rel="${WIN_DIR##*\\}"
  local host="${WIN_HOST:-}"
  if [[ -z "$host" ]]; then
    host="admin@$(sed -n 's/^TAILCAT_GATEWAY_PEERS=//p' "$LARK/.env" | tr ',' '\n' | sed -n 's/^win=//p' | head -1)"
  fi
  local addr="${host##*@}"
  [[ "$addr" == tc?* && -f "$REMOTE_PS" ]] || { log "Missing Windows address or remote helper"; return 1; }
  cat > "$STAGE/batch" <<SFTP
put "$STAGE/mesh-bridge.exe" "$rel/$RUN_ID.exe"
put "$SCRIPT_DIR/online_upgrade.ps1" "$rel/$RUN_ID.ps1"
SFTP
  sftp -i "$SSH_KEY" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=/dev/null \
    -o "ProxyCommand='$MAC_BIN' --client-key '$CLIENT_KEY' connect '$addr' 22" \
    -b "$STAGE/batch" "$host" 2>&1 | redact

  # The task continues even if restarting SSH interrupts this invocation.
  rps <<PS || log "Trigger response lost, checking task status"
\$ErrorActionPreference = 'Stop'
if ((Get-ScheduledTask -TaskName '$WIN_UPGRADE_TASK' -ErrorAction SilentlyContinue).State -eq 'Running') { throw 'Upgrade already running' }
\$argsLine = '-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File "$WIN_DIR\\$RUN_ID.ps1" -Root "$WIN_ROOT" -Bin "$WIN_BIN" -Task "$WIN_TASK" -Tag "$VER" -Commit "$COMMIT"'
\$a = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument \$argsLine -WorkingDirectory '$WIN_ROOT'
\$p = New-ScheduledTaskPrincipal -UserId \$env:USERNAME -LogonType Interactive -RunLevel Limited
Register-ScheduledTask -TaskName '$WIN_UPGRADE_TASK' -Action \$a -Principal \$p -Force | Out-Null
Start-ScheduledTask -TaskName '$WIN_UPGRADE_TASK'
PS
}

# Status files are scoped to this run, including when reinstalling the same version.
wait_win() {
  local expected="$1" deadline=$((SECONDS + $2)) reply
  while (( SECONDS < deadline )); do
    if reply=$(rps <<<"Get-Content -LiteralPath '$WIN_DIR\\$RUN_ID.state' -ErrorAction Stop"); then
      reply=$(print -r -- "$reply" | tr -d '\r' | sed -n 's/^STDOUT:[[:space:]]*//p')
      [[ "$reply" == "$expected" ]] && return 0
      if [[ "$reply" == FAILED || "$reply" == ROLLED_BACK ]]; then
        log "Windows reported $reply while waiting for $expected"
        return 2
      fi
    fi
    sleep 3
  done
  log "Windows did not confirm $expected. Check upgrade.log"
  return 1
}

decide_win() {
  rps <<<"Set-Content -LiteralPath '$WIN_DIR\\$RUN_ID.decision' -Value '$1' -Encoding ASCII -ErrorAction Stop"
}

main() {
  STAGE=$(mktemp -d)
  trap 'rm -rf -- "$STAGE"' EXIT
  mkdir "$STAGE/src"
  RUN_ID="upgrade-$(date +%s)-$$-$RANDOM"
  build
  if (( ! APPLY )); then
    log "DRY-RUN: verify Windows hello, restart Mac, probe $PROBE_ADDR and confirm Windows"
    return 0
  fi
  cp "$MAC_BIN" "$MAC_BIN.prev"
  deploy_win
  if ! wait_win "READY $VERSION" 180; then
    decide_win rollback || log "Windows will roll back locally on timeout"
    return 1
  fi
  log "Windows ready, restarting Mac"
  if install_mac "$STAGE/mesh-bridge-darwin" && gate post-upgrade 5; then
    decide_win commit || log "Checking whether confirmation arrived"
    if wait_win "COMMITTED $VERSION" 120; then
      log "UPGRADE COMPLETE: both nodes on $VERSION"
      return 0
    elif (( $? == 1 )); then
      log "Windows commit uncertain. Check upgrade.log before retrying"
      return 1
    fi
  fi
  log "Upgrade failed, restoring both nodes"
  install_mac "$MAC_BIN.prev" || log "Mac rollback failed, manual intervention required"
  decide_win rollback || log "Windows will roll back locally on timeout"
  wait_win ROLLED_BACK 390 && gate post-rollback 3 || log "Rollback unverified, check both nodes"
  return 1
}
if [[ "$ZSH_EVAL_CONTEXT" == toplevel ]]; then main; fi
