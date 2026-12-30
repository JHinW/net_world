#!/bin/zsh
set -euo pipefail
cd "${0:A:h}/.."
source scripts/online_upgrade.sh
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT

# Use two real Git revisions and a dirty checkout. Only the compiler is mocked.
REPO=$tmp/repo
git init -q "$REPO"
for revision in requested current; do
  print "$revision" > "$REPO/source"
  git -C "$REPO" add source
  git -C "$REPO" -c user.name=test -c user.email=test@example.com commit -qm "$revision"
done
print dirty > "$REPO/source"
REF=HEAD~1
APPLY=1
STAGE=$tmp/build
mkdir -p "$STAGE/src"
go() {
  [[ "$(<source)" == requested && "$*" == *"main.buildVersion=$VERSION"* ]] || exit 1
  print "$GOOS/$GOARCH" >> "$tmp/builds"
  print -r -- "#!/bin/sh
echo $VERSION" > "$STAGE/mesh-bridge-darwin"
  chmod +x "$STAGE/mesh-bridge-darwin"
}
build
[[ "$(<$tmp/builds)" == $'darwin/arm64\nwindows/amd64' ]]
[[ "$(<$REPO/source)" == dirty ]]

curl() { print 204; }
probe
curl() { print 200; return 28; }
if probe; then exit 1; fi
curl() { print 503; }
if probe; then exit 1; fi

WIN_HOST=admin@tcExample
REMOTE_PS=$tmp/helper
touch "$REMOTE_PS"
RUN_ID=test
sftp() { cat "$STAGE/batch" > "$tmp/sftp"; }
rps() { cat > "$tmp/trigger"; }
deploy_win
grep -Fq 'relay-migration-20261223/test.ps1' "$tmp/sftp"
grep -Fq 'relay-migration-20261223\test.ps1' "$tmp/trigger"
rps() { print "STDOUT: READY $VERSION"; }
wait_win "READY $VERSION" 5
rps() { print 'STDOUT:ROLLED_BACK'; }
if wait_win "READY $VERSION" 5; then exit 1; fi

MAC_BIN=$tmp/mac
touch "$MAC_BIN"
build() { VERSION=test; }
deploy_win() { print trigger; }
wait_win() {
  print "$1"
  if [[ "$1" == COMMITTED* && "$scenario" == commit-failure ]]; then return 2; fi
  [[ "$scenario" != windows-failure ]]
}
install_mac() { print "install ${1:t}"; }
gate() { print "$1"; [[ "$scenario" != mac-failure || "$1" == post-rollback ]]; }
decide_win() { print "$1"; }
log() { :; }
for scenario in success windows-failure mac-failure commit-failure; do
  result=0
  ( main ) > "$tmp/events" || result=$?
  case "$scenario" in
    success) [[ $result == 0 && "$(<$tmp/events)" == $'trigger\nREADY test\ninstall mesh-bridge-darwin\npost-upgrade\ncommit\nCOMMITTED test' ]] ;;
    windows-failure) [[ $result != 0 && "$(<$tmp/events)" == $'trigger\nREADY test\nrollback' ]] ;;
    commit-failure) [[ $result != 0 && "$(<$tmp/events)" == $'trigger\nREADY test\ninstall mesh-bridge-darwin\npost-upgrade\ncommit\nCOMMITTED test\ninstall mac.prev\nrollback\nROLLED_BACK\npost-rollback' ]] ;;
    mac-failure) [[ $result != 0 && "$(<$tmp/events)" == $'trigger\nREADY test\ninstall mesh-bridge-darwin\npost-upgrade\ninstall mac.prev\nrollback\nROLLED_BACK\npost-rollback' ]] ;;
  esac
done
print 'Online upgrade coordinator tests passed'
