#!/bin/bash
# Exercise the packaged shell script against disposable paths only.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cd "$(dirname "$0")/.."
mkdir -p "$tmp"/{scripts,configs,tools,bin,system,config}
cp configs/{client,server}.toml "$tmp/configs/"
sed -e "s|/usr/local/bin|$tmp/bin|g" -e "s|/etc/systemd/system|$tmp/system|g" \
    -e "s|/etc/wssmux|$tmp/config|g" scripts/install.sh > "$tmp/scripts/install.sh"
cd "$tmp"
export REAL_INSTALL=$(command -v install) REAL_MV=$(command -v mv)
cat > tools/install <<'SH'
#!/bin/bash
args=()
while (( $# )); do
  case $1 in
    -o|-g) shift 2 ;;
    *) args+=("$1"); shift ;;
  esac
done
exec "$REAL_INSTALL" "${args[@]}"
SH
cat > tools/mv <<'SH'
#!/bin/bash
if [[ ${FAIL_MOVE:-} == yes && ${!#} == "$PWD/system/wssmux@.service" ]]; then exit 19; fi
exec "$REAL_MV" "$@"
SH
cat > tools/systemctl <<'SH'
#!/bin/bash
[[ $* == daemon-reload ]] || exit 42
echo reload >> calls
if [[ ${FAIL_RELOAD:-} == yes && $(wc -l < calls) == 1 ]]; then exit 23; fi
SH
for cmd in getent id; do printf '#!/bin/sh\nexit 0\n' > "tools/$cmd"; done
chmod +x tools/*
export PATH="$tmp/tools:$PATH"
echo new-binary > candidate
echo new-unit > scripts/wssmux@.service
bin=bin/wssmux
unit=system/wssmux@.service
echo old-binary > "$bin"
echo old-unit > "$unit"
echo custom > config/client.toml
run_install() { sh scripts/install.sh ./candidate; }
old_pair() {
  grep -qx old-binary "$bin"
  grep -qx old-unit "$unit"
  grep -qx custom config/client.toml
}
if FAIL_RELOAD=yes run_install; then exit 1; fi
old_pair
test "$(wc -l < calls)" -eq 2
if FAIL_MOVE=yes run_install; then exit 1; fi
old_pair
if command -v flock >/dev/null; then
  ( flock -n 8; if run_install; then exit 1; fi ) 8<config
  old_pair
fi
rm "$bin" "$unit" calls
if FAIL_RELOAD=yes run_install; then exit 1; fi
test ! -e "$bin"
test ! -e "$unit"
run_install
cmp candidate "$bin"
cmp scripts/wssmux@.service "$unit"
grep -qx custom config/client.toml
cmp configs/server.toml config/server.toml
test -z "$(find bin system config -name '.wssmux*' -print)"
echo INSTALLER_PASS
