#!/bin/sh
set -eu
repo=$(CDPATH='' cd -- "$(dirname "$0")/.." && pwd)
host_os=$(uname -s)
stage=$(mktemp -d)
trap 'rm -rf "$stage"' 0
mkdir -p "$stage/bin" "$stage/package/scripts"

cat > "$stage/bin/uname" <<'EOF'
#!/bin/sh
case "$1" in
  -s) echo Linux ;;
  -m) echo "$ARCH" ;;
  *) exit 99 ;;
esac
EOF
cat > "$stage/bin/curl" <<'EOF'
#!/bin/sh
set -eu
for arg do
  last=$arg
done
case "$last" in
  https://github.com/dr-hoseyn/WSSMux/releases/latest)
    printf 'https://github.com/dr-hoseyn/WSSMux/releases/tag/%s' "$LATEST" ;;
  https://github.com/dr-hoseyn/WSSMux/releases/download/*/wssmux-linux-*.tar.gz)
    printf '%s\n' "$last" >> "$DOWNLOADS"
    while [ "$1" != -o ]; do shift; done
    if [ "${FAIL_DOWNLOAD:-0}" = 1 ]; then
      printf 'partial archive\n' > "$2"
      exit 18
    fi
    cp "$ASSET" "$2" ;;
  *) exit 99 ;;
esac
EOF
cat > "$stage/bin/gh" <<'EOF'
#!/bin/sh
touch "$GH_USED"
exit 99
EOF
cat > "$stage/bin/sudo" <<'EOF'
#!/bin/sh
set -eu
test "$1" = sh
test "$2" = scripts/install.sh
test "$3" = "$PWD/wssmux"
test -f "$2"
touch "$INSTALLED"
EOF
cat > "$stage/package/wssmux" <<'EOF'
#!/bin/sh
set -eu
test "$1" = version
touch "$EXECUTED"
printf 'wssmux %s\n' "${PACKAGE_VERSION:-9.8.7}"
EOF
chmod +x "$stage"/bin/* "$stage/package/wssmux"
printf '#!/bin/sh\nexit 0\n' > "$stage/package/scripts/install.sh"
export PATH="$stage/bin:$PATH"
export ARCH=x86_64 LATEST=v9.8.7 ASSET="$stage/package.tar.gz"
export DOWNLOADS="$stage/downloads" GH_USED="$stage/gh-used"
export INSTALLED="$stage/installed" EXECUTED="$stage/executed"
tar -czf "$ASSET" -C "$stage/package" wssmux scripts
cp "$repo/install.sh" "$stage/install.sh"
(
  cd "$stage"
  for arch in aarch64 x86_64; do
    archive="wssmux-linux-$arch.tar.gz"
    cp "$ASSET" "$archive"
    sha256sum "$archive" > "$archive.sha256"
  done
  # Abort the last copy after a partial write and retry from the original installer.
  mkdir interrupted
  cat > interrupted/cat <<'EOF'
#!/bin/sh
printf 'partial installer\n'
exit 1
EOF
  chmod +x interrupted/cat
  if PATH="$stage/interrupted:$PATH" sh "$repo/scripts/pin-release.sh" "$LATEST" .; then
    echo "An interrupted installer update reported success" >&2
    exit 1
  fi
  cmp "$repo/install.sh" install.sh
  test -z "$(find . -maxdepth 1 -name '.install.sh.*' -print)"
  sh "$repo/scripts/pin-release.sh" "$LATEST" .
  if sh "$repo/scripts/pin-release.sh" "$LATEST" . 2>/dev/null; then
    echo "Existing pins were overwritten" >&2
    exit 1
  fi
  cp install.sh before
  printf 'tampered\n' >> "$archive"
  if sh "$repo/scripts/pin-release.sh" v9.8.8 . > log 2>&1; then
    echo "A mismatched package was pinned" >&2
    exit 1
  fi
  cmp before install.sh
)

cp "$stage/install.sh" "$stage/wssmux"
printf '1\n0\n' | sh "$stage/wssmux"
test -f "$INSTALLED"
rm "$INSTALLED" "$EXECUTED"

sh "$stage/install.sh"
test -f "$INSTALLED"
test -f "$EXECUTED"
grep -q '/v9.8.7/wssmux-linux-x86_64.tar.gz$' "$DOWNLOADS"
rm "$INSTALLED" "$EXECUTED"

ARCH=aarch64 sh "$stage/install.sh" v9.8.7
test -f "$INSTALLED"
test -f "$EXECUTED"
grep -q '/v9.8.7/wssmux-linux-aarch64.tar.gz$' "$DOWNLOADS"
rm "$INSTALLED" "$EXECUTED"

# A relative temporary directory must still name the same package after cd.
(
  cd "$stage"
  mkdir 'relative tmp'
  if FAIL_DOWNLOAD=1 TMPDIR='relative tmp' sh ./install.sh v9.8.7; then
    echo "An interrupted download was accepted" >&2
    exit 1
  else
    test "$?" -eq 18
  fi
  test ! -e "$INSTALLED"
  test ! -e "$EXECUTED"
  test -z "$(find 'relative tmp' -mindepth 1 -print)"
  if PACKAGE_VERSION=9.8.6 TMPDIR='relative tmp' sh ./install.sh v9.8.7 > log 2>&1; then
    echo "A binary with the wrong release version was installed" >&2
    exit 1
  fi
  grep -q 'expected wssmux 9.8.7' log
  test ! -e "$INSTALLED"
  test -f "$EXECUTED"
  test -z "$(find 'relative tmp' -mindepth 1 -print)"
  rm "$EXECUTED"
  TMPDIR='relative tmp' sh ./install.sh v9.8.7
  test -f "$INSTALLED"
  test -f "$EXECUTED"
  test -z "$(find 'relative tmp' -mindepth 1 -print)"
  rm "$INSTALLED" "$EXECUTED"
)

if sh "$stage/install.sh" v9.8.8 > "$stage/log" 2>&1; then
  echo "An unpinned tag was accepted" >&2
  exit 1
fi
grep -q 'No trusted checksum' "$stage/log"
if grep -q '/v9.8.8/' "$DOWNLOADS"; then
  echo "An unpinned package was downloaded" >&2
  exit 1
fi
test ! -e "$INSTALLED"
test ! -e "$EXECUTED"

printf 'tampered\n' >> "$ASSET"
if sh "$stage/install.sh" v9.8.7 > "$stage/log" 2>&1; then
  echo "A modified archive was accepted" >&2
  exit 1
fi
grep -q 'FAILED' "$stage/log"
test ! -e "$INSTALLED"
test ! -e "$EXECUTED"
test ! -e "$GH_USED"
printf 'Pinned releases install without gh; unpinned and modified packages are rejected.\n'

# Exercise the package's root installer with its destinations redirected into a fixture.
setup="$stage/setup"
mkdir -p "$setup/scripts" "$setup/bin" "$setup/systemd" "$setup/config" "$setup/configs" "$setup/mocks"
sed -e 's|/usr/local/bin/wssmux|bin/wssmux|g' \
    -e 's|/etc/systemd/system|systemd|g' \
    -e 's|/etc/wssmux|config|g' "$repo/scripts/install.sh" > "$setup/scripts/install.sh"
printf 'old binary\n' > "$setup/bin/wssmux"
printf 'new binary\n' > "$setup/payload"
printf 'old unit\n' > "$setup/systemd/wssmux@.service"
printf 'new unit\n' > "$setup/scripts/wssmux@.service"
printf 'default client config\n' > "$setup/configs/client.toml"
printf 'default server config\n' > "$setup/configs/server.toml"
printf 'custom server config\n' > "$setup/config/server.toml"
for mock in getent id; do printf '#!/bin/sh\nexit 0\n' > "$setup/mocks/$mock"; done
cat > "$setup/mocks/systemctl" <<'EOF'
#!/bin/sh
set -eu
test "$1" = daemon-reload
printf 'reload\n' >> reloaded
if [ "${KILL_RELOAD:-0}" = 1 ]; then kill -KILL "$PPID"; exit 1; fi
if [ "${FAIL_RELOAD:-0}" = 1 ] && [ "$(wc -l < reloaded)" -eq 1 ]; then
  if [ "${REPLACE_UNIT:-0}" = 1 ]; then
    printf 'external unit\n' > external
    mv external systemd/wssmux@.service
  fi
  exit 1
fi
EOF
cat > "$setup/mocks/mv" <<'EOF'
#!/bin/sh
set -eu
for dest do :; done
if [ "$1" = --help ] && [ "${NO_EXCHANGE:-0}" = 1 ]; then exit 0; fi
case "$dest" in
  */slot) target=$3 ;;
  *) target=$dest ;;
esac
if [ "$target" = "${FAIL_RENAME:-never}" ]; then exit 1; fi
case "$dest" in
  bin/wssmux.*/retired)
    if [ "${FAIL_RESTORE:-0}" = 1 ]; then exit 1; fi
    if [ "${RACE_RESTORE:-0}" = 1 ]; then
      printf 'other writer\n' > external
      "$REAL_MV" external bin/wssmux
    fi ;;
  systemd/wssmux@.service.*/slot|systemd/wssmux@.service)
    if [ "${KILL_BETWEEN:-0}" = 1 ]; then kill -KILL "$PPID"; exit 1; fi ;;
esac
exec "$REAL_MV" "$@"
EOF
cat > "$setup/mocks/install" <<'EOF'
#!/bin/sh
set -eu
if [ "$1" = -d ]; then
  test -d config
  exit
fi
# The fixture runs without the system service account.
if [ "$1" = -o ]; then
  test "$2" = root && test "$3" = -g && test "$4" = wssmux
  shift 4
fi
if [ "$2" = "${FAIL_COPY:-never}" ] || [ "$4" = "${FAIL_SOURCE:-never}" ]; then
  for dest do :; done
  printf 'partial file\n' > "$dest"
  exit 1
fi
if [ "$2" = 0640 ] && [ "${CREATE_CONFIG_DURING_COPY:-0}" = 1 ]; then
  printf 'custom client config\n' > config/client.toml
fi
if [ "$2" = 0640 ] && [ "${CREATE_CONFIG_DIR:-0}" = 1 ]; then
  mkdir config/client.toml
fi
exec "$REAL_INSTALL" "$@"
EOF
chmod +x "$setup/mocks/"*
REAL_INSTALL=$(command -v install)
REAL_MV=$(command -v mv)
export REAL_INSTALL REAL_MV
for when in before during; do
  during=0
  if [ "$when" = before ]; then
    mkdir "$setup/config/client.toml"
  else
    during=1
  fi
  if PATH="$setup/mocks:$PATH" CREATE_CONFIG_DIR="$during" sh "$setup/scripts/install.sh" payload; then
    echo "The installer accepted a config directory created $when staging" >&2
    exit 1
  fi
  rmdir "$setup/config/client.toml"
  grep -qx 'custom server config' "$setup/config/server.toml"
  grep -qx 'old binary' "$setup/bin/wssmux"
  grep -qx 'old unit' "$setup/systemd/wssmux@.service"
  test ! -e "$setup/reloaded"
  test "$(find "$setup/config" -type f | wc -l)" -eq 1
done
if PATH="$setup/mocks:$PATH" FAIL_COPY=0755 sh "$setup/scripts/install.sh" payload; then
  echo 'The package installer ignored an interrupted binary copy' >&2
  exit 1
fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
test ! -e "$setup/reloaded"
test "$(find "$setup/bin" -type f | wc -l)" -eq 1
if PATH="$setup/mocks:$PATH" FAIL_COPY=0644 sh "$setup/scripts/install.sh" payload; then
  echo 'The package installer ignored an interrupted unit copy' >&2
  exit 1
fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
test ! -e "$setup/reloaded"
test "$(find "$setup/bin" -type f | wc -l)" -eq 1
test "$(find "$setup/systemd" -type f | wc -l)" -eq 1
if PATH="$setup/mocks:$PATH" FAIL_COPY=0640 sh "$setup/scripts/install.sh" payload; then
  echo 'The package installer ignored an interrupted config copy' >&2
  exit 1
fi
test ! -e "$setup/config/client.toml"
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
test "$(find "$setup/bin" -type f | wc -l)" -eq 1
test "$(find "$setup/systemd" -type f | wc -l)" -eq 1
grep -qx 'custom server config' "$setup/config/server.toml"
test ! -e "$setup/reloaded"
test "$(find "$setup/config" -type f | wc -l)" -eq 1
mv "$setup/config/server.toml" "$setup/saved-server"
if PATH="$setup/mocks:$PATH" FAIL_SOURCE=configs/client.toml sh "$setup/scripts/install.sh" payload; then
  echo 'The installer ignored a failed second config copy' >&2
  exit 1
fi
test "$(find "$setup/config" -type f | wc -l)" -eq 0
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
test ! -e "$setup/reloaded"
mv "$setup/saved-server" "$setup/config/server.toml"
mv "$setup/systemd/wssmux@.service" "$setup/saved-unit"
mkdir "$setup/systemd/wssmux@.service"
if PATH="$setup/mocks:$PATH" sh "$setup/scripts/install.sh" payload; then
  echo 'The installer accepted a directory as the service unit' >&2
  exit 1
fi
grep -qx 'old binary' "$setup/bin/wssmux"
test ! -e "$setup/config/client.toml"
test ! -e "$setup/reloaded"
rmdir "$setup/systemd/wssmux@.service"
mv "$setup/saved-unit" "$setup/systemd/wssmux@.service"
for dest in bin/wssmux systemd/wssmux@.service; do
  if PATH="$setup/mocks:$PATH" FAIL_RENAME="$dest" sh "$setup/scripts/install.sh" payload; then
    echo "The installer ignored a failed rename to $dest" >&2
    exit 1
  fi
  grep -qx 'old binary' "$setup/bin/wssmux"
  grep -qx 'old unit' "$setup/systemd/wssmux@.service"
  test ! -e "$setup/reloaded"
done
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 sh "$setup/scripts/install.sh" payload; then
  echo 'The installer ignored a failed daemon-reload' >&2
  exit 1
fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
grep -qx 'custom server config' "$setup/config/server.toml"
test "$(wc -l < "$setup/reloaded")" -eq 2
rm "$setup/reloaded"
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 REPLACE_UNIT=1 sh "$setup/scripts/install.sh" payload; then
  echo 'Reload with concurrent unit replacement reported success' >&2
  exit 1
fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'external unit' "$setup/systemd/wssmux@.service"
rm "$setup/reloaded"
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 FAIL_RESTORE=1 sh "$setup/scripts/install.sh" payload 2>"$setup/error"; then
  echo 'Failed rollback reported success' >&2
  exit 1
fi
grep -qx 'external unit' "$setup/systemd/wssmux@.service"
test "$(wc -l < "$setup/reloaded")" -eq 1
backup=$(find "$setup/bin" -name old -type f)
grep -qx 'old binary' "$backup"
grep -Fq "Recovery directories" "$setup/error"
# Recovery must finish even when staging the retry fails.
if PATH="$setup/mocks:$PATH" FAIL_COPY=0755 sh "$setup/scripts/install.sh" payload; then exit 1; fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'external unit' "$setup/systemd/wssmux@.service"
test ! -e "$setup/bin/wssmux.install-pending"
rm "$setup/reloaded"
(
  exec 8< "$setup/config"
  flock -n 8
  if PATH="$setup/mocks:$PATH" sh "$setup/scripts/install.sh" payload; then exit 1; fi
  test ! -e "$setup/reloaded"
)
for legacy in 0 1; do
  if PATH="$setup/mocks:$PATH" NO_EXCHANGE=$legacy KILL_BETWEEN=1 sh "$setup/scripts/install.sh" payload; then exit 1; fi
  grep -qx 'new binary' "$setup/bin/wssmux"
  grep -qx 'external unit' "$setup/systemd/wssmux@.service"
  test -f "$setup/bin/wssmux.install-pending"
  if PATH="$setup/mocks:$PATH" FAIL_COPY=0755 sh "$setup/scripts/install.sh" payload; then exit 1; fi
  grep -qx 'old binary' "$setup/bin/wssmux"
  grep -qx 'external unit' "$setup/systemd/wssmux@.service"
  test ! -e "$setup/bin/wssmux.install-pending"
  test "$(wc -l < "$setup/reloaded")" -eq 1
  rm "$setup/reloaded"
done
if PATH="$setup/mocks:$PATH" KILL_RELOAD=1 sh "$setup/scripts/install.sh" payload; then exit 1; fi
grep -qx 'new binary' "$setup/bin/wssmux"
grep -qx 'new unit' "$setup/systemd/wssmux@.service"
if PATH="$setup/mocks:$PATH" FAIL_COPY=0755 sh "$setup/scripts/install.sh" payload; then exit 1; fi
grep -qx 'old binary' "$setup/bin/wssmux"
grep -qx 'external unit' "$setup/systemd/wssmux@.service"
test "$(wc -l < "$setup/reloaded")" -eq 2
rm "$setup/reloaded"
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 RACE_RESTORE=1 sh "$setup/scripts/install.sh" payload; then exit 1; fi
grep -qx 'other writer' "$setup/bin/wssmux"
grep -qx 'external unit' "$setup/systemd/wssmux@.service"
rm "$setup/reloaded" "$setup/bin/wssmux" "$setup/systemd/wssmux@.service"
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 sh "$setup/scripts/install.sh" payload; then
  echo 'A failed first install reported success' >&2
  exit 1
fi
test -z "$(find "$setup/bin" "$setup/systemd" -mindepth 1 -print)"
test "$(wc -l < "$setup/reloaded")" -eq 2
rm "$setup/reloaded"
if PATH="$setup/mocks:$PATH" FAIL_RELOAD=1 RACE_RESTORE=1 sh "$setup/scripts/install.sh" payload; then exit 1; fi
grep -qx 'other writer' "$setup/bin/wssmux"
test ! -e "$setup/systemd/wssmux@.service"
rm "$setup/reloaded" "$setup/bin/wssmux"
rmdir "$setup/bin" "$setup/systemd"
printf 'existing file\n' > "$setup/systemd"
if PATH="$setup/mocks:$PATH" sh "$setup/scripts/install.sh" payload; then
  echo 'The installer accepted a file as the unit parent' >&2
  exit 1
fi
grep -qx 'existing file' "$setup/systemd"
test ! -e "$setup/bin/wssmux"
test ! -e "$setup/reloaded"
rm "$setup/systemd"
if [ -d "$setup/bin" ]; then rmdir "$setup/bin"; fi
(
  cd "$setup"
  umask 077
  # A matching scripts/ directory in CDPATH must not redirect the installation.
  CDPATH="$stage/package" PATH="$setup/mocks:$PATH" sh scripts/install.sh payload
)
cmp "$setup/payload" "$setup/bin/wssmux"
cmp "$setup/scripts/wssmux@.service" "$setup/systemd/wssmux@.service"
cmp "$setup/configs/client.toml" "$setup/config/client.toml"
grep -qx 'custom server config' "$setup/config/server.toml"
test -f "$setup/reloaded"
if [ "$host_os" = Linux ]; then
  for parent in "$setup/bin" "$setup/systemd"; do
    test "$(stat -c %a "$parent")" = 755
    chmod 751 "$parent"
  done
fi
rm "$setup/config/client.toml"
PATH="$setup/mocks:$PATH" CREATE_CONFIG_DURING_COPY=1 sh "$setup/scripts/install.sh" payload
if [ "$host_os" = Linux ]; then
  for parent in "$setup/bin" "$setup/systemd"; do
    test "$(stat -c %a "$parent")" = 751
  done
fi
grep -qx 'custom client config' "$setup/config/client.toml"
test "$(find "$setup/config" -type f | wc -l)" -eq 2
printf 'Install, interrupted staging, rename failures, reload recovery and manual restore checks passed.\n'
