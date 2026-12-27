#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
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
echo 'wssmux 9.8.7'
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
printf '#!/bin/sh\ntouch reloaded\n' > "$setup/mocks/systemctl"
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
if [ "$2" = "${FAIL_COPY:-never}" ]; then
  for dest do :; done
  printf 'partial file\n' > "$dest"
  exit 1
fi
if [ "$2" = 0640 ] && [ "${CREATE_CONFIG_DURING_COPY:-0}" = 1 ]; then
  printf 'custom client config\n' > config/client.toml
fi
exec "$REAL_INSTALL" "$@"
EOF
chmod +x "$setup/mocks/"*
REAL_INSTALL=$(command -v install)
export REAL_INSTALL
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
cmp "$setup/payload" "$setup/bin/wssmux"
grep -qx 'old unit' "$setup/systemd/wssmux@.service"
test ! -e "$setup/reloaded"
test "$(find "$setup/systemd" -type f | wc -l)" -eq 1
if PATH="$setup/mocks:$PATH" FAIL_COPY=0640 sh "$setup/scripts/install.sh" payload; then
  echo 'The package installer ignored an interrupted config copy' >&2
  exit 1
fi
test ! -e "$setup/config/client.toml"
grep -qx 'custom server config' "$setup/config/server.toml"
test ! -e "$setup/reloaded"
test "$(find "$setup/config" -type f | wc -l)" -eq 1
PATH="$setup/mocks:$PATH" sh "$setup/scripts/install.sh" payload
cmp "$setup/payload" "$setup/bin/wssmux"
cmp "$setup/scripts/wssmux@.service" "$setup/systemd/wssmux@.service"
cmp "$setup/configs/client.toml" "$setup/config/client.toml"
grep -qx 'custom server config' "$setup/config/server.toml"
test -f "$setup/reloaded"
rm "$setup/config/client.toml"
PATH="$setup/mocks:$PATH" CREATE_CONFIG_DURING_COPY=1 sh "$setup/scripts/install.sh" payload
grep -qx 'custom client config' "$setup/config/client.toml"
test "$(find "$setup/config" -type f | wc -l)" -eq 2
printf 'Interrupted copies preserve installed files and leave missing defaults retryable.\n'
