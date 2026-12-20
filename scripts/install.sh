#!/bin/sh
set -eu

# A supplied relative path belongs to the caller, even outside the package.
case ${1-} in
  "") bin=target/release/wssmux ;;
  /*) bin=$1 ;;
  *) bin=$PWD/$1 ;;
esac
cd "$(dirname "$0")/.."
for file in "$bin" scripts/wssmux@.service configs/server.toml configs/client.toml; do
  if [ ! -f "$file" ] || [ ! -s "$file" ]; then
    printf 'Missing or empty installation file: %s\n' "$file" >&2
    exit 1
  fi
done

if ! getent group wssmux >/dev/null; then groupadd --system wssmux; fi
if ! id wssmux >/dev/null 2>&1; then
  useradd --system --gid wssmux --home-dir /nonexistent --shell /usr/sbin/nologin wssmux
fi
install -d -o root -g wssmux -m 0750 /etc/wssmux

# Stage on the destination filesystems. A failed copy must leave the
# installed executable and unit intact, including during a live upgrade.
binary=
unit=
example=
cleanup() {
  if [ -n "$binary" ]; then rm -f "$binary"; fi
  if [ -n "$unit" ]; then rm -f "$unit"; fi
  if [ -n "$example" ]; then rm -f "$example"; fi
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
binary=$(mktemp /usr/local/bin/.wssmux.XXXXXXXX)
unit=$(mktemp /etc/systemd/system/.wssmux.XXXXXXXX)
install -m 0755 "$bin" "$binary"
install -m 0644 scripts/wssmux@.service "$unit"
for role in server client; do
  config="/etc/wssmux/$role.toml"
  if [ ! -e "$config" ] && [ ! -L "$config" ]; then
    example=$(mktemp /etc/wssmux/.example.XXXXXXXX)
    install -o root -g wssmux -m 0640 "configs/$role.toml" "$example"
    ln -T "$example" "$config"
    rm -f "$example"
    example=
  fi
done
mv -fT "$binary" /usr/local/bin/wssmux
binary=
mv -fT "$unit" /etc/systemd/system/wssmux@.service
unit=
systemctl daemon-reload
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
