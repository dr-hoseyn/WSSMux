#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
bin=${1:-target/release/wssmux}
test -f "$bin"

install_atomic() (
  src=$1 dest=$2 publish=$3
  shift 3
  tmp=$(mktemp "$dest.XXXXXX")
  trap 'rm -f -- "$tmp"' 0
  install "$@" -- "$src" "$tmp"
  if [ "$publish" = replace ]; then
    mv -fT -- "$tmp" "$dest"
  elif ! link_error=$(ln -T -- "$tmp" "$dest" 2>&1); then
    # A config created during staging takes precedence over the default.
    if [ ! -e "$dest" ] && [ ! -L "$dest" ]; then
      printf '%s\n' "$link_error" >&2
      exit 1
    fi
  fi
)

if ! getent group wssmux >/dev/null; then groupadd --system wssmux; fi
if ! id wssmux >/dev/null 2>&1; then
  useradd --system --gid wssmux --home-dir /nonexistent --shell /usr/sbin/nologin wssmux
fi
install -d -o root -g wssmux -m 0750 /etc/wssmux
install_atomic "$bin" /usr/local/bin/wssmux replace -m 0755
install_atomic scripts/wssmux@.service /etc/systemd/system/wssmux@.service replace -m 0644
for role in server client; do
  dest="/etc/wssmux/$role.toml"
  if [ ! -e "$dest" ] && [ ! -L "$dest" ]; then
    install_atomic "configs/$role.toml" "$dest" create -o root -g wssmux -m 0640
  fi
done
systemctl daemon-reload
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
