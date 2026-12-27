#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
bin=${1:-target/release/wssmux}
test -f "$bin"

install_atomic() (
  tmp=$(mktemp "$2.XXXXXX")
  trap 'rm -f -- "$tmp"' 0
  install -m "$3" -- "$1" "$tmp"
  mv -fT -- "$tmp" "$2"
)

if ! getent group wssmux >/dev/null; then groupadd --system wssmux; fi
if ! id wssmux >/dev/null 2>&1; then
  useradd --system --gid wssmux --home-dir /nonexistent --shell /usr/sbin/nologin wssmux
fi
install -d -o root -g wssmux -m 0750 /etc/wssmux
install_atomic "$bin" /usr/local/bin/wssmux 0755
install_atomic scripts/wssmux@.service /etc/systemd/system/wssmux@.service 0644
for role in server client; do
  if [ ! -e "/etc/wssmux/$role.toml" ]; then
    install -o root -g wssmux -m 0640 "configs/$role.toml" "/etc/wssmux/$role.toml"
  fi
done
systemctl daemon-reload
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
