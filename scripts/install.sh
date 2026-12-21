#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
bin=${1:-target/release/wssmux}
test -f "$bin"
if ! getent group wssmux >/dev/null; then groupadd --system wssmux; fi
if ! id wssmux >/dev/null 2>&1; then
  useradd --system --gid wssmux --home-dir /nonexistent --shell /usr/sbin/nologin wssmux
fi
install -d -o root -g wssmux -m 0750 /etc/wssmux
install -m 0755 "$bin" /usr/local/bin/wssmux
install -m 0644 scripts/wssmux@.service /etc/systemd/system/
install -d -m 0755 /usr/local/lib/wssmux
install -m 0644 scripts/continuity.py /usr/local/lib/wssmux/
install -m 0644 scripts/wssmux-continuity@.service /etc/systemd/system/
for role in server client; do
  if [ ! -e "/etc/wssmux/$role.toml" ]; then
    install -o root -g wssmux -m 0640 "configs/$role.toml" "/etc/wssmux/$role.toml"
  fi
done
systemctl daemon-reload
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
