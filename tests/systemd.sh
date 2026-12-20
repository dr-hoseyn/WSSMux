#!/bin/bash
# Isolated Linux release runner only, after scripts/install.sh.
# Use unique units, paths and loopback ports. Leave installed configs untouched.
set -euo pipefail
umask 077
test "$(id -u)" -eq 0
test -d /run/systemd/system
bin=/usr/local/bin/wssmux
template=/etc/systemd/system/wssmux@.service
test -x "$bin"
test -f "$template"
base=$(mktemp -d /run/wssmux-ci-XXXXXXXX)
name=${base##*/}
unit=/run/systemd/system/$name@.service
client=$name@client
server=$name@server
backend=
registered=false
cleanup() {
  result=$?
  set +e
  if $registered; then
    if (( result )); then journalctl --no-pager -u "$client" -u "$server" -n 40; fi
    systemctl stop "$client" "$server"
    rm -f "$unit"
    systemctl daemon-reload
  fi
  if [[ -n $backend ]]; then kill "$backend" 2>/dev/null; wait "$backend" 2>/dev/null; fi
  rm -rf -- "$base"
  exit "$result"
}
trap cleanup EXIT
chown root:wssmux "$base"
chmod 0750 "$base"
install -g wssmux -m 0640 fixtures/pki/{root,valid}.der "$base/"
install -o wssmux -g wssmux -m 0400 fixtures/pki/valid-key.der "$base/"
openssl rand -hex 32 > "$base/token"
chown wssmux:wssmux "$base/token"
chmod 0400 "$base/token"

python3 - "$base" <<'PY' &
import os
from pathlib import Path
import socket
import sys

root = Path(sys.argv[1])
def listen():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    return sock

with listen() as echo:
    with listen() as hub, listen() as user:
        ports = [s.getsockname()[1] for s in (echo, hub, user)]
    (root / "ports.tmp").write_text(" ".join(map(str, ports)) + "\n")
    os.replace(root / "ports.tmp", root / "ports")
    while True:
        conn, _ = echo.accept()
        with conn:
            conn.settimeout(15)
            try:
                while data := conn.recv(65536):
                    conn.sendall(data)
            except OSError:
                pass
PY
backend=$!
for _ in {1..100}; do [[ -f "$base/ports" ]] && break; sleep .1; done
read -r target hub user < "$base/ports"
for role in server client; do
  cat > "$base/$role.toml" <<EOF
role = "$role"
hub = "127.0.0.1:$hub"
token_file = "$base/token"
status_file = "/run/$name-$role/status.json"
EOF
done
cat >> "$base/server.toml" <<EOF
cert = "$base/valid.der"
key = "$base/valid-key.der"
map = ["127.0.0.1:$user=127.0.0.1:$target"]
EOF
cat >> "$base/client.toml" <<EOF
name = "test.local"
ca = "$base/root.der"
allow = ["127.0.0.1:$target"]
health = true
interval = 5
EOF
chown root:wssmux "$base"/*.toml
chmod 0640 "$base"/*.toml
sed "s|/etc/wssmux/|$base/|g;s|RuntimeDirectory=wssmux-%i|RuntimeDirectory=$name-%i|" "$template" > "$base/unit"
ln -T "$base/unit" "$unit"
registered=true
chmod 0644 "$unit"
systemctl daemon-reload
systemctl start "$server" "$client"

ready() {
  for _ in {1..45}; do
    if runuser -u wssmux -- "$bin" ready --config "$base/client.toml" >/dev/null 2>&1 &&
       runuser -u wssmux -- "$bin" ready --config "$base/server.toml" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}
transfer() {
  python3 - "$user" <<'PY'
import os
import socket
import sys
data = os.urandom(65536)
with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=15) as s:
    s.sendall(data)
    s.shutdown(socket.SHUT_WR)
    if s.makefile("rb").read(len(data)+1) != data:
        raise RuntimeError("systemd tunnel echo mismatch")
PY
}
pid() { systemctl show "$client" -p MainPID --value; }
ready
transfer
for role in client server; do
  test "$(stat -c '%U:%a' "/run/$name-$role")" = wssmux:700
  test "$(stat -c '%U:%a' "/run/$name-$role/status.json")" = wssmux:600
done
before=$(pid)
# Make one publisher temporarily unable to replace its JSON. Traffic
# should still flow, while monitoring must fail closed until recovery.
chmod 0500 "/run/$name-client"
sleep 2
if runuser -u wssmux -- "$bin" ready --config "$base/client.toml" >/dev/null; then
  echo "unexpected readiness during snapshot write failure" >&2
  exit 1
fi
runuser -u wssmux -- "$bin" status --config "$base/client.toml" >/dev/null
transfer
chmod 0700 "/run/$name-client"
ready
test "$before" = "$(pid)"
transfer
sed -i 's/^interval = 5$/interval = 11/' "$base/client.toml"
systemctl reload "$client"
for _ in {1..20}; do
  grep -q '"interval":11' "/run/$name-client/status.json" && break
  sleep 1
done
grep -q '"interval":11' "/run/$name-client/status.json"
test "$before" = "$(pid)"
transfer
# An invalid live edit must fail the systemd preflight without interrupting traffic.
sed -i 's/^interval = 11$/interval = 0/' "$base/client.toml"
if systemctl reload "$client"; then
  echo "unexpected acceptance of invalid interval" >&2
  exit 1
fi
test "$before" = "$(pid)"
grep -q '"interval":11' "/run/$name-client/status.json"
transfer
sed -i 's/^interval = 0$/interval = 11/' "$base/client.toml"
systemctl kill -s SIGKILL --kill-whom=main "$client"
for _ in {1..45}; do
  [[ $(pid) != "$before" && $(pid) != 0 ]] && break
  sleep 1
done
ready
test "$before" != "$(pid)"
test "$(systemctl show "$client" -p NRestarts --value)" -ge 1
transfer
systemctl stop "$client" "$server"
for role in client server; do
  test "$(systemctl show "$name@$role" -p ActiveState --value)" = inactive
  test ! -e "/run/$name-$role"
done
echo "systemd tunnel, reload, automatic recovery and shutdown passed"
