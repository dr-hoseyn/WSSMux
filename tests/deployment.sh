#!/bin/bash
set -euo pipefail
sh -n scripts/install.sh
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
sed "s|/usr/local/bin/wssmux|$PWD/target/debug/wssmux|g" scripts/wssmux@.service > "$tmp/wssmux@.service"
systemd-analyze verify "$tmp/wssmux@.service"
umask 077
openssl rand -hex 32 > "$tmp/token"
cp fixtures/pki/valid-key.der "$tmp/private.key"
cp fixtures/pki/valid.der "$tmp/fullchain.pem"
cp fixtures/pki/root.der "$tmp/ca.pem"
for role in client server; do
  sed "s|/etc/wssmux|$tmp|g" "configs/$role.toml" > "$tmp/$role.toml"
  target/debug/wssmux check --config "$tmp/$role.toml"
done
sed "s|/etc/wssmux|$tmp|g" configs/client-loss.toml > "$tmp/client-loss.toml"
target/debug/wssmux check --config "$tmp/client-loss.toml"
chmod 0644 "$tmp/token"
if target/debug/wssmux check --config "$tmp/client.toml"; then exit 1; fi
chmod 0700 "$tmp/token"
if target/debug/wssmux check --config "$tmp/client.toml"; then exit 1; fi
chmod 0400 "$tmp/token"
target/debug/wssmux check --config "$tmp/client.toml"
sed 's/127.0.0.1:8080=/127.0.0.1:8443=/' "$tmp/server.toml" > "$tmp/conflict.toml"
if target/debug/wssmux check --config "$tmp/conflict.toml"; then exit 1; fi
