#!/bin/bash
set -euo pipefail
sh -n scripts/install.sh
sh -n install.sh
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
sed "s|/usr/local/bin/wssmux|$PWD/target/debug/wssmux|g" scripts/wssmux@.service > "$tmp/wssmux@.service"
grep -qx 'LimitNOFILE=262144' "$tmp/wssmux@.service"
systemd-analyze verify "$tmp/wssmux@.service"
umask 077
openssl rand -hex 32 > "$tmp/token"
cp fixtures/pki/valid-key.der "$tmp/private.key"
cp fixtures/pki/valid.der "$tmp/fullchain.pem"
cp fixtures/pki/root.der "$tmp/ca.pem"
for role in client server; do
  sed "s|/etc/wssmux|$tmp|g" "configs/$role.toml" > "$tmp/$role.toml"
  target/debug/wssmux check --config "$tmp/$role.toml"
  if [ "$role" = server ]; then base=4; else base=6; fi
  grep -qx "workers = $base" "$tmp/$role.toml"
  grep -qx "max_workers = $((base + 2))" "$tmp/$role.toml"
  for invalid in "$((base - 1))" 129; do
    sed "s/^max_workers = .*/max_workers = $invalid/" "$tmp/$role.toml" > "$tmp/bad.toml"
    if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  done
  echo 'lossy_wan = true' >> "$tmp/$role.toml"
  echo 'drain_seconds = 180' >> "$tmp/$role.toml"
  target/debug/wssmux check --config "$tmp/$role.toml"
  sed "s/drain_seconds = 180/drain_seconds = 0/" "$tmp/$role.toml" > "$tmp/open.toml"
  target/debug/wssmux check --config "$tmp/open.toml"
  for invalid in -1 86401; do
    sed "s/drain_seconds = 180/drain_seconds = $invalid/" "$tmp/$role.toml" > "$tmp/bad.toml"
    if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  done
done
chmod 0644 "$tmp/token"
if target/debug/wssmux check --config "$tmp/client.toml"; then exit 1; fi
