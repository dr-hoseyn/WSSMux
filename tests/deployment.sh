#!/bin/bash
set -euo pipefail
sh -n scripts/install.sh
sh -n install.sh
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
sed "s|/usr/local/bin/wssmux|$PWD/target/debug/wssmux|g" scripts/wssmux@.service > "$tmp/wssmux@.service"
grep -qx 'StartLimitIntervalSec=0' "$tmp/wssmux@.service"
grep -qx 'LimitNOFILE=262144' "$tmp/wssmux@.service"
grep -qx 'TimeoutStopSec=315' "$tmp/wssmux@.service"
grep -qx 'RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX AF_NETLINK' "$tmp/wssmux@.service"
systemd-analyze verify "$tmp/wssmux@.service"
umask 077
openssl rand -hex 32 > "$tmp/token"
cp fixtures/lab-pki/valid-key.der "$tmp/private.key"
cp fixtures/lab-pki/valid.der "$tmp/chain.der"
cp fixtures/lab-pki/root.der "$tmp/root.der"
ln -s chain.der "$tmp/fullchain.pem"
ln -s root.der "$tmp/ca.pem"
truncate -s 1048577 "$tmp/oversized.pem"
for role in client server; do
  sed "s|/etc/wssmux|$tmp|g" "configs/$role.toml" > "$tmp/$role.toml"
  target/debug/wssmux check --config "$tmp/$role.toml"
  if [ "$role" = client ]; then
    input=ca.pem
    diagnostic='CA bundle too large'
  else
    input=fullchain.pem
    diagnostic='certificate chain too large'
  fi
  sed "s|$tmp/$input|$tmp/oversized.pem|" "$tmp/$role.toml" > "$tmp/bad.toml"
  if target/debug/wssmux check --config "$tmp/bad.toml" > "$tmp/error" 2>&1; then exit 1; fi
  grep -F "$diagnostic" "$tmp/error"
  grep -qx 'workers = "auto"' "$tmp/$role.toml"
  if grep -q '^max_workers =' "$tmp/$role.toml"; then exit 1; fi
  for invalid in 0 3 129; do
    sed 's/^workers = "auto"/workers = 4/' "$tmp/$role.toml" > "$tmp/bad.toml"
    echo "max_workers = $invalid" >> "$tmp/bad.toml"
    if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  done
  for invalid in 'resume_record_bytes = 16383' 'resume_record_bytes = 65505' 'resume_read_timeout = 4' 'resume_read_timeout = 21'; do
    cp "$tmp/$role.toml" "$tmp/bad.toml"
    echo "$invalid" >> "$tmp/bad.toml"
    if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  done
  echo 'lossy_wan = true' >> "$tmp/$role.toml"
  echo 'drain_seconds = 180' >> "$tmp/$role.toml"
  echo 'shutdown_drain_seconds = 300' >> "$tmp/$role.toml"
  target/debug/wssmux check --config "$tmp/$role.toml"
  sed 's/shutdown_drain_seconds = 300/shutdown_drain_seconds = 301/' "$tmp/$role.toml" > "$tmp/bad.toml"
  if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  sed "s/drain_seconds = 180/drain_seconds = 0/" "$tmp/$role.toml" > "$tmp/open.toml"
  target/debug/wssmux check --config "$tmp/open.toml"
  for invalid in -1 86401; do
    sed "s/drain_seconds = 180/drain_seconds = $invalid/" "$tmp/$role.toml" > "$tmp/bad.toml"
    if target/debug/wssmux check --config "$tmp/bad.toml"; then exit 1; fi
  done
done
chmod 0644 "$tmp/token"
if target/debug/wssmux check --config "$tmp/client.toml"; then exit 1; fi
