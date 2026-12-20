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

# Serialize upgrades without leaving a lock file behind.
exec 9</etc/wssmux
if ! flock -n 9; then
  echo "Cannot lock /etc/wssmux for installation (requires flock)." >&2
  exit 1
fi

bin_path=/usr/local/bin/wssmux
unit_path=/etc/systemd/system/wssmux@.service
bin_dir=
unit_dir=
example=
pending=false
reload=false
restore() {
  # A missing staged file means the rename took effect, even if a signal
  # arrived before the shell could record success.
  if [ -e "$1/new" ]; then return 0; fi
  if [ -e "$1/old" ] || [ -L "$1/old" ]; then
    mv -fT "$1/old" "$2"
  else
    rm -f "$2"
  fi
}
cleanup() {
  result=$?
  trap - 0
  trap '' HUP INT TERM
  set +e
  if $pending; then
    echo "Installation failed. Restoring previous executable and service unit." >&2
    if ! restore "$unit_dir" "$unit_path"; then
      echo "Unit restore failed. Inspect $unit_dir before restarting." >&2
      unit_dir=
    fi
    if ! restore "$bin_dir" "$bin_path"; then
      echo "Executable restore failed. Inspect $bin_dir before restarting." >&2
      bin_dir=
    fi
    if $reload && ! systemctl daemon-reload; then
      echo "Reload failed after rollback. Check files and run systemctl daemon-reload." >&2
    fi
  fi
  for dir in "$bin_dir" "$unit_dir"; do
    if [ -n "$dir" ]; then
      rm -f "$dir/new" "$dir/old"
      rmdir "$dir"
    fi
  done
  if [ -n "$example" ]; then rm -f "$example"; fi
  exit "$result"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
bin_dir=$(mktemp -d /usr/local/bin/.wssmux.XXXXXXXX)
unit_dir=$(mktemp -d /etc/systemd/system/.wssmux.XXXXXXXX)
binary=$bin_dir/new
unit=$unit_dir/new
# Keep the original inodes and metadata until systemd accepts the reload.
if [ -e "$bin_path" ] || [ -L "$bin_path" ]; then ln -PT "$bin_path" "$bin_dir/old"; fi
if [ -e "$unit_path" ] || [ -L "$unit_path" ]; then ln -PT "$unit_path" "$unit_dir/old"; fi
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
pending=true
mv -fT "$binary" "$bin_path"
mv -fT "$unit" "$unit_path"
reload=true
systemctl daemon-reload
pending=false
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
