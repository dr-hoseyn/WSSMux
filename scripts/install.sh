#!/bin/sh
set -eu
CDPATH='' cd -- "$(dirname "$0")/.."
bin=${1:-target/release/wssmux}
test -f "$bin"

require_config() {
  if [ ! -f "$1" ]; then
    printf 'Expected a regular config file at %s\n' "$1" >&2
    if [ -n "${2:-}" ]; then printf '%s\n' "$2" >&2; fi
    exit 1
  fi
}

publish_default() {
  # A regular config created during staging takes precedence over the default.
  link_error=''
  if [ -n "$1" ] && link_error=$(ln -T -- "$1" "$2" 2>&1); then
    return 0
  fi
  require_config "$2" "$link_error"
}

if ! getent group wssmux >/dev/null; then groupadd --system wssmux; fi
if ! id wssmux >/dev/null 2>&1; then
  useradd --system --gid wssmux --home-dir /nonexistent --shell /usr/sbin/nologin wssmux
fi
install -d -o root -g wssmux -m 0750 /etc/wssmux
# Stage every copy next to its destination before publishing any of them.
# A failed unit or config copy must not leave a new binary with the old unit.
binary=/usr/local/bin/wssmux
unit=/etc/systemd/system/wssmux@.service
for dest in "$binary" "$unit"; do
  if [ -d "$dest" ]; then
    printf 'Cannot replace directory: %s\n' "$dest" >&2
    exit 1
  fi
done
# Minimal systems may omit either parent. Leave existing permissions intact
# and keep newly created parents traversable by the service account.
(umask 022; mkdir -p -- "${binary%/*}" "${unit%/*}")
# Serialize publishers and recovery on the stable configuration directory.
exec 9< /etc/wssmux
if ! flock -n 9; then
  echo 'Cannot lock /etc/wssmux for installation (requires flock).' >&2
  exit 1
fi
journal="$binary.install-pending"
binary_dir='' unit_dir='' server_tmp='' client_tmp=''
reload_started=0

exists() { [ -e "$1" ] || [ -L "$1" ]; }
same() {
  # Compare directory entries, including dangling symlinks, without following them.
  left=$(stat -c '%d:%i' -- "$1") || return 2
  right=$(stat -c '%d:%i' -- "$2") || return 2
  [ "$left" = "$right" ]
}

stage_replacement() {
  if exists "$1"; then ln -PT -- "$1" "$2/old"; fi
  install -m "$4" -- "$3" "$2/new"
}

publish() {
  if exists "$2/old"; then
    same "$1" "$2/old" || return 1
    if [ "$exchange" = yes ]; then
      ln -T -- "$2/new" "$2/slot"
      mv --exchange --no-copy -T -- "$2/slot" "$1"
    else
      # Older coreutils lack exchange. Claim the entry before inspecting it.
      mv -T -- "$1" "$2/slot"
      same "$2/slot" "$2/old" || return 1
      ln -PT -- "$2/new" "$1"
    fi
    same "$2/slot" "$2/old" || return 1
  else
    ln -PT -- "$2/new" "$1"
  fi
}

restore() {
  # A writer may have arrived after the identity check. Inspect the actual
  # displaced entry and use no-clobber links for all restores.
  if exists "$1"; then
    if same "$1" "$2/new"; then
      if exists "$2/retired"; then return 1; fi
      mv -T -- "$1" "$2/retired" || return 1
    elif [ "$?" != 1 ]; then
      return 1
    fi
  fi
  prior="$2/old"
  if exists "$2/slot" && ! same "$2/slot" "$2/new"; then prior="$2/slot"; fi
  if exists "$2/retired" && ! same "$2/retired" "$2/new"; then prior="$2/retired"; fi
  if exists "$1"; then
    # Leave an external replacement in place. Keep displaced third-party
    # data for an operator if another replacement has appeared since.
    if exists "$prior" && ! same "$prior" "$1" && ! same "$prior" "$2/old"; then
      return 1
    fi
  elif exists "$prior"; then
    ln -PT -- "$prior" "$1" || return 1
  fi
}

discard() {
  [ -n "$1" ] || return 0
  rm -f -- "$1/slot" "$1/retired" "$1/new" "$1/old" "$1/record" &&
    rmdir -- "$1"
}

finish_transaction() {
  # Persist both destinations before forgetting the recovery record.
  sync -f "$binary_dir" "$unit_dir" || return 1
  rm -- "$journal" || return 1
  sync -f "$binary_dir" || return 1
}

rollback() {
  restored=1
  restore "$unit" "$unit_dir" || restored=0
  restore "$binary" "$binary_dir" || restored=0
  if [ "$restored" = 0 ]; then
    printf 'Check %s and %s manually. Recovery directories: %s and %s\n' \
      "$binary" "$unit" "$binary_dir" "$unit_dir" >&2
    return 1
  fi
  if [ "$reload_started" = 1 ]; then systemctl daemon-reload || return 1; fi
  finish_transaction
}

# A record exists only after staging completed. Never source its contents.
if exists "$journal"; then
  if [ ! -f "$journal" ] || [ -L "$journal" ]; then
    echo "Expected a regular recovery record at $journal" >&2
    exit 1
  fi
  IFS=' ' read -r b u extra < "$journal"
  case "$b:$u" in
    ??????:??????) ;;
    *) echo 'Invalid installation recovery record' >&2; exit 1 ;;
  esac
  case "$b$u$extra" in *[!a-zA-Z0-9]*) exit 1 ;; esac
  [ -z "$extra" ]
  binary_dir="$binary.$b"
  unit_dir="$unit.$u"
  for dir in "$binary_dir" "$unit_dir"; do
    [ ! -L "$dir" ] && [ -f "$dir/new" ] || exit 1
  done
  same "$journal" "$binary_dir/record" || exit 1
  reload_started=1
  echo 'Recovering interrupted WSSMux installation.' >&2
  rollback || exit 1
  discard "$binary_dir"
  discard "$unit_dir"
  binary_dir='' unit_dir='' reload_started=0
fi

cleanup() {
  trap '' HUP INT TERM
  set +e
  for file in "$server_tmp" "$client_tmp"; do
    if [ -n "$file" ]; then rm -f -- "$file"; fi
  done
  if exists "$journal"; then
    if ! same "$journal" "$binary_dir/record" || ! rollback; then
      echo 'Recovery incomplete. Inspect the files and retry the installer.' >&2
      return 1
    fi
  fi
  discard "$binary_dir"
  discard "$unit_dir"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
exchange=no
if mv --help 2>&1 | grep -q -- '--exchange'; then exchange=yes; fi
binary_dir=$(mktemp -d "$binary.XXXXXX")
stage_replacement "$binary" "$binary_dir" "$bin" 0755
unit_dir=$(mktemp -d "$unit.XXXXXX")
stage_replacement "$unit" "$unit_dir" scripts/wssmux@.service 0644
for role in server client; do
  dest="/etc/wssmux/$role.toml"
  if [ -e "$dest" ] || [ -L "$dest" ]; then
    require_config "$dest"
  else
    tmp=$(mktemp "$dest.XXXXXX")
    case "$role" in
      server) server_tmp=$tmp ;;
      client) client_tmp=$tmp ;;
    esac
    install -o root -g wssmux -m 0640 -- "configs/$role.toml" "$tmp"
  fi
done
publish_default "$server_tmp" /etc/wssmux/server.toml
publish_default "$client_tmp" /etc/wssmux/client.toml
# A hard link publishes the complete record on the binary filesystem.
printf '%s %s\n' "${binary_dir##*.}" "${unit_dir##*.}" > "$binary_dir/record"
sync -f "$binary_dir" "$unit_dir"
ln -T -- "$binary_dir/record" "$journal"
sync -f "$binary_dir"
publish "$binary" "$binary_dir"
publish "$unit" "$unit_dir"
reload_started=1
systemctl daemon-reload
same "$binary" "$binary_dir/new"
same "$unit" "$unit_dir/new"
finish_transaction
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
