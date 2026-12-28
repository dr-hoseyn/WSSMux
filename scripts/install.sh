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
binary_dir='' unit_dir='' server_tmp='' client_tmp=''
committed=0
reload_started=0

# Keep links to both versions so rollback only touches a file we published.
stage_replacement() {
  if [ -e "$1" ] || [ -L "$1" ]; then
    ln -PT -- "$1" "$2/old"
  fi
  install -m "$4" -- "$3" "$2/new"
  ln -T -- "$2/new" "$2/next"
}

finish_replacement() {
  [ -n "$2" ] || return 0
  if [ "$committed" = 0 ] && [ "$1" -ef "$2/new" ]; then
    if [ -e "$2/old" ] || [ -L "$2/old" ]; then
      if ! mv -fT -- "$2/old" "$1"; then
        printf 'Restore %s manually from %s/old\n' "$1" "$2" >&2
        return 1
      fi
    elif ! rm -f -- "$1"; then
      printf 'Could not remove incomplete installation at %s\n' "$1" >&2
      return 1
    fi
  fi
  rm -f -- "$2/next" "$2/new" "$2/old"
  rmdir -- "$2"
}

cleanup() {
  trap '' HUP INT TERM
  set +e
  restored=1
  finish_replacement "$unit" "$unit_dir" || restored=0
  finish_replacement "$binary" "$binary_dir" || restored=0
  if [ "$restored" = 0 ]; then
    printf 'Check the binary and unit before running systemctl daemon-reload.\n' >&2
  elif [ "$committed" = 0 ] && [ "$reload_started" = 1 ]; then
    systemctl daemon-reload || printf 'Retry systemctl daemon-reload manually.\n' >&2
  fi
  for file in "$server_tmp" "$client_tmp"; do
    if [ -n "$file" ]; then rm -f -- "$file"; fi
  done
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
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
mv -fT -- "$binary_dir/next" "$binary"
mv -fT -- "$unit_dir/next" "$unit"
reload_started=1
systemctl daemon-reload
committed=1
printf '%s\n' "Installed. Configure the intended role and credentials before starting it."
