#!/bin/sh
set -eu

# The optional admin command lives in sbin. Keep the packaged executable
# and the absolute paths used by systemd untouched.
if [ "${1:-}" = --install-release ]; then
  shift
elif [ "${0##*/}" = wssmux ]; then
  if [ "$#" = 0 ]; then
    set -- --menu
  else
    exec /usr/local/bin/wssmux "$@"
  fi
fi

if [ "$(uname -s)" != Linux ]; then
  echo "WSSMux release packages require Linux with systemd." >&2
  exit 1
fi

choose() {
  printf 'Select > '
  IFS= read -r choice || exit 0
}

check_config() {
  sudo -u wssmux /usr/local/bin/wssmux check --config "$config"
}

show_logs() {
  sudo journalctl -u "$unit" --no-pager -o short-iso "$@"
}

live_log() {
  printf 'Live log for %s (Ctrl+C to return)\n' "$unit"
  # Catch INT in the menu but leave the foreground command interruptible.
  trap 'printf "\\n"' INT
  result=0
  show_logs -n 200 -f || result=$?
  trap - INT
  [ "$result" = 0 ] || [ "$result" = 130 ]
}

manage_role() {
  unit="wssmux@$1.service"
  config="/etc/wssmux/$1.toml"
  while :; do
    state=$(systemctl is-active "$unit" 2>/dev/null) || :
    boot=$(systemctl is-enabled "$unit" 2>/dev/null) || :
    printf '\n=== %s | %s | %s ===\n%s\n' "$unit" "${state:-unknown}" "${boot:-unknown}" "$config"
    cat <<'MENU'
  1  Edit config          2  Check config
  3  Start                4  Stop
  5  Restart              6  Reload
  7  Enable at boot       8  Disable at boot
  9  Service status      10  Tunnel readiness
 11  Recent logs         12  Live log
 13  Logs since boot      0  Back
MENU
    choose
    case "$choice" in
      0) return 0 ;;
      1) sudo -e "$config" && check_config ;;
      2) check_config ;;
      3) check_config && sudo systemctl start "$unit" ;;
      4) sudo systemctl stop "$unit" ;;
      5) check_config && sudo systemctl restart "$unit" ;;
      6) check_config && sudo systemctl reload "$unit" ;;
      7) sudo systemctl enable "$unit" ;;
      8) sudo systemctl disable "$unit" ;;
      9) sudo systemctl --no-pager status "$unit" ;;
      10) sudo -u wssmux /usr/local/bin/wssmux tunnel-ready --config "$config" ;;
      11) show_logs -n 100 ;;
      12) live_log ;;
      13) show_logs -b -n 200 ;;
      *) echo 'Unknown option' ;;
    esac || printf 'Action failed for %s. Check service status and recent logs.\n' "$unit" >&2
  done
}

main_menu() {
  while :; do
    cat <<'MENU'

=== WSSMux | Linux ===
  1  Install / update WSSMux
  2  Manage server
  3  Manage client
  0  Exit
MENU
    choose
    case "$choice" in
      0) return 0 ;;
      1)
        if [ ! -f "$0" ]; then
          echo 'Save install.sh to a regular file before installing from the menu.' >&2
          continue
        fi
        # A separate shell preserves fail-fast checks and archive cleanup.
        if sh "$0" --install-release latest; then
          echo 'Configure credentials and check the config before starting. Restart manually after updates.'
        else
          echo 'Installation failed. Check the error above and use a current installer.' >&2
        fi ;;
      2) manage_role server ;;
      3) manage_role client ;;
      *) echo 'Unknown option' ;;
    esac
  done
}

if [ "${1:-}" = --menu ]; then
  main_menu
  exit 0
fi

tag=${1:-latest}

case "$(uname -m)" in
  x86_64) arch=x86_64 ;;
  aarch64) arch=aarch64 ;;
  *) echo "Unsupported CPU architecture." >&2; exit 1 ;;
esac

package=wssmux-linux-$arch.tar.gz
base=https://github.com/dr-hoseyn/WSSMux/releases
case "$tag" in
  latest)
    latest=$(curl --proto '=https' --proto-redir '=https' -fsSL -o /dev/null -w '%{url_effective}' "$base/latest")
    tag=${latest##*/}
    url="$base/download/$tag" ;;
  v[0-9]*) url="$base/download/$tag" ;;
  *) echo "Expected latest or a release tag such as v0.2.0" >&2; exit 1 ;;
esac
printf '%s\n' "$tag" | grep -Eq '^v[0-9]+[.][0-9]+[.][0-9]+$' || exit 1

# Trust only digests reviewed and pinned in this installer. Do not fetch
# checksums from the release alongside the package being verified.
case "$tag/$arch" in
  v0.6.1/aarch64) digest=1513f78804557d245c1fec6ff51fe8a85444139ae2dea6984dc04a34f72858a6 ;;
  v0.6.1/x86_64) digest=728c0224cbe1579520eb0565b1411e0480ca18007a3e6d4312cf7e865f46a983 ;;
  v0.6.2/aarch64) digest=1155cf946946edcfc9a2514734b0f9fc7ea5d4711a359f39f35854b2a67a71c6 ;;
  v0.6.2/x86_64) digest=b88c514f29c59fec66fc85c1a51ca1a2ebec40282008ea5508ca81def65b7d16 ;;
  v0.7.0/aarch64) digest=a6a6143d081bad012047de5896621e3caa0eb657277049d908a1e46be8ae36d4 ;;
  v0.7.0/x86_64) digest=b9f4cfbf1117342bf3492706d57b6b13a0d988124b6bf718ed5ab2cb611531aa ;;
  v0.7.1/aarch64) digest=b1aa476e794971b42e7e1436a00aa9c9e24b3c5aaf8cae2a0efa4e992042c454 ;;
  v0.7.1/x86_64) digest=50a0b2b1ad17a24aa5bc42383febf7dc05217f4f96672bbf4d8fcf394920e6a4 ;;
  v0.7.2/aarch64) digest=9fe176d3457b6143e43b8e15e78c4e42feac4b50f48ecef0bc861ceead0c6900 ;;
  v0.7.2/x86_64) digest=ff99fe27c30f821fd3bc1e736641edc3b21c27f2dfc3a93005a342d7a5f1760e ;;
  v0.8.1/aarch64) digest=e97ecaf67066a7e577f0e155a418d6d81a692af7d16894fab481836d448e59bd ;;
  v0.8.1/x86_64) digest=d229381f7e7fdec65d97966b59b0c700176f9abf1b2bb34d27094bb32140d5af ;;
  # Release pins
  v0.6.0/aarch64) digest=1aa551964dc1ae79611d10e401f5d7811959f451363ba0c454e11f3b693c6745 ;;
  v0.6.0/x86_64) digest=bc0e52fe36d8f13a0f56f6a52fbeba4cbf83e89a18d9fcae10fb0ad93f1a3b54 ;;
  *)
    printf 'No trusted checksum for %s (%s). Use the current installer or build that tag from source.\n' "$tag" "$arch" >&2
    exit 1 ;;
esac
tmp=$(mktemp -d)
# Keep the package and cleanup paths valid after changing directories.
case "$tmp" in
  /*) ;;
  *) tmp="$PWD/$tmp" ;;
esac
trap 'rm -rf "$tmp"' 0
cd "$tmp"

curl --proto '=https' --proto-redir '=https' -fsSL -o "$package" "$url/$package"
printf '%s  %s\n' "$digest" "$package" | sha256sum -c -
tar -xzf "$package"
version=$(./wssmux version)
if [ "$version" != "wssmux ${tag#v}" ]; then
  printf 'Package version mismatch: expected wssmux %s\n' "${tag#v}" >&2
  exit 1
fi
echo "Installing $version"
case "$version" in
  "wssmux 0.1."*|"wssmux 0.2.0")
    echo "Warning: legacy build. Active streams can close on control loss. Upgrade both peers for connection draining." >&2 ;;
esac
sudo sh scripts/install.sh "$tmp/wssmux"
