#!/bin/sh
set -eu

tag=${1:-latest}
if [ "$(uname -s)" != Linux ]; then
  echo "WSSMux release packages require Linux with systemd." >&2
  exit 1
fi

case "$(uname -m)" in
  x86_64) arch=x86_64 ;;
  aarch64) arch=aarch64 ;;
  *) echo "Unsupported CPU architecture." >&2; exit 1 ;;
esac

package=wssmux-linux-$arch.tar.gz
base=https://github.com/dr-hoseyn/WSSMux/releases
case "$tag" in
  latest) url="$base/latest/download" ;;
  v[0-9]*) url="$base/download/$tag" ;;
  *) echo "Expected latest or a release tag such as v0.2.0" >&2; exit 1 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
cd "$tmp"

curl -fsSLO "$url/$package"
curl -fsSLO "$url/$package.sha256"
sha256sum -c "$package.sha256"
tar -xzf "$package"
version=$(./wssmux version)
echo "Installing $version"
case "$version" in
  "wssmux 0.1."*|"wssmux 0.2.0")
    echo "Warning: legacy build. Active streams can close on control loss. Upgrade both peers for connection draining." >&2 ;;
esac
sudo sh scripts/install.sh "$tmp/wssmux"
