#!/bin/sh
set -eu

tag=${1:?Usage: install.sh vVERSION}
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
url=https://github.com/dr-hoseyn/WSSMux/releases/download/$tag
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
cd "$tmp"

curl -fsSLO "$url/$package"
curl -fsSLO "$url/$package.sha256"
sha256sum -c "$package.sha256"
tar -xzf "$package"
sudo sh scripts/install.sh "$tmp/wssmux"
