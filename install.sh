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
