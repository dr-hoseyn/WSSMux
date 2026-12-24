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
    latest=$(curl -fsSL -o /dev/null -w '%{url_effective}' "$base/latest")
    tag=${latest##*/}
    url="$base/download/$tag" ;;
  v[0-9]*) url="$base/download/$tag" ;;
  *) echo "Expected latest or a release tag such as v0.2.0" >&2; exit 1 ;;
esac
printf '%s\n' "$tag" | grep -Eq '^v[0-9]+[.][0-9]+[.][0-9]+$' || exit 1
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
cd "$tmp"

curl -fsSLO "$url/$package"
# The last unsigned release has fixed digests pinned in this installer.
case "$tag/$arch" in
  v0.6.0/aarch64) digest=1aa551964dc1ae79611d10e401f5d7811959f451363ba0c454e11f3b693c6745 ;;
  v0.6.0/x86_64) digest=bc0e52fe36d8f13a0f56f6a52fbeba4cbf83e89a18d9fcae10fb0ad93f1a3b54 ;;
  *)
    command -v gh >/dev/null || { echo "GitHub CLI is required to verify release provenance." >&2; exit 1; }
    gh attestation verify "$package" --repo dr-hoseyn/WSSMux \
      --signer-workflow dr-hoseyn/WSSMux/.github/workflows/release.yml \
      --source-ref "refs/tags/$tag" --deny-self-hosted-runners
    digest= ;;
esac
if [ -n "$digest" ]; then
  printf '%s  %s\n' "$digest" "$package" | sha256sum -c -
fi
tar -xzf "$package"
version=$(./wssmux version)
echo "Installing $version"
case "$version" in
  "wssmux 0.1."*|"wssmux 0.2.0")
    echo "Warning: legacy build. Active streams can close on control loss. Upgrade both peers for connection draining." >&2 ;;
esac
sudo sh scripts/install.sh "$tmp/wssmux"
