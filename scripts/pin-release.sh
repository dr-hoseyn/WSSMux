#!/bin/sh
set -eu

tag=$1
packages=$2
case "$tag" in
  *[!0-9v.]*) exit 1 ;;
esac
printf '%s\n' "$tag" | grep -Eq '^v[0-9]+[.][0-9]+[.][0-9]+$'
if grep -Fq "  $tag/" install.sh; then
  echo "Installer pins already exist for $tag" >&2
  exit 1
fi

stage=$(mktemp -d)
trap 'rm -rf "$stage"' 0
for arch in aarch64 x86_64; do
  archive="wssmux-linux-$arch.tar.gz"
  checksum=$(cd "$packages" && sha256sum "$archive")
  printf '%s\n' "$checksum" | cmp - "$packages/$archive.sha256"
  digest=${checksum%% *}
  printf '  %s/%s) digest=%s ;;\n' "$tag" "$arch" "$digest" >> "$stage/pins"
done

awk -v pins="$stage/pins" '
  /^  # Release pins$/ {
    while ((getline line < pins) > 0) print line
    close(pins)
    found++
  }
  { print }
  END { if (found != 1) exit 1 }
' install.sh > "$stage/installer"
sh -n "$stage/installer"
cat "$stage/installer" > install.sh
