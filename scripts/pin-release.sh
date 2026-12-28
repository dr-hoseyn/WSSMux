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
next=''
cleanup() {
  if [ -n "$next" ]; then rm -f -- "$next"; fi
  rm -rf -- "$stage"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM
for arch in aarch64 x86_64; do
  archive="wssmux-linux-$arch.tar.gz"
  checksum=$(CDPATH='' cd -- "$packages" && sha256sum "$archive")
  printf '%s\n' "$checksum" | cmp - "$packages/$archive.sha256"
  digest=${checksum%% *}
  printf '  %s/%s) digest=%s ;;\n' "$tag" "$arch" "$digest" >> "$stage/pins"
done

awk -v pins="$stage/pins" '
  /^  # Release pins$/ {
    while ((getline line < pins) > 0) {
      print line
      count++
    }
    close(pins)
    found++
  }
  { print }
  END { if (found != 1 || count != 2) exit 1 }
' install.sh > "$stage/installer"
sh -n "$stage/installer"
# Publish on the checkout filesystem even when TMPDIR is on another mount.
next=$(mktemp ./.install.sh.XXXXXX)
cat "$stage/installer" > "$next"
chmod --reference=install.sh "$next"
mv -fT -- "$next" install.sh
next=''
