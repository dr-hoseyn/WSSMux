#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd)
base=d93ef94979953b84208aa0824cbaaf3cde1f6c44
lab=$(mktemp -d)
echo "Lab directory: $lab" >&2
git -C "$here/../.." archive "$base" | tar -xf - -C "$lab"
cd "$lab"
test ! -e .git
git apply --check "$here/prototype.patch"
cp "$here"/*.py "$here"/{launch,cubic,confirm,screen,cap,flow}.sh .
touch LAB_ONLY
if [[ ${1:-} != --check ]]; then
    cargo build --release --locked --features profile-alloc
    cp target/release/wssmux stock
fi
git apply "$here/prototype.patch"
if [[ ${1:-} != --check ]]; then
    cargo build --release --locked --features profile-alloc
    cp target/release/wssmux tuned
fi
printf '%s\n' "$lab"
