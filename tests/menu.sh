#!/bin/sh
set -eu
repo=$(CDPATH='' cd -- "$(dirname "$0")/.." && pwd)
stage=$(mktemp -d)
trap 'rm -rf "$stage"' 0
export CALLS="$stage/calls"
sed 's|exec /usr/local/bin/wssmux |exec ./engine |' "$repo/install.sh" > "$stage/wssmux"
cd "$stage"
cat > ./engine <<'EOF'
#!/bin/sh
test "$#" = 3 && test "$1" = check && test "$2" = --config && test "$3" = 'config file.toml'
EOF
printf '#!/bin/sh\necho Linux\n' > ./uname
printf '#!/bin/sh\necho inactive\nexit 3\n' > ./systemctl
cat > ./sudo <<'EOF'
#!/bin/sh
echo "$*" >> "$CALLS"
case "$*" in
  *' check --config '*) exit "${CHECK_RESULT:-0}" ;;
  *' -f') exit 130 ;;
esac
EOF
chmod +x uname systemctl sudo wssmux engine
export PATH="$stage:$PATH"
./wssmux check --config 'config file.toml'
printf '2\n11\n12\n13\n3\n0\n3\n7\n4\n10\n0\n0\n' | ./wssmux > menu.out 2> menu.err
test ! -s menu.err
cat > expected <<'EOF'
journalctl -u wssmux@server.service --no-pager -o short-iso -n 100
journalctl -u wssmux@server.service --no-pager -o short-iso -n 200 -f
journalctl -u wssmux@server.service --no-pager -o short-iso -b -n 200
-u wssmux /usr/local/bin/wssmux check --config /etc/wssmux/server.toml
systemctl start wssmux@server.service
systemctl enable wssmux@client.service
systemctl stop wssmux@client.service
-u wssmux /usr/local/bin/wssmux tunnel-ready --config /etc/wssmux/client.toml
EOF
diff -u expected "$CALLS"
: > "$CALLS"
printf 'bad\n3\n3\n5\n6\n11\n' | CHECK_RESULT=1 sh "$repo/install.sh" --menu > menu.out 2> menu.err
grep -q 'Unknown option' menu.out
test "$(grep -c 'Action failed' menu.err)" -eq 3
if grep -q '^systemctl ' "$CALLS"; then exit 1; fi
grep -q '^journalctl -u wssmux@client.service ' "$CALLS"
echo 'Menu tests passed.'
