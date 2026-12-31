#!/bin/sh
set -eu
cd "$(dirname "$0")"
umask 077
lib=/usr/local/lib/wssmux-telegram
base=/etc/wssmux-telegram
test "$(id -u)" = 0 || { echo 'Run with sudo' >&2; exit 1; }
install -d -m 755 "$lib"

account() {
    if id "$1" >/dev/null 2>&1; then
        test "$(getent passwd "$1" | cut -d: -f6)" = "$2" || exit 1
        test "$(id -u "$1")" != 0
    else
        useradd --system --user-group --no-create-home --home-dir "$2" --shell "$3" "$1"
    fi
}

case "${1:-}" in
controller)
    /usr/bin/python3 -I -c 'import tomllib'
    test -x /usr/bin/ssh
    account wm-bot "$base" /usr/sbin/nologin
    install -d -m 750 -g wm-bot "$base"
    install -m 644 bot.py "$lib/bot.py"
    install -m 644 wssmux-telegram.service /etc/systemd/system/
    for f in config.toml token known_hosts; do
        if [ ! -e "$base/$f" ]; then
            src=/dev/null
            if [ "$f" = config.toml ]; then src=config.example.toml; fi
            install -m 640 -g wm-bot "$src" "$base/$f"
        fi
    done
    if [ ! -e "$base/id_ed25519" ]; then
        ssh-keygen -q -t ed25519 -N '' -f "$base/id_ed25519"
        chown wm-bot:wm-bot "$base/id_ed25519"
    fi
    systemctl daemon-reload
    cat "$base/id_ed25519.pub"
    echo "Configure $base before enabling wssmux-telegram."
    ;;
server|client)
    role=$1
    case "${2:-}" in read|control) ;; *) echo 'Specify read or control' >&2; exit 1;; esac
    test -x /usr/local/bin/wssmux
    test -f "/etc/wssmux/$role.toml"
    test -x /usr/bin/sudo
    /usr/bin/python3 -I -c 'import sys; assert sys.version_info >= (3, 8)'
    tmp=$(mktemp -d)
    trap 'rm -f "$tmp/key" "$tmp/rules" "$tmp/auth"; rmdir "$tmp"' EXIT
    printf 'Paste the controller public key (ssh-ed25519): '
    read -r kind key comment
    test "$kind" = ssh-ed25519
    case "$key" in *[!A-Za-z0-9+/=]*|'') exit 1;; esac
    printf 'ssh-ed25519 %s\n' "$key" > "$tmp/key"
    ssh-keygen -l -f "$tmp/key"
    user=wm-$role
    home=/var/lib/$user
    account "$user" "$home" /bin/sh
    install -d -m 755 "$home" "$home/.ssh"
    install -m 755 endpoint.py "$lib/endpoint"
    printf 'restrict,command="%s/endpoint %s %s" ssh-ed25519 %s\n' "$lib" "$role" "$2" "$key" > "$tmp/auth"
    for verb in tunnel-ready ready check; do
        echo "$user ALL=(wssmux) NOPASSWD: /usr/local/bin/wssmux $verb --config /etc/wssmux/$role.toml"
    done > "$tmp/rules"
    if [ "$2" = control ]; then
        for verb in start stop restart reload; do
            echo "$user ALL=(root) NOPASSWD: /usr/bin/systemctl --no-block $verb wssmux@$role.service"
        done >> "$tmp/rules"
    fi
    visudo -cf "$tmp/rules"
    install -m 440 "$tmp/rules" "/etc/sudoers.d/$user"
    install -m 644 "$tmp/auth" "$home/.ssh/authorized_keys"
    if [ -r /etc/ssh/ssh_host_ed25519_key.pub ]; then
        echo 'SSH host key for known_hosts:'
        cut -d' ' -f1,2 /etc/ssh/ssh_host_ed25519_key.pub
    fi
    ;;
*) echo 'Usage: install.sh controller | {server|client} {read|control}' >&2; exit 1;;
esac
