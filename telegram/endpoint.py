#!/usr/bin/python3 -I
"""Forced SSH command. Never interpret user input as a shell command."""
import json
import os
import subprocess

READ = ("tunnel-ready", "ready", "check")
WRITE = ("start", "stop", "restart", "reload")
FIELDS = ("streams", "carriers", "workers", "reconnects", "rss_kib", "sent", "received")


def execute(request, role, mode="read"):
    if role not in ("server", "client") or request not in READ + WRITE:
        raise ValueError()
    if request in WRITE:
        if mode != "control":
            raise ValueError()
        cmd = ["/usr/bin/systemctl", "--no-block", request, f"wssmux@{role}.service"]
        user = "root"
    else:
        cmd = ["/usr/local/bin/wssmux", request, "--config", f"/etc/wssmux/{role}.toml"]
        user = "wssmux"
    proc = subprocess.run(["/usr/bin/sudo", "-n", "-u", user, "--", *cmd],
                          stdin=subprocess.DEVNULL, capture_output=True, timeout=35)
    if proc.returncode:
        return {"result": "failed"}
    if request != "tunnel-ready":
        return {"result": "ok"}
    data = json.loads(proc.stdout)
    if data.get("wssmux") is not True or data.get("role") != role:
        raise ValueError()
    return {"result": "ok", **{k: data[k] for k in FIELDS if type(data.get(k)) is int}}


if __name__ == "__main__":
    import sys

    try:
        role, mode = sys.argv[1:]
        print(json.dumps(execute(os.environ.get("SSH_ORIGINAL_COMMAND", ""), role, mode)))
    except (ValueError, AttributeError, OSError, subprocess.TimeoutExpired):
        print('{"result":"error"}')
