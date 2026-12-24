"""Launch paired lab units in private work directories. See WAN.md."""

import os
import subprocess as sp
import sys
from ipaddress import IPv4Address
from pathlib import Path

if sys.argv[1:] not in (["server"], ["client"], ["server", "stop"], ["client", "stop"]):
    raise SystemExit("usage: wan_units.py server|client [stop]")
os.umask(0o077)
server = IPv4Address(os.environ["LAB_SERVER"])
client = IPv4Address(os.environ["LAB_CLIENT"])
root = Path.cwd()
side = sys.argv[1]
srv = side == "server"
peer = str(client if srv else server)
for j, k in enumerate(["stock", "hybrid", "adaptive", "lanes", "auto"]):
    unit = "wanc73f" + k
    if len(sys.argv) > 2:
        sp.run(["systemctl", "stop", unit], check=True)
        continue
    port = 35443 + j
    hub = f"{server}:{port}"
    cfg = k + ".toml"
    env = {}
    flag = str(bool(j)).lower()
    conf = f'''role="{side}"
hub="{hub}"
token_file="secret"
version="2"
workers=2
sessions=8
stripe={flag}
stripe_upload={flag}
status_file="{root}/{k}.json"
'''
    conf += (
        f'cert="lab.pem"\nkey="lab.key"\nmap=["127.0.0.1:{38111 + j}=127.0.0.1:39111"]\n'
        if srv
        else 'name="lab.test"\nca="lab.pem"\npool=8\nallow=["127.0.0.1:39111"]\n'
    )
    if j:
        env.update(
            LAB_DYNAMIC="1",
            LAB_SEVEN="1",
            LAB_RESERVE="1",
            LAB_INTERVAL="4",
            LAB_CHUNK="aligned",
            LAB_BIG="1",
        )
        if j in (3, 4) and os.getenv("WAN_PIN") == "1":
            env["LAB_PIN"] = "1"
            if j == 3:
                env["LAB_SIX"] = "1"
        if j == 4:
            env["LAB_WEIGHTED"] = "1"
        if not srv:
            rate_file = {
                "hybrid": "rate",
                "adaptive": "adaptive.rate",
                "lanes": "lanes.rate",
                "auto": "auto.rate",
            }[k]
            env["LAB_RATE"] = str(root / rate_file)
    cmd = [str(root / ("tuned" if j else "stock")), side, "--config", cfg]

    Path(cfg).write_text(conf)
    sp.run(
        [
            "systemd-run",
            "--collect",
            "--unit=" + unit,
            "-p",
            "WorkingDirectory=" + str(root),
            "-p",
            "RuntimeMaxSec=2000",
            "-p",
            "IPAddressDeny=any",
            "-p",
            "IPAddressAllow=localhost",
            "-p",
            "IPAddressAllow=" + peer,
            "-p",
            f"StandardOutput=append:{root}/{k}.log",
            "-p",
            "StandardError=inherit",
            *["--setenv=" + a + "=" + b for a, b in env.items()],
            *cmd,
        ],
        check=True,
    )
