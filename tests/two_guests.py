"""Isolated Ubuntu cloud-image test. See docs/TWO-GUESTS.md."""
import argparse
from contextlib import ExitStack
import heapq
import io
from itertools import count
from pathlib import Path
import secrets
import select
import socket
import subprocess
import tempfile
import time

import pycdlib

from frame_loss import FrameLoss

ROOT = Path(__file__).resolve().parents[1]
ROLES = ("server", "client")


def seed(path, role, index, mac, token, binary, loss, burst, mixed, wide):
    cd = pycdlib.PyCdlib()
    cd.new(interchange_level=3, vol_ident="cidata", rock_ridge="1.09", joliet=3)

    def add(name, data):
        data = data.encode() if isinstance(data, str) else data
        iso = "/" + name.upper().replace("-", "_").replace(".", "_") + ";1"
        cd.add_fp(io.BytesIO(data), len(data), iso_path=iso, rr_name=name, joliet_path="/" + name)

    add("meta-data", f"instance-id: test-{role}\nlocal-hostname: {role}\n")
    add("network-config", f"""version: 2
ethernets:
  fixture:
    match:
      macaddress: "{mac}"
    addresses: [192.0.2.{index}/24]
    optional: true
""")
    add("user-data", f"""#!/bin/bash
exec >/dev/ttyS0 2>&1
trap 'echo TEST_RESULT=$?; systemctl --no-block poweroff' EXIT
set -eu
mount -o ro /dev/sr0 /mnt
lab=$(mktemp -d)
cd "$lab"
cp /mnt/*.der /mnt/token /mnt/*.py /mnt/wssmux .
chmod 0600 *.der token
chmod 0755 wssmux
chown -R nobody:nogroup "$lab"
runuser -u nobody -- python3 -Bu guest.py {role} {"--loss" if loss else ""} {"--burst" if burst > 1 else ""} {"--mixed" if mixed else ""} {"--wide" if wide else ""}
""")
    add("guest.py", (ROOT / "tests/guest.py").read_bytes())
    if mixed:
        add("mixed.py", (ROOT / "tests/mixed.py").read_bytes())
    add("wssmux", binary.read_bytes())
    add("token", token)
    for name in (["valid.der", "valid-key.der"] if role == "server" else ["root.der"]):
        add(name, (ROOT / "fixtures/pki" / name).read_bytes())
    cd.write(str(path))
    cd.close()


def endpoint(stack):
    sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
    sock.bind(("127.0.0.1", 0))
    return sock


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait()


def run(args, tmp, stack):
    token = secrets.token_hex(32)
    processes, logs, ports = [], [], []
    for index, role in enumerate(ROLES, 1):
        mac = f"52:54:00:00:55:0{index}"
        iso = tmp / f"{role}.iso"
        seed(iso, role, index, mac, token, args.binary, args.loss, args.burst, args.mixed, args.wide)
        log = args.output.resolve() / f"{role}.log"
        logs.append(log)
        bridge = endpoint(stack)
        ports.append(bridge)
        with endpoint(stack) as reserved:
            addr = reserved.getsockname()
        bridge.connect(addr)
        dest = bridge.getsockname()[1]
        net = f"socket,id=link,udp=127.0.0.1:{dest},localaddr=127.0.0.1:{addr[1]}"
        proc = subprocess.Popen([args.qemu, "-machine", "q35", "-accel", "tcg", "-cpu", "max",
                                 "-m", "576", "-smp", "2", "-snapshot", "-drive",
                                 f"file={args.image.resolve()},format=qcow2,if=virtio",
                                 "-cdrom", str(iso), "-netdev", net, "-device",
                                 f"virtio-net-pci,netdev=link,mac={mac}", "-display", "none",
                                 "-serial", f"file:{log}", "-no-reboot"])
        stack.callback(stop, proc)
        processes.append(proc)

    start = check = time.perf_counter()
    sequence = count()
    model = FrameLoss(args.loss, 1, args.seed)
    queue = []
    phase = "loss" if args.loss else "before"
    dropped = 0
    while time.perf_counter() - start < 900:
        now = time.perf_counter()
        if now >= check:
            check = now + .25
            text = [p.read_bytes() if p.exists() else b"" for p in logs]
            for proc, log in zip(processes, text):
                if b"Kernel panic - not syncing" in log:
                    raise RuntimeError("guest kernel panic, inspect serial logs")
                if proc.poll() is not None and (proc.returncode or b"TEST_RESULT=0" not in log):
                    raise RuntimeError("guest failed, inspect serial logs")
            if phase == "loss" and all(b"RANDOM_COMPLETE" in l for l in text):
                if text[0].count(b"LOSS_RESULT ") != 4 or not all(model.drops):
                    raise RuntimeError("random loss test incomplete")
                print("RANDOM_PASS", model.frames, model.drops, flush=True)
                model = FrameLoss(args.loss, args.burst, args.seed + 1)
                phase = "burst"
            if phase in ("loss", "burst") and all(b"LOSS_COMPLETE" in l for l in text):
                expected = 8 if args.burst > 1 else 4
                if text[0].count(b"LOSS_RESULT ") != expected or not all(model.drops):
                    raise RuntimeError("loss test incomplete")
                print("LOSS_PASS", sum(model.frames), "frames,", sum(model.drops), "discarded",
                      "burst", model.burst, "directional", model.frames, model.drops, flush=True)
                phase = "before"
                dropped = 0
            if phase == "before" and b"BATCH before" in text[0] and all(b"LINK_READY" in l for l in text):
                outage = now
                phase = "cut"
                queue.clear()
                print("Disconnecting both guests", flush=True)
            elif phase == "cut" and all(b"LINK_DOWN" in l for l in text):
                phase = "after"
                print("Link restored after", round(now - outage, 3), "s, frames discarded", dropped, flush=True)
            if all(p.poll() is not None for p in processes):
                if phase != "after" or not dropped or b"BATCH after" not in text[0]:
                    raise RuntimeError("outage test incomplete")
                if args.mixed:
                    from mixed import export
                    export(text[0].decode("utf-8", "replace"), args.output / "mixed.csv", args.wide)
                print("TWO_GUESTS_PASS")
                return

        while queue and queue[0][0] <= now:
            _, _, port, frame = heapq.heappop(queue)
            try:
                port.send(frame)
            except ConnectionResetError:
                pass
        timeout = min(.05, max(0, queue[0][0] - now)) if queue else .05
        for port in select.select(ports, [], [], timeout)[0]:
            try:
                frame = port.recv(65535)
            except ConnectionResetError:
                continue
            if phase in ("loss", "burst") and model.discard(int(port is ports[1])):
                continue
            if phase == "cut":
                dropped += 1
            else:
                target = ports[1] if port is ports[0] else ports[0]
                heapq.heappush(queue, (time.perf_counter() + .015, next(sequence), target, frame))
    raise TimeoutError("two-guest test timed out")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--qemu", default="qemu-system-x86_64")
    parser.add_argument("--loss", type=float, default=0, help="percent random frame loss, 0 runs outage test")
    parser.add_argument("--burst", type=int, default=1, help="also drop consecutive frames per direction")
    parser.add_argument("--mixed", action="store_true", help="compare downloads with interactive traffic")
    parser.add_argument("--wide", action="store_true", help="compare initial pools 4 and 8 with eight sessions")
    parser.add_argument("--seed", type=int, default=2026)
    options = parser.parse_args()
    if options.wide and not options.mixed:
        parser.error("--wide requires --mixed")
    if options.mixed and not options.loss:
        parser.error("--mixed requires a positive --loss")
    if not 0 <= options.loss <= 100:
        parser.error("loss must be a percentage")
    if options.burst < 1 or (options.burst > 1 and not options.loss):
        parser.error("use a positive burst length and specify --loss for burst tests")
    options.output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as directory, ExitStack() as cleanup:
        run(options, Path(directory), cleanup)
