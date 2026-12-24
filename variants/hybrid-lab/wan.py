"""Paired WAN load driver. Use only in an isolated lab. See WAN.md."""

import ipaddress
import json
import math
import os
import socket
import subprocess as sp
import sys
import threading
import time
from pathlib import Path
from time import time as now

if len(sys.argv) < 5 or sys.argv[1] not in ("server", "client"):
    raise SystemExit("usage: wan.py server|client START_EPOCH SECONDS CASE ...")
srv = sys.argv[1] == "server"
pinned = os.getenv("WAN_PIN") == "1"
all_echo = os.getenv("WAN_ALL_ECHO") == "1"
peer = ipaddress.IPv4Address(os.environ["LAB_SERVER"])
table = "wan_lab_" + str(os.getpid())
if not srv:
    import adaptive
    import controller as ct
    import lane
    import switching

    os.environ["BOOST"] = "1"


def wait(t):
    time.sleep(max(0, t - now()))


def spawn(fn, *args):
    t = threading.Thread(target=fn, args=args, daemon=True)
    t.start()
    return t


def exact(s, n):
    b = s.recv(n)
    while len(b) < n:
        more = s.recv(n - len(b))
        if not more:
            raise EOFError
        b += more
    return b


block = os.urandom(65536)
validate = os.getenv("WAN_CHECK") == "1"
if validate:
    # Validate a sequence header and reproducible payload per 64 KiB frame.
    import random

    block = random.Random(731).randbytes(65528)


def stream(s, d, i, end):
    try:
        with s:
            payload = bytes([i]) + block[1:] if pinned else block
            sequence = 0
            while now() < end:
                if d:
                    s.sendall(
                        sequence.to_bytes(8, "big") + payload if validate else block
                    )
                    sequence += 1
                else:
                    if validate:
                        data = exact(s, 65536)
                        if data != sequence.to_bytes(8, "big") + payload:
                            errors.append(
                                f"flow {i} expected {sequence}, got {int.from_bytes(data[:8], 'big')} tag {data[8]}"
                            )
                            return
                        sequence += 1
                        n = len(data)
                    else:
                        n = len(s.recv(131072))
                    if not n:
                        raise EOFError
                    if now() >= start:
                        counts[i] += n
    except (OSError, EOFError, ValueError) as e:
        if now() < end - 0.2:
            errors.append(repr(e))


def back(s):
    global spare, mask, ports
    try:
        s.settimeout(4)
        with s:
            typ, i = exact(s, 2)
            if typ == 2:
                if j == 4:
                    s.settimeout(180)
                while True:
                    b = exact(s, 64)
                    if i == 0:
                        fields = b.split()
                        lat, good = map(float, fields[:2])
                        if j == 4:
                            spare, mask = map(int, fields[2:])
                            b = b[:-1] + bytes([int(split)])
                        if moving and len(fields) > 2:
                            ports = tuple(map(int, fields[2:]))
                        feedback.append(lat)
                        rates.append(good)
                    elif j == 4 and all_echo:
                        feedback.append(float(b.split()[0]))
                    s.sendall(b)
            else:
                stream(s, typ == 0, i, start + 25 if i and case.endswith("v") else end)
    except (OSError, EOFError):
        pass


def serve():
    with socket.create_server(("127.0.0.1", 39111)) as l:
        while True:
            spawn(back, l.accept()[0])


def connect(typ, i, alternate=False):
    s = socket.create_connection(
        ("127.0.0.1", 38111 + j),
        3,
        source_address=(
            ("127.0.0.3" if alternate or (j == 3 and i % 2) else "127.0.0.2")
            if typ == 2
            else f"127.0.0.{11 + i}"
            if pinned and j in (3, 4)
            else "127.0.0.1",
            0,
        ),
    )
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.sendall(bytes([typ, i]))
    return s


def echo(i):
    global split
    alt = None
    try:
        with connect(2, i) as s:
            if j == 4 and i % 2:
                alt = connect(2, i, True)
            lat = 0
            while now() < end:
                t = now()
                b = f"{lat:.3f} {measured:.3f}".encode().ljust(64)
                if j == 4 and i == 0:
                    ack = int(selected[1]) + 2 * int(selected[3])
                    b = f"{lat:.3f} {measured:.3f} {spare} {ack}".encode().ljust(64)
                if moving and i == 0 and ports:
                    b = b.rstrip() + b" " + b" ".join(str(p).encode() for p in ports)
                    if len(b) > 64:
                        raise ValueError("feedback overflow")
                    b = b.ljust(64)
                selected[i] = bool(alt and split)
                channel = alt if selected[i] else s
                channel.sendall(b)
                response = exact(channel, 64)
                if j == 4 and i == 0:
                    split = bool(response[-1])
                    response = response[:-1] + b" "
                if response != b:
                    raise ValueError()
                lat = (now() - t) * 1000
                if start <= t < end:
                    latencies.append(round(lat, 2))
                    if selected[i]:
                        alternate_samples.append(round(lat, 2))
    except (OSError, EOFError, ValueError) as e:
        errors.append("echo" + repr(e))
    finally:
        if alt:
            alt.close()


def loss(p):
    rules = "table inet " + table + " {\n"
    for hook, addr, port in [("input", "saddr", "sport"), ("output", "daddr", "dport")]:
        rules += f"chain {hook} {{ type filter hook {hook} priority 0; policy accept;\nip {addr} {peer} tcp {port} {35443 + j} counter numgen random mod 1000 < {p} counter drop\n}}\n"
    sp.run(["nft", "-f", "-"], input=rules + "}\n", text=True, check=True)


if not srv:
    spawn(serve)
names = ["stock", "hybrid", "adaptive", "lanes", "auto"]
at = int(sys.argv[2])
dur = int(sys.argv[3])
for case in sys.argv[4:]:
    if case not in {"2040v", "3040v"} and (
        len(case) != 4
        or case[0] not in "0123456"
        or case[1] != "0"
        or case[2] not in "1234"
        or case[3] not in "015x"
    ):
        raise ValueError(f"unsupported download case {case!r}")
    if case.endswith("v") and dur < 30:
        raise ValueError("use at least 30 seconds for the join/leave trial")
    j, typ, n = map(int, case[:3])
    moving = j in (5, 6)
    reserve = j == 6
    ports = ()
    if moving:
        if not pinned:
            raise ValueError("redistribution requires pinned mode")
        j = 3
    if pinned and j in (3, 4) and (n != 4 or case.endswith("v") or not validate):
        raise ValueError("pinned cases require WAN_CHECK and four constant users")
    p = 10 if case[3] == "x" else int(case[3])
    if j == 4:
        if n != 4:
            raise ValueError("the automatic experiment requires four ordered downloads")
        at += 6
        # Preserve the same warm-up as the legacy ordered profile.
        wait(at - (6 if srv else 5))
        sp.run(["systemctl", "restart", "wanc73fauto.service"], check=True)
    split = False
    selected = [False] * 4
    alternate_samples = []
    spare = mask = 0
    k = names[j]
    cg = Path("/sys/fs/cgroup/system.slice/wanc73f" + k + ".service")

    def cpu(cg=cg):
        return int((cg / "cpu.stat").read_text().split()[1]) / 1e6

    start = at + 4
    end = start + dur
    counts = [0] * n
    errors = []
    latencies = []
    feedback = []
    rates = []
    measured = 0
    trace = []
    control = []
    mem = []
    pacer = None
    wait(at)
    if not srv:
        if j == 4:
            budget = None
            if os.getenv("WAN_AUTO_CAPS") == "1":
                budget = lane.LaneBudget(balanced=True)
                pacer = lane.Pacer(cg, peer, 35447)
            ctrl = switching.Switch(budget, all_echo=all_echo)
            switching.publish({"mode": "seven", "rate": 0})
        if j == 2:
            ctrl = adaptive.Adaptive(guard=os.getenv("WAN_GUARD") == "1")
            adaptive.publish("adaptive.rate", 0)
        if j == 3:
            if moving:
                from redistribute import Redistribute

                ctrl = Redistribute(reserve=reserve)
            else:
                ctrl = lane.LaneBudget(balanced=os.getenv("WAN_BALANCED") == "1")
            adaptive.publish("lanes.rate", 0)
            pacer = lane.Pacer(cg, peer, 35446)
        if p:
            loss(p)
        if j == 1:
            ctrl = ct.Hybrid()
            ct.publish(0)
    try:
        if srv:
            wait(at + 0.4)
            if pinned and j in (3, 4):
                pinlog = Path(k + ".log")
                pin_offset = pinlog.stat().st_size
            if j == 4:
                offset = Path("auto.log").stat().st_size
            if j == 3:
                # Reserve both echo lanes before the bulk scheduler can borrow one.
                for i in range(4):
                    spawn(echo, i)
                    time.sleep(0.025)
                time.sleep(0.25)
            order = list(range(1 if case.endswith("v") else n))
            if pinned and os.getenv("WAN_REORDER") == "1":
                if n != 4 or case.endswith("v"):
                    raise ValueError("reorder requires four constant users")
                order = [2, 3, 1, 0]
            for i in order:
                try:
                    spawn(stream, connect(typ, i), typ == 1, i, end)
                except (OSError, EOFError, ValueError) as e:
                    errors.append(repr(e))
                time.sleep(0.14)
            if pinned and j in (3, 4):
                from verify_switch import pinned_ports

                time.sleep(0.25)
                lines = pinlog.read_bytes()[pin_offset:].decode().splitlines()
                ports = pinned_ports(lines, j == 4, n)
                if j == 4:
                    spare = ports[5]
            elif j == 4 and n >= 3:
                time.sleep(0.25)
                lines = [
                    line.split()
                    for line in Path("auto.log")
                    .read_bytes()[offset:]
                    .decode()
                    .splitlines()
                    if line.startswith("LABMAP bulk")
                ]
                from verify_switch import bulk_ports

                spare = bulk_ports(lines)[5]
            for i in range(0 if j == 3 else 4):
                spawn(echo, i)
                time.sleep(0.025)
        if srv and case.endswith("v"):

            def burst(finish, errors=errors):
                wait(finish - 15)
                for idx in (1, 2, 3):
                    try:
                        spawn(stream, connect(0, idx), False, idx, finish)
                    except (OSError, EOFError, ValueError) as e:
                        errors.append(repr(e))
                    time.sleep(0.14)

            spawn(burst, start + 25)
        wait(start)
        before = cpu()
        over = time.process_time()
        children = os.times()
        prev = 0
        for x in range(dur * 2):
            wait(start + (x + 1) * 0.5)
            total = sum(counts)
            rate = round((total - prev) * 0.000016, 3)
            prev = total
            trace.append(rate)
            measured = rate
            mem.append(int((cg / "memory.current").read_text()))
            if not srv and j in (2, 3):
                u, lanes = adaptive.snapshot(35443 + j, 39111)
                if moving:
                    state = ctrl.step(time.monotonic(), u, lanes, feedback, ports)
                else:
                    state = ctrl.step(time.monotonic(), u, lanes, feedback)
                if pacer:
                    pacer.apply(state["limits"])
                    if ctrl.balanced:
                        adaptive.publish("lanes.rate", state["rate"])
                else:
                    adaptive.publish("adaptive.rate", state["rate"])
                control.append(state)
                feedback = []
                rates = []
            if not srv and j == 4:
                u, lanes = adaptive.snapshot(35447, 39111)
                state = ctrl.step(time.monotonic(), u, lanes, feedback, spare, mask)
                if pacer:
                    pacer.apply(state["limits"])
                switching.publish(state)
                split = state["mode"] == "six"
                control.append(state)
                feedback = []
                rates = []
            if not srv and j == 1:
                q = ct.queue_bytes(os.getpid(), 35444)[0]
                control.append(ctrl.step(feedback, q, rates[-1] if rates else 0, 0))
                feedback = []
                rates = []
        info = {
            "harness": (
                time.process_time()
                - over
                + os.times().children_user
                + os.times().children_system
                - children.children_user
                - children.children_system
            )
            / dur,
            "check": validate,
            "all_echo": all_echo,
            "id": case,
            "at": at,
            "mode": "reserve" if reserve else "redistribute" if moving else k,
            "cpu": round((cpu() - before) / dur, 4),
            "mib": round(max(mem) / 1048576, 2),
            "trace": trace,
            "mbps": round(total * 8e-6 / dur, 2),
            "users": counts.copy(),
            "errors": errors,
            "control": control,
        }
        wait(end + 0.45)
        if srv:
            if pinned:
                info["order"] = order
            if pinned and j in (3, 4):
                info["pins"] = ports
            info.update(
                alternate=alternate_samples,
                lat=latencies,
                p99=sorted(latencies)[math.ceil(0.99 * len(latencies)) - 1]
                if latencies
                else None,
            )
        elif p:
            info["drops"] = sp.check_output(
                ["nft", "list", "table", "inet", table], text=True
            )
        print(json.dumps(info), flush=True)
    finally:
        if not srv and p:
            sp.run(["nft", "delete", "table", "inet", table], check=True)
        if pacer:
            pacer.apply({})
            adaptive.publish("lanes.rate" if j == 3 else "auto.rate", 0)
    at = end + 2
