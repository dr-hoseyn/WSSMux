"""Linux loopback lab. Use only in an isolated CI runner."""
import asyncio as a
import signal
import hashlib
import json
import os
import secrets
import statistics
import subprocess
import sys
import socket
from contextlib import ExitStack
import time
from pathlib import Path

BIN = os.getenv("WSSMUX_BIN", "target/release/wssmux")
BASE = os.getenv("BASELINE")
ROOT = Path("fixtures/lab-pki")
NOW = time.monotonic
HOST = "127.0.0.1"
# Avoid collisions with sockets left in TIME_WAIT by the Rust tests.
# Select a free block below the usual Linux ephemeral range.
def reserve_range():
    for _ in range(32):
        base = 20000 + secrets.randbelow(10000)
        with ExitStack() as stack:
            try:
                for i in range(8):
                    ipv6 = i == 4
                    sock = stack.enter_context(socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET))
                    sock.bind(("::1" if ipv6 else HOST, base + i))
                return range(base, base + 8)
            except OSError:
                continue
    raise RuntimeError("no free loopback ports for the lab")


HUB, USER, TARGET, V4, V6, DEAD, FIRST, SECOND = reserve_range()
TOKEN = secrets.token_hex(32)
KEY = ROOT / "token"
KEY.write_text(TOKEN)
KEY.chmod(0o600)
TARGET_ADDR = f"{HOST}:{TARGET}"


async def echo(r, w):
    try:
        while data := await r.read(65536):
            w.write(data)
            await w.drain()
    except ConnectionError:
        pass
    finally:
        w.close()


def start(role, legacy=False, hub=f"{HOST}:{HUB}", backups=(), health=False, workers=2, interval=1,
          version="auto", sessions=16, pool=1, limit=16384, binary=None, per=1024, stripe_adaptive=False,
          load_aware=False, stripe_upload=False, probe_payload=None, stripe_first=False,
          spread_routes=None, control_resume=None, control_silence=None, dial=3, probe_timeout=1, drain_seconds=None,
          drain_idle_seconds=None, queue_per_map=None, target=None, protocol="wssmux",
          shutdown_drain_seconds=None,
          users_per_ip=None, users_per_map=None, backend_rate=None, instance=None, half=None,
          listen=None, map_sources=None, extra_maps=(), process_env=None, lossy_wan=False,
          proxy=False, extra_allow=(), adaptive_scheduler=False, adaptive_pacing=False,
          metrics_bind=None, manual_tuning=True):
    binary = binary or BIN
    target = target or TARGET_ADDR
    cfg = ROOT / ((instance or role) + ".toml")
    status = ROOT / ((instance or role) + ".json")
    status.unlink(missing_ok=True)
    env = dict(W7_HUB=hub, W7_TOKEN=TOKEN, W7_NAME="test.local", W7_LIMIT="16384",
               W7_PER="1024", W7_SESSIONS="16", W7_DIAL="3")
    env["W7_WORKERS"]=str(workers)
    opts = dict(role=role, version=version, workers=workers, hub=hub, token_file=str(KEY), limit=limit,
                per=per, sessions=sessions, dial=dial, status_file=str(status))
    # These scenarios specify carrier counts and protocol versions explicitly.
    if binary == BIN and manual_tuning:
        opts["manual_tuning"] = True
    if lossy_wan:
        opts["lossy_wan"] = True
    if metrics_bind is not None:
        opts["metrics_bind"] = metrics_bind
    if backend_rate is not None:
        opts["backend_rate"] = backend_rate
    if half is not None:
        opts["half"] = half
    if drain_seconds is not None:
        opts["drain_seconds"] = drain_seconds
    if drain_idle_seconds is not None:
        opts["drain_idle_seconds"] = drain_idle_seconds
    if shutdown_drain_seconds is not None:
        opts["shutdown_drain_seconds"] = shutdown_drain_seconds
    if users_per_ip is not None:
        opts["users_per_ip"] = users_per_ip
    if users_per_map is not None:
        opts["users_per_map"] = users_per_map
    if queue_per_map is not None:
        opts["queue_per_map"] = queue_per_map
    if spread_routes is not None:
        opts["spread_routes"] = spread_routes
    if control_resume is not None:
        opts["control_resume"] = control_resume
    if control_silence is not None:
        opts["control_silence"] = control_silence
    if os.getenv("WSSMUX_STRIPE") == "1":
        opts["stripe"] = True
    if stripe_first:
        opts["stripe_first"] = True
    if stripe_upload:
        opts["stripe_upload"] = True
    if probe_payload is not None:
        opts["probe_payload"] = probe_payload
    if adaptive_scheduler:
        opts["adaptive_scheduler"] = True
    if adaptive_pacing:
        opts["adaptive_pacing"] = True
    if load_aware:
        opts["load_aware"] = True
    if stripe_adaptive:
        opts["stripe_adaptive"] = True
    if role == "server":
        if proxy:
            opts["proxy"] = True
        listen = listen or f"{HOST}:{USER}"
        rule = f"{listen}={target}"
        env.update(W7_CERT=str(ROOT/"valid.der"), W7_KEY=str(ROOT/"valid-key.der"), W7_MAP=rule)
        opts.update(cert=env["W7_CERT"], key=env["W7_KEY"], map=[rule, *extra_maps])
        if map_sources is not None:
            opts["map_sources"] = map_sources
    else:
        env.update(W7_CA=str(ROOT/"root.der"), W7_ALLOW=target)
        opts.update(pool=pool, ca=env["W7_CA"], allow=[target, *extra_allow], backups=backups,
                    name="test.local", interval=interval, probe_timeout=probe_timeout,
                    leaf_sha256=hashlib.sha256((ROOT/"valid.der").read_bytes()).hexdigest())
    if protocol == "wsmux":
        for key in ("ca", "leaf_sha256", "cert", "key"):
            opts.pop(key, None)
        opts["protocol"] = protocol
    if role == "client" and health is not None:
        opts["health"] = health
    if legacy:
        return subprocess.Popen([BASE, role], env={**os.environ, **env})

    def write_config():
        cfg.write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in opts.items()))

    write_config()
    check = [binary, "check", "--config", cfg]
    result = subprocess.run(check, stderr=subprocess.PIPE, text=True)
    # Older comparison builds already use the explicit tuning settings.
    # Retry only when the parser specifically rejects the opt-out key.
    if (result.returncode and "manual_tuning" in opts
            and "unknown field `manual_tuning`" in result.stderr):
        del opts["manual_tuning"]
        write_config()
        subprocess.run(check, check=True)
    else:
        sys.stderr.write(result.stderr)
        result.check_returncode()
    return subprocess.Popen([binary, role, "--config", cfg], env=process_env)


async def stop(p):
    if p.poll() is not None:
        raise AssertionError(f"peer exited before shutdown: {p.returncode}")
    p.terminate()
    rc = await a.to_thread(p.wait, 15)
    if rc not in ((0, 1) if os.name == 'nt' else (0, -15)):
        raise AssertionError(f"unexpected peer exit code: {rc}")


async def expect_echo(reader, expected):
    # Keep the read and comparison active even under python -O.
    if await reader.readexactly(len(expected)) != expected:
        raise AssertionError("incorrect echo payload")


async def transfer(n=1024):
    r, w = await a.open_connection(HOST, USER)
    try:
        data = os.urandom(n)
        w.write(data)
        await w.drain()
        w.write_eof()
        await expect_echo(r, data)
        if await r.read(1):
            raise AssertionError("extra data after echo")
    finally:
        w.close()


async def ready(label):
    start_time = NOW()
    while NOW() - start_time < 25:
        try:
            await a.wait_for(transfer(32768), 3)
            print("RECOVERY", label, round(NOW()-start_time, 4), flush=True)
            return
        except (OSError, EOFError):
            await a.sleep(.08)
    raise RuntimeError(label)


class Route:
    def __init__(self):
        self.open = True
        self.delay = 0
        self.links = []
        self.upstream = {}
        self.silent = False
        self.upload_rate = 0
        self.propagation = None

    async def accept(self, r, w):
        if not self.open:
            w.close()
            return
        self.links.append(w)
        try:
            rr, ww = await a.open_connection(HOST, HUB)
            self.upstream[w] = ww.get_extra_info("sockname")
            async def pipe(src, dst):
                if self.propagation is not None:
                    # Preserve TCP order even when several chunks are due in
                    # the same timer tick. Delay propagation, not throughput.
                    queue = a.Queue(maxsize=32)

                    async def copy():
                        while True:
                            data = await src.read(65536)
                            await queue.put((NOW() + self.propagation, data))
                            if not data:
                                return

                    async def deliver():
                        while True:
                            due, data = await queue.get()
                            await a.sleep(max(0, due - NOW()))
                            if not data:
                                return
                            dst.write(data)
                            await dst.drain()

                    try:
                        async with a.TaskGroup() as group:
                            group.create_task(copy())
                            group.create_task(deliver())
                    except* ConnectionResetError:
                        # A retired socket can reset while asyncio cancels
                        # both delay tasks. End this pipe like a closed peer.
                        pass
                    return
                while data := await src.read(4096 if self.upload_rate and src is r else 65536):
                    if self.upload_rate and src is r:
                        await a.sleep(len(data) / self.upload_rate)
                    if self.silent:
                        continue
                    if self.delay:
                        await a.sleep(self.delay)
                    dst.write(data)
                    await dst.drain()
            tasks = [a.create_task(pipe(r, ww)), a.create_task(pipe(rr, w))]
            await a.wait(tasks, return_when=a.FIRST_COMPLETED)
            for task in tasks:
                task.cancel()
            await a.gather(*tasks, return_exceptions=True)
            ww.close()
        finally:
            w.close()
            self.upstream.pop(w, None)
            self.links.remove(w)

    def cut(self):
        self.open = False
        for w in self.links[:]:
            w.close()


async def wait_for(pred):
    for _ in range(250):
        if pred():
            return
        await a.sleep(.08)
    raise AssertionError("condition timed out")


def status():
    # Windows can deny a reader for an instant during atomic replacement.
    # Retry only sharing errors and never return a cached snapshot.
    for attempt in range(5):
        try:
            return json.loads((ROOT / "client.json").read_text())
        except PermissionError:
            if os.name != "nt" or attempt == 4:
                raise
            time.sleep(0.01)


async def probe_rejections(original):
    bad = ROOT/"bad-token"
    bad.write_text(secrets.token_hex(32))
    bad.chmod(0o600)
    pin = hashlib.sha256((ROOT/"valid.der").read_bytes()).hexdigest()
    for before, after in [(json.dumps(str(KEY)), json.dumps(str(bad))), (pin, "00"*32),
                          ("test.local","wrong.local"), ("root.der","wrong.der")]:
        cfg = ROOT/"negative.toml"
        if before not in original:
            raise AssertionError("missing probe test setting")
        cfg.write_text(original.replace(before,after))
        probe = await a.create_subprocess_exec(BIN,"probe","--config",str(cfg),
            stdout=a.subprocess.PIPE,stderr=a.subprocess.PIPE)
        out,err = await probe.communicate()
        if not probe.returncode or TOKEN.encode() in out+err:
            raise AssertionError("negative probe succeeded or logged the token")
        if before == pin:
            if b"pin_mismatch" not in out+err:
                raise AssertionError("missing pin mismatch diagnostic")
            if pin.encode() in out+err or after.encode() in out+err:
                raise AssertionError("probe logged a certificate pin")


async def rejection_tests(client):
    path = ROOT/"client.toml"
    original = path.read_text()
    await probe_rejections(original)
    path.write_text(original + "streak = 4\n")
    client.send_signal(signal.SIGHUP)
    await wait_for(lambda: status()["policy"]["streak"] == 4)
    path.write_text(original + "streak = 0\n")
    client.send_signal(signal.SIGHUP)
    await a.sleep(1.2)
    if status()["policy"]["streak"] != 4:
        raise AssertionError("invalid reload changed the active policy")
    await wait_for(lambda: status()["reload_rejected"] >= 1 and status()["reload_ok"] >= 1)
    path.write_text(original)
    print("NEGATIVE token pin name root and reload passed")


async def faults():
    primary, spare = Route(), Route()
    v4, v6 = f"{HOST}:{V4}", f"[::1]:{V6}"
    async with await a.start_server(primary.accept, HOST, V4), \
               await a.start_server(spare.accept, "::1", V6):
        server = start("server")
        try:
            await a.sleep(.25)
            client = start("client", False, v4, [f"{HOST}:{DEAD}", v6])
            try:
                await ready("primary")
                await wait_for(lambda: len(primary.links) >= 2)
                await rejection_tests(client)
                await a.sleep(.2)
                began = NOW()
                primary.open = False
                for w in primary.links[1:]:
                    w.close()
                await wait_for(lambda: len(spare.links) >= 1)
                await ready("data-only")
                print("DATA_RECOVERY_S",NOW()-began)
                if len(primary.links) != 1:
                    raise AssertionError("expected only the primary control link")
                began = NOW()
                primary.cut()
                await wait_for(lambda: status()["peer"] == v6)
                await ready("control-v4-v6")
                print("CONTROL_RECOVERY_UPPER_S",NOW()-began)
                began = NOW()
                spare.cut()
                await a.sleep(1)
                primary.open = True
                await wait_for(lambda: status()["peer"] == v4)
                await ready("control-v6-v4")
                print("SIMULTANEOUS_RECOVERY_UPPER_S",NOW()-began)
                if status()["reconnects"] < 2:
                    raise AssertionError("missing reconnects after failover")
            finally:
                await stop(client)
            spare.open = True
            primary.delay = .035
            client = start("client", False, v4, [v6], True)
            try:
                await ready("health")
                idle_start = NOW()
                idle_cpu = sample(client)[0]
                r,w = await a.open_connection(HOST, USER)
                w.write(b"before")
                await expect_echo(r, b"before")
                await wait_for(lambda: status()["preferred"] == v6)
                if status()["peer"] != v4:
                    raise AssertionError("health check replaced the active peer")
                w.write(b"after")
                await expect_echo(r, b"after")
                w.close()
                spare.cut()
                await wait_for(lambda: status()["preferred"] == v4)
                print("HEALTH",status(),flush=True)
                print("HEALTH_CLIENT_CPU_S",sample(client)[0]-idle_cpu,"ELAPSED",NOW()-idle_start)
            finally:
                await stop(client)
            # Stop forwarding bytes without closing TCP. Observe the first
            # backup dial separately from the verified application echo.
            if os.getenv("SILENT"):
                primary.delay = 0
                spare.open = True
                client = start("client", False, v4, [v6])
                try:
                    await ready("before-silence")
                    await a.sleep(.5)
                    began = NOW()
                    primary.silent = True
                    await wait_for(lambda: len(spare.links) >= 1)
                    print("SILENT_FIRST_BACKUP_S",NOW()-began)
                    await ready("after-silence")
                    print("SILENT_RECOVERY_S",NOW()-began)
                    await wait_for(lambda: status()["peer"] == v6)
                finally:
                    await stop(client)
                    primary.silent = False
            primary.cut()
            spare.open = True
            client = start("client", False, v4, [v6])
            try:
                await ready("cold-backup")
                await wait_for(lambda: status()["peer"] == v6)
            finally:
                await stop(client)
        finally:
            await stop(server)


def sample(p):
    d = Path(f"/proc/{p.pid}")
    fields = (d/"stat").read_text().split()
    rss = int((d/"statm").read_text().split()[1])*os.sysconf("SC_PAGE_SIZE")
    return ((int(fields[13])+int(fields[14]))/os.sysconf("SC_CLK_TCK"),rss,
            len(list((d/"fd").iterdir())),len(list((d/"task").iterdir())))


async def bench(label, pair, count):
    def stats():
        return [sum(col) for col in zip(*map(sample,pair))]
    start_time = NOW()
    async def connect():
        then = NOW()
        r,w = await a.open_connection(HOST, USER)
        w.write(b"x")
        await expect_echo(r, b"x")
        return r,w,NOW()-then
    links = []
    for i in range(0,count,1024):
        links.extend(await a.gather(*(connect() for _ in range(min(count-i,1024)))))
    setup = NOW()-start_time
    idle=stats()[1]
    rounds = max(4, 4096//count)
    payload = os.urandom(16384)
    times = []
    async def job(r,w,_):
        for i in range(rounds):
            then = NOW()
            w.write(payload)
            await expect_echo(r, payload)
            times.append((NOW()-then)*1000)
    before = stats()
    then = NOW()
    await a.gather(*(job(*link) for link in links))
    elapsed = NOW()-then
    cpu,rss,fds,threads = stats()
    times.sort()
    print("BENCH",json.dumps(dict(pair=label,n=count,setup_s=round(setup,3),
        setup_p95_ms=round(sorted(t for r,w,t in links)[int(.95*count)]*1000,3),
        idle_mib=round(idle/1048576,2),mbps=round(len(payload)*len(times)*8/elapsed/1e6,2),
        p50_ms=round(statistics.median(times),3),p95_ms=round(times[int(.95*len(times))],3),
        p99_ms=round(times[int(.99*len(times))],3),cpu_s=round(cpu-before[0],3),
        rss_mib=round(rss/1048576,2),fds=fds,threads=threads)),flush=True)
    for r,w,_ in links:
        w.close()
    await a.sleep(.5)


async def pairs():
    for old_s,old_c in [(False,True),(True,False),(True,True),(False,False)]:
        label = ("old" if old_s else "new")+"-"+("old" if old_c else "new")
        server = start("server",old_s)
        try:
            await a.sleep(.25)
            client = start("client",old_c)
            try:
                await ready(label)
                if old_s == old_c:
                    for n in map(int,os.getenv("LEVELS","1,100,1024").split(",")):
                        await a.wait_for(bench(label,[server,client],n),120)
                    for _ in range(10):
                        await a.gather(*(transfer() for i in range(50)))
                    print("CHURN",label,500,flush=True)
                if not old_s and not old_c:
                    r,w = await a.open_connection(HOST,USER)
                    w.write(b"start")
                    await expect_echo(r, b"start")
                    for _ in range(int(os.getenv("SOAK","65"))):
                        await a.sleep(1)
                        await transfer(65536)
                    w.write(b"end")
                    await expect_echo(r, b"end")
                    w.close()
                    print("SOAK",status(),flush=True)
            finally:
                await stop(client)
        finally:
            await stop(server)


async def allocation_run():
    server = start("server")
    try:
        await a.sleep(.25)
        client = start("client")
        try:
            await ready("allocations")
            await a.sleep(1.2)
            def allocated():
                return sum(json.loads((ROOT/(role+".json")).read_text())["allocations"]
                           for role in ["client", "server"])
            before = allocated()
            for _ in range(10):
                await a.gather(*(transfer(16384) for _ in range(100)))
            await a.sleep(1.2)
            print("ALLOCATIONS_1000",allocated()-before)
        finally:
            await stop(client)
    finally:
        await stop(server)


async def paired_routes():
    # Four addresses in a three-second budget trigger staggered pairs.
    async def stalled(reader, writer):
        try:
            await reader.read()
        except ConnectionError:
            pass
        finally:
            writer.close()

    async with await a.start_server(stalled, HOST, V4):
        server = start("server")
        try:
            await wait_for(lambda: (ROOT / "server.json").exists())
            client = start("client", hub=f"{HOST}:{V4}",
                           backups=[f"{HOST}:{port}" for port in (HUB, DEAD, SECOND)],
                           health=None)
            try:
                def sampled(expected):
                    if not (ROOT / "client.json").exists():
                        return False
                    state = status()
                    if not state["carriers"] or not state["health"]:
                        return False
                    sample = state["health"][1]["sample"]
                    return (sample["reachable"] and sample["probe_transfer_ms"] is not None
                            and sample["probe_transfer_fresh"] == expected)

                for expected in (True, False):
                    await wait_for(lambda: sampled(expected))
                    await a.wait_for(transfer(32768), 5)
                print("Verified stalled TLS fallback and payload cadence", flush=True)
            finally:
                await stop(client)
        finally:
            await stop(server)


async def slow_first_route():
    # 1.8 s exceeds half of dial=3 but fits after the other route refuses.
    # Delay each TCP connection once, including the first data carrier.
    route = Route()
    async def delayed(reader, writer):
        await a.sleep(1.8)
        if reader.at_eof():
            writer.close()
            return
        await route.accept(reader, writer)

    async def reject(_, writer):
        writer.close()

    async with await a.start_server(delayed, HOST, V4), await a.start_server(reject, HOST, DEAD):
        server = start("server")
        try:
            await wait_for(lambda: (ROOT / "server.json").exists())
            client = start("client", hub=f"{HOST}:{V4}", backups=[f"{HOST}:{DEAD}"])
            try:
                await wait_for(lambda: (ROOT / "client.json").exists() and status()["carriers"] > 0)
                await a.wait_for(transfer(32768), 5)
                print("Rotated failed control and data rounds", flush=True)
            finally:
                await stop(client)
        finally:
            await stop(server)


async def main():
    async with await a.start_server(echo,HOST,TARGET):
        if os.getenv("WSSMUX_SLOW_FIRST"):
            await paired_routes()
            await slow_first_route()
        elif os.getenv("PROFILE"):
            await a.wait_for(allocation_run(), 120)
        else:
            await a.wait_for(pairs() if BASE else faults(), 600 + int(os.getenv("SOAK","65")))

if __name__ == "__main__":
    a.run(main())
