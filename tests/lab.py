"""Linux loopback lab. Use only in an isolated CI runner."""
import asyncio as a
import contextlib
import json
import os
import secrets
import statistics
import subprocess
import sys
import time
from pathlib import Path

BIN = "target/release/wssmux"
BASE = os.getenv("BASELINE")
ROOT = Path("fixtures/pki")
NOW = time.monotonic
HOST = "127.0.0.1"
HUB, USER, TARGET = 33180, 33181, 33182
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


def start(role, legacy=False, hub="127.0.0.1:33180", backups=(), health=False):
    cfg = ROOT / (role + ".toml")
    status = ROOT / (role + ".json")
    status.unlink(missing_ok=True)
    env = dict(W7_HUB=hub, W7_TOKEN=TOKEN, W7_NAME="test.local", W7_LIMIT="16384",
               W7_PER="1024", W7_SESSIONS="16", W7_DIAL="3")
    opts = dict(role=role, hub=hub, token_file=str(KEY), limit=16384,
                per=1024, sessions=16, dial=3, status_file=str(status))
    if role == "server":
        rule = f"{HOST}:{USER}={TARGET_ADDR}"
        env.update(W7_CERT=str(ROOT/"valid.der"), W7_KEY=str(ROOT/"valid-key.der"), W7_MAP=rule)
        opts.update(cert=env["W7_CERT"], key=env["W7_KEY"], map=[rule])
    else:
        env.update(W7_CA=str(ROOT/"root.der"), W7_ALLOW=TARGET_ADDR)
        opts.update(ca=env["W7_CA"], allow=[TARGET_ADDR], backups=backups,
                    name="test.local", health=health, interval=1, probe_timeout=1)
    if legacy:
        return subprocess.Popen([BASE, role], env={**os.environ, **env})
    cfg.write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in opts.items()))
    subprocess.run([BIN, "check", "--config", cfg], check=True)
    return subprocess.Popen([BIN, role, "--config", cfg])


async def stop(p):
    assert p.poll() is None, p.returncode
    p.terminate()
    rc = await a.to_thread(p.wait, 15)
    assert rc in (0, -15), rc


async def transfer(n=1024):
    r, w = await a.open_connection(HOST, USER)
    try:
        data = os.urandom(n)
        w.write(data)
        await w.drain()
        w.write_eof()
        assert await r.readexactly(n) == data
        assert await r.read(1) == b""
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

    async def accept(self, r, w):
        if not self.open:
            w.close()
            return
        self.links.append(w)
        try:
            rr, ww = await a.open_connection(HOST, HUB)
            async def pipe(src, dst):
                while data := await src.read(65536):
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
    return json.loads((ROOT/"client.json").read_text())


async def faults():
    primary, spare = Route(), Route()
    v4, v6 = "127.0.0.1:33183", "[::1]:33184"
    async with await a.start_server(primary.accept, HOST, 33183), \
               await a.start_server(spare.accept, "::1", 33184):
        server = start("server")
        try:
            await a.sleep(.25)
            client = start("client", False, v4, ["127.0.0.1:33185", v6])
            try:
                await ready("primary")
                await wait_for(lambda: len(primary.links) >= 2)
                primary.open = False
                for w in primary.links[1:]:
                    w.close()
                await wait_for(lambda: len(spare.links) >= 1)
                await ready("data-only")
                assert len(primary.links) == 1
                primary.cut()
                await wait_for(lambda: status()["peer"] == v6)
                await ready("control-v4-v6")
                spare.cut()
                await a.sleep(1)
                primary.open = True
                await wait_for(lambda: status()["peer"] == v4)
                await ready("control-v6-v4")
                assert status()["reconnects"] >= 2
            finally:
                await stop(client)
            spare.open = True
            primary.delay = .035
            client = start("client", False, v4, [v6], True)
            try:
                await ready("health")
                r,w = await a.open_connection(HOST, USER)
                w.write(b"before")
                assert await r.readexactly(6) == b"before"
                await wait_for(lambda: status()["preferred"] == v6)
                assert status()["peer"] == v4
                w.write(b"after")
                assert await r.readexactly(5) == b"after"
                w.close()
                spare.cut()
                await wait_for(lambda: status()["preferred"] == v4)
                print("HEALTH",status(),flush=True)
            finally:
                await stop(client)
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
        assert await r.readexactly(1) == b"x"
        return r,w,NOW()-then
    links = await a.gather(*(connect() for _ in range(count)))
    setup = NOW()-start_time
    rounds = max(4, 4096//count)
    payload = os.urandom(16384)
    times = []
    async def job(r,w,_):
        for i in range(rounds):
            then = NOW()
            w.write(payload)
            assert await r.readexactly(len(payload)) == payload
            times.append((NOW()-then)*1000)
    before = stats()
    then = NOW()
    await a.gather(*(job(*link) for link in links))
    elapsed = NOW()-then
    cpu,rss,fds,threads = stats()
    times.sort()
    print("BENCH",json.dumps(dict(pair=label,n=count,setup_s=round(setup,3),
        setup_p95_ms=round(sorted(t for r,w,t in links)[int(.95*count)]*1000,3),
        mbps=round(len(payload)*len(times)*8/elapsed/1e6,2),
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
                    assert await r.readexactly(5)==b"start"
                    for _ in range(int(os.getenv("SOAK","65"))):
                        await a.sleep(1)
                        await transfer(65536)
                    w.write(b"end")
                    assert await r.readexactly(3)==b"end"
                    w.close()
                    print("SOAK",status(),flush=True)
            finally:
                await stop(client)
        finally:
            await stop(server)


async def main():
    async with await a.start_server(echo,HOST,TARGET):
        await a.wait_for(pairs() if BASE else faults(), 3600)

a.run(main())
