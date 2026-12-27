"""Real TLS/smux peers across control changes and data recovery."""
import asyncio as a
from contextlib import AsyncExitStack, asynccontextmanager
import json
from pathlib import Path
from statistics import median
import sys
import time

import lab


def status(role):
    path = lab.ROOT / (role + ".json")
    deadline = time.monotonic() + .1
    while True:
        try:
            return json.loads(path.read_text())
        except PermissionError:
            if sys.platform != "win32" or time.monotonic() >= deadline:
                raise
            # A concurrent snapshot replacement can briefly deny a Windows open.
            time.sleep(.01)


async def settled(generation, users, old=0, groups=0, current=2, after=None):
    states = []
    for _ in range(260):
        states = [status(role) for role in ("server", "client")]
        for s in states:
            if "carrier_limit" in s:
                assert s["carrier_limit"] == 6
                assert max(s["carriers"], s["carrier_slots_used"], s["carrier_slots_peak"]) <= 6
                assert s["fd_accept_errors"] == s["fd_pauses"] == 0
        if ((after is None or all(s["unix"] > t for s, t in zip(states, after, strict=True)))
                and states[1]["reconnects"] == generation - 1
                and all(s["carriers"] == current + old and s["connections"] == users
                        and s["streams"] == users for s in states)
                and all(s["current_carriers"] == current and s["retiring_carriers"] == old
                        and s["retiring_generations"] == groups
                        and s["carrier_slots_used"] == current + old
                        and s["reconnects"] == generation - 1
                        for s in states if "carrier_limit" in s)):
            print("generation", generation, "current", current, "retiring", old,
                  "groups", groups, "users", users, flush=True)
            return states
        await a.sleep(.05)
    raise AssertionError((generation, users, old, groups, current, states))


async def echo(pair, payload):
    reader, writer = pair
    try:
        writer.write(payload)
        await writer.drain()
        received = await a.wait_for(reader.readexactly(len(payload)), 4)
    except (ConnectionError, EOFError):
        return False
    assert received == payload
    return True


async def survivors(pairs, label):
    results = await a.gather(*(echo(pair, f"{label}-{i}".encode())
                               for i, pair in enumerate(pairs)))
    print(label, "survived", sum(results), "lost", len(results) - sum(results), flush=True)
    return sum(results)


class Route(lab.Route):
    def __init__(self):
        super().__init__()
        self.backends = set()
        self.accepted = 0

    @property
    def control(self):
        # A failed first dial can precede the live control connection.
        # Match the server's reported peer to the proxy's upstream socket.
        peer = status("server")["peer"]
        matches = [w for w, (host, port) in self.upstream.items()
                   if f"{host}:{port}" == peer and not w.is_closing()]
        assert len(matches) == 1, (peer, list(self.upstream.values()))
        return matches[0]

    def cut_control(self):
        self.control.close()

    async def backend(self, r, w):
        self.backends.add(w)
        self.accepted += 1
        try:
            await lab.echo(r, w)
        finally:
            self.backends.remove(w)


def start(role, **opts):
    if sys.platform != "linux":
        return lab.start(role, **opts)
    # Only the test children inherit the reduced soft limit.
    import resource
    old = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (128, old[1]))
        return lab.start(role, **opts)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, old)


@asynccontextmanager
async def peers(label, server_binary=lab.BIN, client_binary=lab.BIN, drain_seconds=None):
    print("PAIR", label, flush=True)
    route = Route()
    async with await a.start_server(route.backend, lab.HOST, lab.TARGET), \
               await a.start_server(route.accept, lab.HOST, lab.V4):
        server = start("server", sessions=2, pool=2, version="2", binary=server_binary, drain_seconds=drain_seconds)
        try:
            client = start("client", hub=f"{lab.HOST}:{lab.V4}", sessions=2, pool=2,
                           version="2", binary=client_binary, drain_seconds=drain_seconds)
            try:
                await lab.ready(label)
                route.base = await settled(1, 0)
                assert len(route.links) == 3
                yield route
                await lab.ready("fresh")
                await a.wait_for(lab.transfer(131073), 5)
            finally:
                await lab.stop(client)
        finally:
            await lab.stop(server)
        await lab.wait_for(lambda: not route.links and not route.backends)
        if sys.platform == "linux":
            for role, p in (("client", client), ("server", server)):
                s = status(role)
                assert p.returncode == 0 and s["state"] == "stopped"
                assert not Path(f"/proc/{p.pid}").exists()
                if "carrier_limit" in s:
                    assert s["carrier_slots_used"] == s["connections"] == s["carriers"] == 0
                    assert s["fd_accept_errors"] == 0


@asynccontextmanager
async def users(n):
    pairs = []
    try:
        for _ in range(n):
            pairs.append(await a.open_connection(lab.HOST, lab.USER))
        assert await survivors(pairs, "before") == n
        yield pairs
    finally:
        for _, writer in pairs:
            writer.close()


async def asymmetric_expiry(expiring):
    route = Route()
    roles = ("server", "client")
    async with AsyncExitStack() as stack:
        await stack.enter_async_context(await a.start_server(route.backend, lab.HOST, lab.TARGET))
        await stack.enter_async_context(await a.start_server(route.accept, lab.HOST, lab.V4))
        for role in roles:
            port = lab.HUB if role == "server" else lab.V4
            peer = start(role, hub=f"{lab.HOST}:{port}", sessions=1, per=1, limit=1,
                         control_resume=False, drain_idle_seconds=0,
                         drain_seconds=3 if role == expiring else 0)
            stack.push_async_callback(lab.stop, peer)
        await lab.wait_for(lambda: (lab.ROOT / "client.json").exists()
                           and status("client")["current_carriers"] == 1)
        async with users(1) as pairs:
            await lab.wait_for(lambda: status("server")["connections"] == 1)
            route.cut_control()
            await lab.wait_for(lambda: all(status(r)["retiring_carriers"] == 1
                                           and status(r)["current_carriers"] == 1 for r in roles))
            assert await echo(pairs[0], b"still draining")
            # Keep the user socket open. Its close must not be what frees the slot.
            async with a.timeout(7):
                await lab.wait_for(lambda: all(status(r)["connections"] == 0
                                               and status(r)["carrier_slots_used"] == 1 for r in roles))
            for role in roles:
                s = status(role)
                assert s["recovering_carriers"] == s["retiring_generations"] == 0
                assert s["resume_failures"] == s["carrier_resumes"] == 0
            await a.wait_for(lab.transfer(), 4)
            print("terminal drain released the only user slot", expiring, flush=True)


async def recovering_generation():
    async with peers("retiring socket recovery") as route:
        async with users(1) as pairs:
            await settled(1, 1)
            original = route.backends.copy()
            old = set(route.links) - {route.control}
            route.cut_control()
            await settled(2, 1, 1, 1)
            await lab.wait_for(lambda: len(old.intersection(route.links)) == 1)
            # Keep the new control and pool live while the only remaining
            # carrier of the previous generation waits for a new socket.
            route.open = False
            try:
                old.intersection(route.links).pop().transport.abort()
                roles = ("server", "client")
                await lab.wait_for(lambda: all(status(role)["recovering_carriers"] == 1
                                               for role in roles))
                for role in roles:
                    s = status(role)
                    assert s["carriers"] == s["current_carriers"] == 2
                    assert s["retiring_carriers"] == 0
                    assert s["streams"] == 1 and s["current_streams"] == 0
                    assert s["retiring_generations"] == 1, (role, s["retiring_generations"])
            finally:
                route.open = True
            await settled(2, 1, 1, 1)
            assert await survivors(pairs, "after data recovery") == 1
            assert route.backends == original
        await settled(2, 0)


async def consecutive():
    async with peers("A consecutive") as route, users(8) as pairs:
        await settled(1, 8)
        original = route.backends.copy()
        assert len(original) == 8
        control = route.control
        data = [w for w in route.links if w is not control]
        rounds = 0
        pumping = True

        async def pump():
            nonlocal rounds
            while pumping:
                assert all(await a.gather(*(echo(p, f"{i}-{rounds}".encode() * 128)
                                            for i, p in enumerate(pairs))))
                rounds += 1
                await a.sleep(.02)

        task = a.create_task(pump())
        try:
            await lab.wait_for(lambda: rounds > 0)
            began = time.monotonic()
            for gen in range(2, 5):
                before = rounds
                accepted = route.accepted
                route.cut_control()
                await settled(gen, 8, 2, 1)
                await a.wait_for(lab.transfer(32768), 5)
                await lab.wait_for(lambda: route.backends == original)
                assert route.accepted == accepted + 1
                assert route.links[:2] == data and len(route.links) == 5
                assert rounds > before and time.monotonic() - began < 60
                print("cut", gen - 1, "8/8 intact", rounds, "rounds", flush=True)
        finally:
            # Finish the in-flight echo before another reader uses the streams.
            pumping = False
            await task
        assert await survivors(pairs, "after three cuts") == 8


async def overlap():
    async with peers("B independent drains") as route:
        async with users(1) as first:
            await settled(1, 1)
            route.cut_control()
            await settled(2, 1, 1, 1)
            async with users(1) as second:
                await settled(2, 2, 1, 1)
                route.cut_control()
                await settled(3, 2, 2, 2)
                async with users(1) as third:
                    await settled(3, 3, 2, 2)
                    assert await survivors(first + second + third, "three generations") == 3
            await settled(3, 1, 1, 1)
            assert await survivors(first, "oldest") == 1
        await settled(3, 0)

    async with peers("B full budget") as route:
        async with users(2) as first:
            await settled(1, 2)
            route.cut_control()
            await settled(2, 2, 2, 1)
            async with users(2) as second:
                await settled(2, 4, 2, 1)
                route.cut_control()
                states = await settled(3, 4, 4, 2)
                assert all(s["pressure_retirements"] == 0 for s in states)
                assert await survivors(first, "oldest") == 2
                assert await survivors(second, "newer") == 2
                await a.wait_for(lab.transfer(), 5)
                async with users(2) as third:
                    await settled(3, 6, 4, 2)
                    route.cut_control()
                    await settled(4, 6, 6, 3, current=0)
                    assert await survivors(first + second + third, "at hard cap") == 6
                    pending = a.create_task(lab.transfer(64))
                    await a.sleep(.5)
                    assert not pending.done()
                await a.wait_for(pending, 8)
                await settled(4, 4, 4, 2)
                assert await survivors(first + second, "refilled") == 4
        await settled(4, 0)


def sample(states):
    values = []
    for s in states:
        assert s["pressure_retirements"] == 0
        if sys.platform == "linux":
            fd = len(list(Path(f"/proc/{s['pid']}/fd").iterdir()))
            assert fd < s["fd_current_limit"] == s["fd_soft_limit"] == 128
            values.append((fd, s["runtime_tasks"], s["rss_kib"], s["carrier_slots_peak"]))
    print("server/client FD tasks RSS_KiB peak_slots", values, flush=True)
    return values


async def churn(profile=False):
    async with peers("C churn") as route:
        history = [sample(route.base)]
        heap = []
        for gen in range(2, 7):
            async with users(8) as pairs:
                sample(await settled(gen - 1, 8))
                route.cut_control()
                sample(await settled(gen, 8, 2, 1))
                assert await survivors(pairs, "churn") == 8
                await a.wait_for(lab.transfer(), 5)
            idle = await settled(gen, 0)
            history.append(sample(idle))
            if profile:
                # The pool places these overlapping streams on the two idle
                # carriers. Exercise both receive buffers before comparing heap.
                async with users(2):
                    await settled(gen, 2)
                idle = await settled(gen, 0)
                # The first idle snapshot can still include a transient buffer
                # while a retired task finishes. Read three distinct snapshots
                # so a single in-flight allocation cannot set the idle baseline.
                readings = []
                for _ in range(3):
                    idle = await settled(gen, 0, after=[s["unix"] for s in idle])
                    readings.append([s["live_heap_bytes"] for s in idle])
                heap.append([median(peer) for peer in zip(*readings, strict=True)])
                print("server/client idle live heap bytes", heap[-1], readings, flush=True)
        for live in zip(*heap):
            assert max(live) - min(live) < 65536, live
            assert not all(x < y for x, y in zip(live, live[1:])), live
        for peer in zip(*history):
            fd, tasks, rss, peak = zip(*peer)
            assert max(peak) == 4
            assert max(fd) <= fd[0] + 1 and max(tasks) <= tasks[0] + 1
            # Keep the RSS budget across equal idle loads. Use the profiled
            # live heap samples above to check for cumulative allocations.
            assert max(rss) - min(rss) < 16384, rss


async def open_drain():
    async with peers("open drain") as route:
        async with users(1) as pairs:
            await settled(1, 1)
            route.cut_control()
            states = await settled(2, 1, 1, 1)
            assert all(s["drain_seconds"] == 0 for s in states)
            assert await echo(pairs[0], b"kept after retirement")
        await settled(2, 0)


async def expiry():
    async with peers("D expiry and shutdown", drain_seconds=60) as route:
        baseline = sample(route.base)
        async with users(1) as pairs:
            await settled(1, 1)
            began = time.monotonic()
            route.cut_control()
            await settled(2, 1, 1, 1)
            replaced = False
            while await echo(pairs[0], b"still active"):
                assert time.monotonic() - began < 65
                if not replaced and time.monotonic() - began >= 10:
                    route.cut_control()
                    await settled(3, 1, 1, 1)
                    replaced = True
                await a.sleep(.1)
            elapsed = time.monotonic() - began
            print("expired after", round(elapsed, 3), flush=True)
            assert replaced and 59 <= elapsed <= 65
        for base, now in zip(baseline, sample(await settled(3, 0))):
            assert now[0] <= base[0] + 1 and now[1] <= base[1] + 1
        # Leave live users from two retiring epochs through SIGTERM.
        first = await a.open_connection(lab.HOST, lab.USER)
        assert await echo(first, b"one")
        route.cut_control()
        await settled(4, 1, 1, 1)
        second = await a.open_connection(lab.HOST, lab.USER)
        assert await echo(second, b"two")
        route.cut_control()
        await settled(5, 2, 2, 2)
        assert await survivors([first, second], "before shutdown") == 2
    for pair in (first, second):
        assert not await echo(pair, b"closed")
        pair[1].close()


async def main():
    for role in ("client", "server"):
        await asymmetric_expiry(role)
    await recovering_generation()
    await consecutive()
    await overlap()
    await churn()
    await open_drain()
    await expiry()
    for previous in sys.argv[1:]:
        for server, client in ((previous, lab.BIN), (lab.BIN, previous), (previous, previous)):
            async with peers(f"E server={server} client={client}", server, client) as route:
                async with users(8) as pairs:
                    await settled(1, 8)
                    route.cut_control()
                    await settled(2, 0)
                    assert await survivors(pairs, "legacy cut") == 0


if __name__ == "__main__":
    if sys.argv[1:] == ["--heap-churn"]:
        a.run(a.wait_for(churn(profile=True), 90))
    else:
        a.run(a.wait_for(main(), 260))
