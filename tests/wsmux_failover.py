"""Run from the WSSMux checkout with Python 3.11+ after cargo build --locked.
Set WSSMUX_BIN for a different build. All traffic stays on loopback.
"""

import argparse
import asyncio as a
import os
import shutil
import sys
import tempfile
import time
from contextlib import AsyncExitStack
from pathlib import Path


async def trial(
    lab,
    interval,
    probe_timeout,
    phase,
    users=1,
    *,
    warmup=0,
    gap_ms=320,
    brief_downlink=False,
    release_on_probe=False,
    late_spare=False,
    late_primary=False,
    delay_ms=None,
    previous=None,
    control_hold=0,
    pool_stall=False,
):
    probe_reply = a.Event()
    delay_dial = 1 if late_primary else 2 if late_spare else 0
    post_fault_dials = 0
    spare_held = False
    brief_downlink = brief_downlink or release_on_probe
    late_ping = phase == "late_ping"
    downlink = phase == "downlink"
    ping_waiting = a.Event()
    release_ping = a.Event()

    class Route(lab.Route):
        reject = False

        async def accept(self, r, w):
            if self.reject:
                upstream, out = await a.open_connection(lab.HOST, lab.HUB)
                out.write(await r.readuntil(b"\r\n\r\n"))
                await out.drain()
                w.write(await upstream.readuntil(b"\r\n\r\n"))
                await w.drain()
                line = await r.readline()
                out.close()
                if not line.startswith(b"GET /probe "):
                    w.close()
                    raise AssertionError("unexpected new connection")
                self.reject = False
                print("dropped one probe", flush=True)
                w.close()
                return
            await super().accept(r, w)

    primary, backup = Route(), lab.Route()
    if delay_ms is not None:
        primary.propagation = 0
    brief = phase in ("brief", "single_brief")
    temporary = brief or phase == "pause"
    partial = temporary or phase == "partial"
    isolated = partial or phase in (
        "isolated",
        "asymmetric",
        "slow_backup",
        "single_lane",
        "late_ping",
        "downlink",
    )
    if isolated:
        backup.delay = 0.01
    frozen = None
    busy = {}

    truncated = False

    class PartialWriter:
        def __init__(self, sink, source):
            self.tail = None
            self.sink = sink
            self.source = source

        def __getattr__(self, name):
            return getattr(self.sink, name)

        def write(self, data):
            nonlocal truncated
            if self.source is frozen:
                if downlink:
                    if brief_downlink:
                        if truncated:
                            self.sink.write(data)
                        else:
                            # The proxy drains each write before reading again.
                            # Hold one chunk and preserve the exact byte order.
                            truncated = True
                            self.tail = data
                    return
                if truncated and not temporary:
                    return
                if not truncated and len(data) >= 4096:
                    truncated = True
                    if temporary:
                        self.tail = data[256:]
                    data = data[:256]
            self.sink.write(data)

        async def drain(self):
            await self.sink.drain()
            if self.tail is not None:
                if release_on_probe:
                    # Let the client verify the pushed sample before restoring
                    # the original downlink during its remaining grace.
                    await a.wait_for(probe_reply.wait(), 4)
                    await a.sleep(0.03)
                else:
                    await a.sleep(0.35 if brief_downlink else 0.27 if brief else 1.25)
                self.sink.write(self.tail)
                self.tail = None
                await self.sink.drain()

    # Observe only the negotiated marker, never print the headers.
    push_offers = {}
    push_replies = {}
    rejoins = []
    marker = b"\r\nx-wsmux-probe-push: 1\r\n"

    class ProbeWriter:
        def __init__(self, sink, source, hold=False):
            self.hold = hold
            self.held = None
            self.sink = sink
            self.source = source
            self.prefix = b""

        def __getattr__(self, name):
            return getattr(self.sink, name)

        def write(self, data):
            if self.prefix is not None:
                self.prefix += data[: 4096 - len(self.prefix)]
                if len(self.prefix) >= 4096 or self.prefix.count(b"\r\n\r\n") >= 2:
                    if marker in self.prefix.lower():
                        push_replies[self.source] = time.perf_counter()
                        probe_reply.set()
                    self.prefix = None
            if self.hold:
                self.held = data
                self.hold = False
            else:
                self.sink.write(data)

        async def drain(self):
            nonlocal spare_held
            if self.held is not None:
                # Hold the selected OPTIONS response until shortly
                # after the verification reply. Never store it in the log.
                await a.wait_for(probe_reply.wait(), 3)
                await a.sleep(0.03)
                spare_held = True
                self.sink.write(self.held)
                self.held = None
            await self.sink.drain()

    controls = []
    held = False

    class Observed:
        # Only inspect the bounded handshake prefix for this optional test.
        # The OPTIONS and upgrade requests can span several reads.
        prefix = b"" if control_hold or delay_ms is not None else None
        release_at = None

        def __init__(self, source):
            self.source = source

        async def read(self, n):
            while True:
                data = await self.source.read(n)
                if self.prefix is not None:
                    self.prefix += data[: 4096 - len(self.prefix)]
                    if b"GET /channel " in self.prefix:
                        controls.append(self)
                        self.prefix = None
                    elif (
                        len(self.prefix) >= 4096
                        or b"\r\n\r\n" in self.prefix.partition(b"GET /")[2]
                    ):
                        if (
                            b"GET /probe " in self.prefix
                            and marker in self.prefix.lower()
                        ):
                            push_offers[self] = time.perf_counter()
                        elif b"GET /tunnel/resume " in self.prefix:
                            rejoins.append(time.perf_counter())
                        self.prefix = None
                if self.release_at is not None and data:
                    nonlocal held
                    delay = self.release_at - time.monotonic()
                    self.release_at = None
                    if delay > 0:
                        held = True
                        await a.sleep(delay)
                if (
                    late_ping
                    and self is frozen
                    and not ping_waiting.is_set()
                    and data
                    and data[0] == 0x89
                ):
                    # The header and payload may cross TCP read boundaries.
                    if len(data) < 2:
                        data += await self.source.readexactly(2 - len(data))
                    assert data[1] & 128 and data[1] & 127 <= 125
                    size = 6 + (data[1] & 127)
                    if len(data) < size:
                        data += await self.source.readexactly(size - len(data))
                    # Delay one complete masked WebSocket Ping until after
                    # the new request. Drop everything after it, including
                    # the reply and any newer Ping. Never reorder TCP bytes.
                    ping_waiting.set()
                    await release_ping.wait()
                    return data[:size]
                if downlink or partial or self is not frozen or not data:
                    busy[self] = busy.get(self, 0) + len(data)
                    return data

    # Existing TCP connections can stall even when new sockets to the
    # same address still work. Keep the listener and credentials intact.
    single = phase in (
        "stale",
        "unreachable",
        "uplink",
        "single_lane",
        "late_ping",
        "downlink",
        "single_brief",
    )
    one_way = False
    fresh = lab.Route()
    fresh_count = 0

    class Uplink:
        def __init__(self, source):
            self.source = source

        async def read(self, n):
            while True:
                data = await self.source.read(n)
                if not data or not one_way:
                    return data

    async def accept_primary(reader, writer):
        nonlocal fresh_count, post_fault_dials
        stale = (single and (primary.silent or one_way)) or (
            pool_stall and primary.silent
        )
        route = fresh if stale else primary
        if route is fresh:
            fresh_count += 1
        elif isolated:
            reader = Observed(reader)
            if delay_ms is not None:
                if delay_dial and frozen is not None:
                    post_fault_dials += 1
                writer = ProbeWriter(
                    writer, reader, delay_dial != 0 and post_fault_dials == delay_dial
                )
            if partial or downlink:
                writer = PartialWriter(writer, reader)
        elif phase == "uplink":
            reader = Uplink(reader)
        await route.accept(reader, writer)

    async def accept_backup(reader, writer):
        route = fresh if pool_stall and backup.silent else backup
        await route.accept(reader, writer)

    backend_connections = 0

    async def backend(reader, writer):
        nonlocal backend_connections
        backend_connections += 1
        await lab.echo(reader, writer)

    async with AsyncExitStack() as stack:
        for handler, port in [
            (backend, lab.TARGET),
            (accept_primary, lab.FIRST),
            (accept_backup, lab.SECOND),
        ]:
            await stack.enter_async_context(
                await a.start_server(handler, lab.HOST, port)
            )

        def start(role, **options):
            peer = lab.start(
                role,
                protocol="wsmux",
                manual_tuning=False,
                binary=previous[1] if previous and previous[0] == role else None,
                sessions=4,
                pool=2,
                dial=10,
                **options,
            )
            stack.push_async_callback(lab.stop, peer)

        start("server")
        await a.sleep(0.4)
        start(
            "client",
            hub=f"{lab.HOST}:{lab.FIRST}",
            backups=[] if single else [f"{lab.HOST}:{lab.SECOND}"],
            health=True,
            interval=interval,
            probe_timeout=probe_timeout,
        )
        await lab.wait_for(lambda: len(primary.links) >= 25)
        if delay_ms is not None:
            await a.sleep(0.5)
            primary.propagation = delay_ms / 1000
        connections = []
        for _ in range(users):
            reader, writer = await a.open_connection(lab.HOST, lab.USER)
            stack.callback(writer.close)
            connections.append((reader, writer))

        async def echo(reader, writer):
            data = os.urandom(2048)
            writer.write(data)
            await writer.drain()
            await lab.expect_echo(reader, data)

        async def exchange():
            await a.gather(*(echo(r, w) for r, w in connections))

        await a.wait_for(exchange(), 5)
        await a.sleep(phase if isinstance(phase, int) else 1)
        print(
            "users",
            users,
            "interval",
            interval,
            "probe_timeout",
            probe_timeout,
            "phase",
            phase,
            "initial TCP links",
            len(primary.links),
            len(backup.links),
            flush=True,
        )
        if isolated:
            if warmup:
                warm = time.perf_counter()
                count = 0
                worst = 0
                while time.perf_counter() - warm < warmup:
                    start_echo = time.perf_counter()
                    await a.wait_for(exchange(), 5)
                    worst = max(worst, time.perf_counter() - start_echo)
                    count += 1
                    await a.sleep(0.4)
                print(
                    "pre-injection seconds",
                    round(time.perf_counter() - warm, 3),
                    "echoes",
                    count,
                    "worst ms",
                    round(worst * 1000, 2),
                    flush=True,
                )
            before = lab.status()
            busy.clear()
            await exchange()
            lane = max(busy, key=busy.get)
            if downlink:
                warm_bytes = busy[lane]
                await a.sleep(gap_ms / 1000)
                print(
                    "gap ms",
                    gap_ms,
                    "uplink bytes",
                    busy[lane] - warm_bytes,
                    flush=True,
                )
            if control_hold:
                assert len(controls) == 1 and controls[0] is not lane
                controls[0].release_at = time.monotonic() + control_hold
            frozen = lane
            assert busy[frozen] >= 2048
            if phase == "slow_backup":
                backup.silent = True
            if late_ping:
                await a.wait_for(ping_waiting.wait(), 3)
            opened = backend_connections
            started = time.perf_counter()
            # Cross multiple 64 KiB runs, then verify the exact next
            # response to catch a duplicated tail after the offset exchange.
            reader, writer = connections[0]
            block = os.urandom(256 * 1024 + 17)
            if phase == "asymmetric":
                # Keep the opposite direction busy while the return path drops
                # every byte. Verify the entire sequence after the rejoin.
                async def stream():
                    for offset in range(0, len(block), 2048):
                        writer.write(block[offset : offset + 2048])
                        await writer.drain()
                        await a.sleep(0.08)

                async with a.TaskGroup() as tasks:
                    producer = tasks.create_task(stream())
                    await a.wait_for(lab.expect_echo(reader, block[:2048]), 11)
                    elapsed = time.perf_counter() - started
                    print("first reply", round(elapsed, 3), flush=True)
                    await producer
                    await a.wait_for(lab.expect_echo(reader, block[2048:]), 5)
            else:
                writer.write(block)
                await a.wait_for(writer.drain(), 5)
                if late_ping:
                    await a.sleep(0.045)
                    release_ping.set()
                await a.wait_for(lab.expect_echo(reader, block[:2048]), 10)
                print(
                    "first 2048 bytes ms",
                    round((time.perf_counter() - started) * 1000, 1),
                    flush=True,
                )
                await a.wait_for(lab.expect_echo(reader, block[2048:]), 10)
                elapsed = time.perf_counter() - started
            completed = time.perf_counter()
            await a.wait_for(exchange(), 5)
            if pool_stall:
                # Blackhole only pre-existing sockets on both paths after
                # the first verified repair. New TCP dials still succeed.
                primary.silent = backup.silent = True
                await a.sleep(9)
                await a.wait_for(exchange(), 12)
                await a.sleep(6)
                await a.wait_for(exchange(), 5)
            else:
                await a.sleep(1.3)
            if control_hold:
                await a.sleep(max(0, started + control_hold + 2 - time.perf_counter()))
                assert held, "no control response was delayed"
                await a.wait_for(exchange(), 5)
            after = lab.status()
            # Status is published asynchronously. Keep the 1.3 s observation
            # window for duplicate resumes and allow a late snapshot after
            # a verified rejoin. The measured echo deadline is unchanged.
            if (
                not (brief or brief_downlink)
                and after["carrier_resumes"] == before["carrier_resumes"]
            ):
                print("awaiting updated resume counters", flush=True)
                async with a.timeout(4):
                    await lab.wait_for(
                        lambda: (
                            lab.status()["carrier_resumes"] != before["carrier_resumes"]
                        )
                    )
                after = lab.status()
            resumed = after["carrier_resumes"] - before["carrier_resumes"]
            reconnects = after["reconnects"] - before["reconnects"]
            switches = after["switches"] - before["switches"]
            print(
                "isolated stall",
                round(elapsed, 3),
                "resumes",
                resumed,
                "reconnects",
                reconnects,
                "switches",
                switches,
                "fallbacks",
                after["data_fallbacks"] - before["data_fallbacks"],
                flush=True,
            )
            for key in (
                "repair_verification_ms",
                "repair_grace_ms",
                "repair_cancelled",
                "migration_queue_ms",
                "migration_dial_ms",
            ):
                if key in before and key in after:
                    print(key, after[key] - before[key], flush=True)
            opened_spares = after["standby_opened"] - before["standby_opened"]
            taken = after["standby_taken"] - before["standby_taken"]
            print("spares opened / used", opened_spares, taken, flush=True)
            if delay_ms is not None:
                print(
                    "immediate probe offers / replies",
                    len(push_offers),
                    len(push_replies),
                    flush=True,
                )
                print(
                    "probe offers relative to fault (ms)",
                    [round((t - started) * 1000, 1) for t in push_offers.values()],
                    "complete",
                    round((completed - started) * 1000, 1),
                    flush=True,
                )
                # These are proxy observations. A 101 does not prove that
                # the client has finished checking the sample body.
                print(
                    "upgrade replies relative to fault (ms)",
                    [round((t - started) * 1000, 1) for t in push_replies.values()],
                    "resume requests (ms)",
                    [round((t - started) * 1000, 1) for t in rejoins if t >= started],
                    flush=True,
                )
                assert push_offers.keys() == push_replies.keys()
                if not brief_downlink:
                    assert len(push_offers) == 1
                else:
                    assert len(push_offers) <= 1
            assert 0 <= taken <= opened_spares <= 1
            if brief or brief_downlink or not single:
                assert taken == 0
            if delay_dial:
                print("post-fault dials", post_fault_dials, "held", spare_held, flush=True)
                assert spare_held and post_fault_dials == 2 and taken == 1
            if delay_ms is not None and delay_ms >= 25 and not brief_downlink:
                assert taken == 1, "resume did not reuse the prepared challenge"
            if release_on_probe:
                assert len(push_replies) == 1 and not rejoins
                assert after["repair_cancelled"] == before["repair_cancelled"] + 1
                assert after["repair_grace_ms"] > before["repair_grace_ms"]
                assert after["migration_queue_timeouts"] == before["migration_queue_timeouts"]
            if partial or brief_downlink:
                assert truncated
            assert elapsed < (
                10
                if previous and previous[0] == "client"
                else 1.0
                if delay_ms is None
                else 3.5
            ), "active carrier missed the expedited repair window"
            assert backend_connections == opened
            if brief or brief_downlink:
                assert resumed == 0
                print("brief pause cleared without replacement", flush=True)
            else:
                # One isolated repair, then one for each WAN pool member.
                expected = 1 + before["pool"] if pool_stall else 1
                assert resumed == expected, (resumed, expected)
            # A 14 s hold exceeds the negotiated 12 s control lease.
            # The backup must accept new users while the first user drains.
            if control_hold == 14 or pool_stall:
                assert reconnects == 1 and switches == 1
                await a.wait_for(lab.transfer(2048), 5)
                assert backend_connections == opened + 1
                await a.wait_for(exchange(), 5)
            else:
                assert reconnects == 0
                assert switches == 0
            return
        if phase == "probe":
            before = lab.status()
            primary.reject = True
            await lab.wait_for(lambda: not primary.reject)
            for _ in range(25):
                await a.wait_for(exchange(), 2)
                await a.sleep(0.08)
            status = lab.status()
            print(
                "25 verified echoes after probe loss",
                "resumes",
                status["carrier_resumes"],
                "load",
                status["route_load"],
                flush=True,
            )
            assert status["carrier_resumes"] == before["carrier_resumes"]
            assert status["preferred"] == before["preferred"]
            assert status["switches"] == before["switches"]
            return
        if phase == "delay":
            # One delayed round trip with TCP intact, no discarded bytes.
            before = lab.status()
            primary.delay = 0.65
            await a.wait_for(exchange(), 5)
            primary.delay = 0
            await a.wait_for(exchange(), 5)
            await a.sleep(2)
            assert lab.status()["carrier_resumes"] == before["carrier_resumes"]
            assert lab.status()["switches"] == before["switches"]
            print("transient delay survived without migration", flush=True)
            return
        if phase == "unreachable":
            # If even fresh sockets are silent, do not launch a replacement
            # burst against an unverified endpoint.
            fresh.silent = True
            primary.silent = True
            await a.sleep(4)
            print("outage dials", fresh_count, flush=True)
            assert 1 <= fresh_count <= 2, "unverified replacement burst"
            assert lab.status()["carrier_resumes"] == 0
            print(
                "single unreachable hub did not trigger a replacement burst", flush=True
            )
            return
        if phase == "uplink":
            one_way = True
        else:
            primary.silent = True
        start_time = time.monotonic()

        async def measure(label, operation):
            try:
                await a.wait_for(operation, 12)
                print(label, round(time.monotonic() - start_time, 3), "s", flush=True)
            except Exception as exc:
                print(label, type(exc).__name__, str(exc), flush=True)
                raise

        async with a.TaskGroup() as group:
            group.create_task(measure("existing echo", exchange()))
            group.create_task(measure("new echo", lab.transfer(2048)))
        await a.wait_for(exchange(), 5)
        if single:
            assert fresh.links, "same-hub recovery used no replacement sockets"
            assert time.monotonic() - start_time < 5.5, "waited for read expiry"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--downlink",
        nargs="?",
        type=int,
        const=0,
        metavar="SECONDS",
        help="drop hub to client traffic after optional warmup and a short gap",
    )
    mode.add_argument(
        "--pause-after",
        type=int,
        metavar="SECONDS",
        help="only run the 1.25 s pause after sustained echo traffic",
    )
    mode.add_argument(
        "--isolated-only", action="store_true", help="run active carrier checks only"
    )
    mode.add_argument(
        "--delay-ms",
        type=int,
        help="add one-way propagation after warm-up for a single-hub stall",
    )
    mode.add_argument(
        "--pool-stall",
        action="store_true",
        help="freeze all old sockets after one verified data repair",
    )
    mode.add_argument(
        "--control-hold",
        type=int,
        choices=(7, 14),
        help="stall control replies while losing one data uplink",
    )
    mode.add_argument(
        "--previous",
        type=Path,
        help="check both rolling upgrade orders with the previous executable",
    )
    parser.add_argument(
        "--gap-ms",
        type=int,
        help="quiet gap before downlink loss (default 320 ms with --downlink, optional with --delay-ms)",
    )
    holds = parser.add_mutually_exclusive_group()
    holds.add_argument(
        "--brief-downlink",
        action="store_true",
        help="hold downlink for 350 ms instead of dropping it, with --delay-ms and --gap-ms",
    )
    holds.add_argument(
        "--release-on-probe",
        action="store_true",
        help="restore the downlink after the push reply, with --delay-ms 25 --gap-ms 5000",
    )
    holds.add_argument(
        "--late-spare",
        action="store_true",
        help="hold second challenge until 30 ms after probe reply, with --delay-ms 25 --gap-ms 5000",
    )
    holds.add_argument(
        "--late-primary",
        action="store_true",
        help="hold first challenge until 30 ms after probe reply, with --delay-ms 25 --gap-ms 5000",
    )
    options = parser.parse_args()
    if (options.late_primary or options.late_spare) and (
        options.delay_ms is None or options.gap_ms is None
    ):
        parser.error("late challenge tests require --delay-ms and --gap-ms")
    if options.release_on_probe and (options.delay_ms is None or options.gap_ms is None):
        parser.error("--release-on-probe requires --delay-ms and --gap-ms")
    if options.brief_downlink and (options.delay_ms is None or options.gap_ms is None):
        parser.error("--brief-downlink requires --delay-ms and --gap-ms")
    if options.downlink is not None and options.downlink < 0:
        parser.error("--downlink warmup must be nonnegative")
    if options.gap_ms is not None and (
        (options.downlink is None and options.delay_ms is None)
        or not 0 <= options.gap_ms <= 12000
    ):
        parser.error(
            "--gap-ms requires --downlink or --delay-ms and a value between 0 and 12000"
        )
    previous = options.previous.resolve(strict=True) if options.previous else None
    if options.delay_ms is not None and not 0 <= options.delay_ms <= 100:
        parser.error("--delay-ms must be between 0 and 100")
    if options.pause_after is not None and options.pause_after < 0:
        parser.error("--pause-after must be nonnegative")
    # On Windows the Proactor transport can fail inside shutdown() when
    # a retired proxy socket resets, leaving Server.wait_closed() pending.
    if os.name == "nt" and sys.version_info < (3, 14):
        a.set_event_loop_policy(a.WindowsSelectorEventLoopPolicy())
    repo = Path.cwd()
    binary = str(
        Path(
            os.getenv(
                "WSSMUX_BIN",
                "target/debug/wssmux.exe" if os.name == "nt" else "target/debug/wssmux",
            )
        ).resolve(strict=True)
    )
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            Path("fixtures/lab-pki").mkdir(parents=True)
            shutil.copyfile(
                repo / "fixtures/pki/valid.der", "fixtures/lab-pki/valid.der"
            )
            import lab

            lab.BIN = binary
            cases = [
                (5, 3, "probe"),
                (5, 3, 1),
                (5, 3, 4),
                (2, 1, 1),
                (5, 3, 1, 12),
                (5, 3, "delay"),
                (5, 3, "stale"),
                (5, 3, "unreachable"),
                (5, 3, "uplink"),
                (5, 3, "isolated"),
                (5, 3, "asymmetric"),
                (5, 3, "partial"),
                (5, 3, "pause"),
                (5, 3, "brief"),
                (5, 3, "slow_backup"),
                (5, 3, "single_lane"),
                (5, 3, "single_brief"),
                (5, 3, "late_ping"),
                (5, 3, "downlink"),
            ]
            if previous:
                for old_role in ["server", "client"]:
                    phases = ["isolated", "partial", "brief"]
                    if old_role == "server":
                        phases.append("single_lane")
                    for phase in phases:
                        print("previous", old_role, "phase", phase, flush=True)
                        a.run(
                            a.wait_for(
                                trial(
                                    lab, 5, 3, phase, previous=(old_role, str(previous))
                                ),
                                45,
                            )
                        )
                cases = []
            elif options.control_hold or options.pool_stall:
                cases = [(5, 3, "isolated")]
            elif options.delay_ms is not None:
                # With a quiet gap, drop only the downlink. Keep the existing
                # uplink case unchanged when --delay-ms is used alone.
                cases = [
                    (5, 3, "downlink" if options.gap_ms is not None else "single_lane")
                ]
            elif options.downlink is not None:
                cases = [(5, 3, "downlink")]
            elif options.isolated_only:
                cases = cases[cases.index((5, 3, "isolated")) :]
            elif options.pause_after is not None:
                cases = [(5, 3, "pause")]
            warmup = options.pause_after or options.downlink or 0
            for args in cases:
                a.run(
                    a.wait_for(
                        trial(
                            lab,
                            *args,
                            warmup=warmup,
                            delay_ms=options.delay_ms,
                            brief_downlink=options.brief_downlink,
                            release_on_probe=options.release_on_probe,
                            late_spare=options.late_spare,
                            late_primary=options.late_primary,
                            control_hold=options.control_hold or 0,
                            pool_stall=options.pool_stall,
                            gap_ms=320 if options.gap_ms is None else options.gap_ms,
                        ),
                        45 + warmup,
                    )
                )
        finally:
            os.chdir(repo)
