"""Run in an empty private subdirectory of the lab using unshare -n."""

from capacity import Capacity
import lab as L, os, time, sys, json, threading as T, statistics
from pathlib import Path
from time import monotonic as now
from controller import Hybrid, publish, pct, queue_bytes

B = 65536


def trial(n, loss, mode, rep, duration):
    method = mode
    os.environ.pop("LAB_SNDBUF_KIB", None)
    window = 0
    cwnd = 0
    for spec in method.split("-")[1:]:
        if spec == "R":
            continue
        value = int(spec[1:])
        assert 128 <= value <= 2048
        if spec.startswith("T"):
            os.environ["LAB_SNDBUF_KIB"] = str(value)
        elif spec.startswith("W"):
            window = value * 1024
        elif spec.startswith("K"):
            cwnd = value
        else:
            raise ValueError(spec)
    for key, ch in [("LAB_SPLIT", "S"), ("LAB_SMALL", "M"), ("LAB_BIG", "B")]:
        os.environ.pop(key, None)
        if ch in mode:
            os.environ[key] = "1"
    off = os.environ.get("OFF", "off")
    features = L.offload(off)
    for k in ("LAB_CHUNK", "LAB_INTERVAL"):
        os.environ.pop(k, None)
    if "a" in method:
        os.environ["LAB_CHUNK"] = "aligned"
    elif "h" in method:
        os.environ["LAB_CHUNK"] = "128"
    elif "q" in method:
        os.environ["LAB_CHUNK"] = "256"
    if "i" in method:
        os.environ["LAB_INTERVAL"] = "16"
    if "C" in method:
        os.environ["LAB_CHUNK"] = "compact"
    if "l" in method:
        os.environ["LAB_INTERVAL"] = "128"
    tuned = any(c in method for c in "ahqil")
    os.environ["server"], os.environ["client"] = method[:2]
    os.environ["BOOST"] = "1"
    for k in ("LAB_SEVEN", "LAB_DYNAMIC", "LAB_RESERVE", "FEEDBACK", "PIN"):
        os.environ.pop(k, None)
    if "p" in method:
        a, b = map(int, method[:2])
        os.environ["PIN"] = f"0-{a - 1}/{a}-{a + b - 1}"
    if "s" in method:
        os.environ["PIN"] = "0-3/0-3"
    if "v" in method:
        os.environ["PIN"] = "0-4/0-4"
    if "x" in method:
        os.environ["PIN"] = "0-3/2-5"
    if "w" in method:
        os.environ["PIN"] = "0-2/2-4"
    if any(c in method for c in "drf"):
        os.environ["PIN"] = "0-1/2-3"
    if "e" in method:
        os.environ["LAB_INTERVAL"] = "4"
    if "k" in method:
        os.environ["LAB_INTERVAL"] = "32"
    if "z" in method:
        os.environ["LAB_INTERVAL"] = "2"
    if "b" in method:
        os.environ["LAB_INTERVAL"] = "8"
    if "j" in method:
        os.environ["LAB_INTERVAL"] = "1"
    if "u" in method:
        os.environ["LAB_AUX"] = method[-1]
    stock = method.endswith("c")
    if stock and os.getenv("ISOLATE"):
        os.environ["PIN"] = "0-1/2-3"
    plain = method == "22Nc"
    cc = L.transport("native" if method == "22c" else "bbr7", window, cwnd)
    kernelq = L.qsetup()
    mode = "native" if stock else "seven"
    exe = Path("target/release/wssmux")
    exe.parent.mkdir(parents=True, exist_ok=True)
    if exe.is_symlink():
        exe.unlink()
    exe.symlink_to(
        Path(
            "../stock"
            if stock
            else "../aux"
            if "u" in method
            else "../detailed"
            if os.getenv("DETAIL")
            else "../tuned"
            if tuned
            else "../experiment"
        ).resolve()
    )
    isolated = dynamic = weighted = False
    seven = not stock
    if seven:
        for k in ("LAB_DYNAMIC", "LAB_RESERVE", "LAB_SEVEN", "FEEDBACK"):
            os.environ[k] = "1"
    offset = Path("server.log").stat().st_size if Path("server.log").exists() else 0
    seed = 9100 + rep * 100 + n * 10 + int(loss * 10)
    L.shape(0, seed)
    publish(0)
    with L.pair(not plain):
        cap = Capacity(method, L.procs)
        L.workers(method, True)
        if os.getenv("ISOLATE"):
            # Only the load-generator threads inherit this mask.
            os.sched_setaffinity(0, {4, 5, 6, 7})
        left, right = L.connect(n)
        l2, r2 = L.connect(2, True)
        left += l2
        right += r2
        if weighted:
            a, b = L.connect(1, 3)
            left += a
            right += b
        alternate = [0]
        ctrl = None
        for s in left + right:
            s.settimeout(35)
        done = T.Event()
        start = T.Event()
        errors = []
        completed = [0] * n
        times = [[], []]
        pending = [None, None]

        def job(f, *args):
            try:
                f(*args)
            except Exception as e:
                if not done.is_set():
                    errors.append(repr(e))

        def send(j):
            start.wait()
            i = 0
            while not done.is_set():
                if os.getenv("CYCLE") and 5 <= now() - begin < 12:
                    time.sleep(0.005)
                    continue
                right[j].sendall(
                    ((j << 48) + i).to_bytes(8, "big") + L.data[i % 256][8:]
                )
                i += 1

        def read(j):
            i = 0
            buf = bytearray(B)
            start.wait()
            while not done.is_set():
                v = memoryview(buf)
                while v:
                    k = left[j].recv_into(v)
                    assert k
                    v = v[k:]
                assert (
                    int.from_bytes(buf[:8], "big") == (j << 48) + i
                    and buf[8:] == L.data[i % 256][8:]
                )
                i += 1
                completed[j] = i

        def echo(j):
            while not done.is_set():
                s = right[n + j]
                v = s.recv(1)
                if not v:
                    return
                s.sendall(v)

        def probe(j):

            while not done.is_set():
                alt = weighted and j == 1 and ctrl is not None and ctrl.split
                s = left[n + (2 if alt else j)]
                t = now()
                pending[j] = t
                s.sendall(b"x")
                assert s.recv(1) == b"x"
                u = now()
                if alt:
                    alternate[0] += 1
                times[j].append((t, u, (u - t) * 1000))
                pending[j] = None

        threads = [
            T.Thread(target=job, args=(f, j), daemon=True)
            for f, k in ((echo, 2 + int(weighted)), (probe, 2), (send, n), (read, n))
            for j in range(k)
        ]
        for t in threads:
            t.start()
        time.sleep(1.15)
        assert not errors, errors
        base = statistics.median(x[2] for a in times for x in a)
        paired = L.status("server")["duplex"]
        assert paired == (
            0
            if plain
            else 2
            if isolated
            else n
            if dynamic
            else min(n, 3)
            if seven
            else 4
        ), (paired, n)
        limits = [
            int(line.split()[1])
            for role in ["server", "client"]
            for line in Path(role + ".log").read_text().splitlines()
            if line.startswith("LABDATA ")
        ]
        if not stock:
            assert len(limits) >= 18 and set(limits) == {
                131072 if "B" in method else 65536
            }, limits
        routes = []
        sendbuf = [
            int(line.split()[1])
            for line in Path("client.log").read_text().splitlines()
            if line.startswith("LAB_SNDBUF ")
        ]
        if "LAB_SNDBUF_KIB" in os.environ:
            assert len(sendbuf) >= 8 and set(sendbuf) == {
                2048 * int(os.environ["LAB_SNDBUF_KIB"])
            }, sendbuf
        for line in Path("server.log").read_bytes()[offset:].decode().splitlines():
            if line.startswith("LABMAP "):
                _, kind, pri, sec = line.split()
                routes.append([kind, int(pri), int(sec)])
        bulk = [v for cls, *ports in routes if cls == "bulk" for v in ports if v]
        echo_ports = [v for cls, *ports in routes if cls == "echo" for v in ports if v]
        if mode != "native":
            assert len(routes) == n + 2 + int(weighted), routes
        if isolated:
            assert (
                len(set(bulk)) == len(bulk) == n + 2
                and len(set(echo_ports)) == len(echo_ports) == 2
            ), routes
            assert not set(bulk).intersection(echo_ports)
            assert all(not sec for cls, pri, sec in routes if cls == "echo")

        if dynamic:
            assert len(set(bulk)) == 2 * n and len(set(echo_ports)) == 2
            assert set(bulk) & set(echo_ports) == set(bulk[5::2])
        if seven:
            assert len(set(bulk)) == len(bulk) == n + min(n, 3), routes
            assert echo_ports[0] == echo_ports[1] and echo_ports[0] not in bulk, routes
            if weighted:
                assert echo_ports[2] != echo_ports[0]
                assert (echo_ports[2] in bulk) == (n == 4)
                if n == 4:
                    assert echo_ports[2] == routes[2][2]
        pid = L.procs[1].pid
        ctrl = Hybrid(window_guard="-R" in method)
        L.shape(loss, seed)
        L.drops()
        wire = L.counters()
        tcp0 = L.tcpstats()
        L.tcpinfo(cc)
        before = L.netstats()
        k0 = L.qstate()
        w0 = L.workers(method)
        profile = L.profile()
        cpu = L.cpu()
        rec = L.sample(duration) if os.getenv("SAMPLE") else None
        cpu0 = cpu
        phase = 0
        last = begin = now()
        prior = 0
        start.set()
        probe_index = [0, 0]
        seq = 0
        while True:
            time.sleep(0.19)
            u = now()
            assert not errors, errors
            counts = completed.copy()
            count = sum(counts)
            r = [
                x[2]
                for a in times
                for x in a[-48:]
                if x[0] >= begin and x[1] > u - 0.45
            ]
            age = max([0] + [1000 * (u - t) for t in pending if t is not None])
            q, sockets = queue_bytes(pid)
            rate = (count - prior) * B * 8 / 1e6 / (u - last)
            if not stock:
                row = ctrl.step(r, q, rate, age)
            else:
                if method == "pipe":
                    publish(1200 / n)
                row = [
                    1200 if method == "pipe" else 0,
                    rate,
                    pct(r, 0.9) if r else age,
                    q,
                    0,
                    age,
                    method,
                ]
            before_cpu = time.process_time()
            current = L.cpu()
            if cap.active:
                cap.cpusec += time.process_time() - before_cpu
            gate = cap.step(u - last, current - cpu0, rate, max([age] + r), q)
            cpu0 = current
            accepted = []
            for j, line in enumerate(times):
                stop = len(line)
                for a, b, z in line[probe_index[j] : stop]:
                    if a >= begin:
                        accepted.append([j, round(b - begin, 6), round(z, 3)])
                probe_index[j] = stop
            seq += 1
            details = {}
            if seq % 15 == 1 or u - begin >= duration * len(phases):
                info = L.snapshot()
                stats = L.tcpstats()
                details = dict(
                    cpu=L.cpu() - cpu,
                    resources=L.resources(),
                    stats={k: v - tcp0[k] for k, v in stats.items()},
                    ports=info,
                    drops=L.drops(),
                )
            print(
                json.dumps(
                    dict(
                        t=u - begin,
                        gate=gate,
                        cput=current - cpu,
                        counts=counts,
                        feedback=row,
                        sockets=sockets,
                        rtt=accepted,
                        phase=phase,
                        **details,
                    )
                ),
                flush=True,
            )
            if seq == 1:
                print(
                    json.dumps(
                        dict(
                            meta=method,
                            sendbuf=sendbuf,
                            window=window,
                            cwnd=cwnd,
                            q=kernelq,
                            limits=limits,
                            ticks=os.sysconf("SC_CLK_TCK"),
                            isolated_load=bool(os.getenv("ISOLATE")),
                            split=bool(L.splitter),
                            off=off,
                            features=features,
                            base=base,
                            routes=routes,
                            phases=phases,
                            duration=duration,
                            seed=seed,
                            wire=wire,
                        )
                    ),
                    flush=True,
                )
            if u - begin >= duration * len(phases):
                break
            if u - begin >= (phase + 1) * duration:
                phase += 1
                L.shape(phases[phase], seed + phase)
            last = u
            prior = count
        endprofile = L.profile()
        suites = sorted(
            set(
                line
                for role in ("server", "client")
                for line in Path(role + ".log").read_text().splitlines()
                if line.startswith("LABSUITE ")
            )
        )
        if not stock:
            assert suites
        w1 = L.workers(method)
        done.set()
        if rec:
            assert rec.wait(timeout=8) == 0
        after = L.netstats()
        for s in left + right:
            s.close()
        for t in threads:
            t.join(0.3)
        assert not errors and min(counts) > 0, (errors, counts)
        cost = [
            {k: endprofile[i][k] - x for k, x in row.items()}
            for i, row in enumerate(profile)
        ]
        print(
            json.dumps(
                dict(
                    complete=True,
                    suites=suites,
                    workers=[w0, w1],
                    queue=[k0, L.qstate()],
                    blocks=counts,
                    cost=cost,
                    network=[before, after],
                )
            ),
            flush=True,
        )


if __name__ == "__main__":
    phases = list(map(float, sys.argv[3:]))
    try:
        L.setup()
        trial(
            int(os.getenv("BULK", "4")),
            phases[0],
            sys.argv[1],
            int(os.getenv("REP", "8")),
            float(sys.argv[2]),
        )
    finally:
        if L.splitter:
            L.splitter.kill()
        L.peer.kill()
        L.router.kill()
