"""Linux, run inside a fresh network namespace. Python 3.12+."""

import os, subprocess as sp, time, socket as so, json
from pathlib import Path
from contextlib import contextmanager

now = time.monotonic
B = 65536
data = [os.urandom(B) for _ in range(256)]


def sh(s):
    return sp.check_output(s.split(), text=True)


def ns():
    return f"nsenter -t {peer.pid} -n "


def mid():
    return f"nsenter -t {router.pid} -n "


def seg():
    return f"nsenter -t {splitter.pid} -n "


def setup():
    global peer, listener, router, splitter
    splitter = None
    router = sp.Popen("unshare -n sleep 7200".split())
    assert os.readlink("/proc/self/ns/net") != os.readlink("/proc/1/ns/net")
    peer = sp.Popen("unshare -n sleep 7200".split())
    time.sleep(0.15)
    assert os.readlink(f"/proc/{peer.pid}/ns/net") != os.readlink("/proc/self/ns/net")
    sh("ip link add name va type veth peer name ra")
    if os.getenv("SPLIT"):
        splitter = sp.Popen("unshare -n sleep 7200".split())
        time.sleep(0.15)
        assert os.readlink(f"/proc/{splitter.pid}/ns/net") != os.readlink(
            "/proc/self/ns/net"
        )
        sh("ip link add name vb type veth peer name sv")
        sh("ip link add name rb type veth peer name sb")
        for d, ip in [("sv", "10.77.1.254"), ("sb", "10.77.2.1")]:
            sh(f"ip link set {d} netns {splitter.pid}")
            sh(seg() + f"ip addr add {ip}/24 dev {d}")
            sh(seg() + f"ip link set {d} up")
            sh(seg() + f"ethtool -K {d} gro off gso off tso off")
        sh(seg() + "sysctl -qw net.ipv4.ip_forward=1")
        sh(seg() + "ip route add 10.77.0.0/24 via 10.77.2.254")
    else:
        sh("ip link add name vb type veth peer name rb")
    for d in ["ra", "rb"]:
        sh(f"ip link set {d} netns {router.pid}")
    sh(mid() + "sysctl -qw net.ipv4.ip_forward=1")
    for d, i in [("ra", 0), ("rb", 2 if splitter else 1)]:
        sh(mid() + f"ip addr add 10.77.{i}.254/24 dev {d}")
        sh(mid() + f"ip link set {d} up")
        sh(mid() + f"ethtool -K {d} gro off gso off tso off")
    if splitter:
        sh(mid() + "ip route add 10.77.1.0/24 via 10.77.2.1")
    sh(f"ip link set vb netns {peer.pid}")
    for pre, d, i in [("", "va", 1), (ns(), "vb", 2)]:
        for cmd in [
            "ip link set lo up",
            f"ip addr add 10.77.{i - 1}.{i}/24 dev {d}",
            f"ip link set {d} up",
            f"ethtool -K {d} gro off gso off tso off",
        ]:
            sh(pre + cmd)
        sh(pre + f"ip route add default via 10.77.{i - 1}.254")
    with open("/proc/self/ns/net") as home, open(f"/proc/{peer.pid}/ns/net") as other:
        os.setns(other.fileno())
        listener = so.create_server(("127.0.0.1", 19000))
        listener.settimeout(12)
        os.setns(home.fileno())
    os.umask(0o077)
    Path("secret").write_text(os.urandom(24).hex())
    sh(
        "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -subj /CN=lab.test -addext subjectAltName=DNS:lab.test -addext basicConstraints=critical,CA:FALSE -keyout lab.key -out lab.pem"
    )


def shape(loss, seed):
    for pre, d, i in [(mid(), "rb", 0), (mid(), "ra", 1)]:
        sh(
            pre
            + f"tc qdisc replace dev {d} root netem limit 3000 delay 10ms loss random {loss}% rate 1gbit seed {seed + i}"
        )


def status(role):
    return json.loads(Path(role + ".json").read_text())


def ready():
    for _ in range(150):
        if any(p.poll() != None for p in procs):
            raise RuntimeError("see server.log and client.log")
        try:
            if status("server")["carriers"] == 8:
                return
        except (OSError, ValueError):
            pass
        time.sleep(0.1)
    raise TimeoutError("pool")


@contextmanager
def pair(native):
    global procs
    procs = []
    flag = str(native).lower()
    try:
        for role, extra, pre in [
            (
                "server",
                'cert="lab.pem"\nkey="lab.key"\nmap=["127.0.0.1:18080=127.0.0.1:19000"]',
                "",
            ),
            (
                "client",
                'name="lab.test"\nca="lab.pem"\npool=8\nallow=["127.0.0.1:19000"]',
                ns(),
            ),
        ]:
            Path(role + ".json").unlink(missing_ok=True)
            Path(role + ".toml").write_text(f'''role="{role}"
hub="10.77.0.1:18443"
token_file="secret"
version="2"
workers={int(os.environ[role])}
sessions=8
stripe={flag}
stripe_upload={flag}
status_file="{Path.cwd()}/{role}.json"
{extra}
''')
            if os.getenv("PIN"):
                pre += (
                    "taskset -c "
                    + os.environ["PIN"].split("/")[int(role == "client")]
                    + " "
                )
            with open(role + ".log", "a") as log:
                procs.append(
                    sp.Popen(
                        (
                            pre
                            + (
                                "unshare -m --propagation private bash ../cubic.sh "
                                if hidden
                                else ""
                            )
                            + f"target/release/wssmux {role} --config {role}.toml"
                        ).split(),
                        stdout=log,
                        stderr=log,
                        env={
                            **os.environ,
                            **({"LAB_AUX": "0"} if role == "server" else {}),
                            **(
                                {"LAB_RATE": str(Path("rate").resolve())}
                                if role == "client" and os.getenv("FEEDBACK")
                                else {}
                            ),
                        },
                    )
                )
            time.sleep(0.15)
        ready()
        yield
    finally:
        for p in procs:
            if p.poll() == None:
                p.kill()
            p.wait()


def metrics():
    a = [status(r) for r in ("server", "client")]
    return [
        sum(x[k] for x in a)
        for k in (
            "allocations",
            "runtime_tasks",
            "streams",
            "buffered_bytes",
            "striped",
            "duplex",
        )
    ]


def cpu():
    return sum(
        sum(map(int, Path(f"/proc/{p.pid}/stat").read_text().split()[13:15]))
        for p in procs
    ) / os.sysconf("SC_CLK_TCK")


def resources():
    rss = sock = threads = 0
    for p in procs:
        root = Path(f"/proc/{p.pid}")
        rss += int((root / "statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        threads += len(list((root / "task").iterdir()))
        for f in (root / "fd").iterdir():
            try:
                sock += os.readlink(f).startswith("socket:")
            except OSError:
                pass
    return rss / 1048576, sock, threads


def connect(n, small=False):
    left = []
    right = []
    for j in range(n):
        s = so.create_connection(
            ("127.0.0.1", 18080),
            10,
            source_address=(
                "127.0.0.3" if small == 3 else "127.0.0.2" if small else "127.0.0.1",
                0,
            ),
        )
        s.sendall(bytes([j]))
        t = listener.accept()[0]
        t.settimeout(15)
        assert t.recv(1) == bytes([j])
        left.append(s)
        right.append(t)
    return left, right


def counters():
    import re

    lines = sh("ss -Htin sport = :18443")
    return {
        p: sum(map(int, re.findall(r"bytes_(?:received|sent):(\d+)", x)))
        for p, x in re.findall(r"10\.77\.1\.2:(\d+).*?\n\s*([^\n]+)", lines)
    }


def drops():
    return [
        next(
            x["drops"]
            for x in json.loads(sh(pre + "tc -s -j qdisc show dev " + d))
            if x["kind"] == "netem"
        )
        for pre, d in [(mid(), "rb"), (mid(), "ra")]
    ]


def transport(method, window=0, cwnd=0):
    assert os.readlink("/proc/self/ns/net") != os.readlink("/proc/1/ns/net")
    cc = "cubic" if method in ("native", "seven") else "bbr"
    if os.getenv("LIGHT"):
        if method.startswith("fq"):
            sh(ns() + f"tc qdisc replace dev vb root fq maxrate {int(method[2:])}mbit")
        elif "qdisc fq " in sh(ns() + "tc qdisc show dev vb"):
            sh(ns() + "tc qdisc del dev vb root")
    global hidden
    hidden = cc == "cubic"
    for pre, d, i in [("", "va", 0), (ns(), "vb", 1)]:
        opt = " rto_min 60ms" if method == "quick" else ""
        if i == 0 and window:
            opt += f" window {window}"
        if i == 1 and cwnd:
            opt += f" cwnd lock {cwnd}"
        sh(pre + f"ip route replace default via 10.77.{i}.254" + opt)
    if window:
        assert f"window {window}" in sh("ip route show default")
    if cwnd:
        assert f"cwnd lock {cwnd}" in sh(ns() + "ip route show default")
    return cc


def tcpstats():
    # Counters from the download sender network namespace, including local endpoint sockets.
    out = {}
    for name in ["snmp", "netstat"]:
        lines = Path(f"/proc/{peer.pid}/net/{name}").read_text().splitlines()
        for a, b in zip(lines[::2], lines[1::2]):
            if a.startswith(("Tcp:", "TcpExt:")):
                out.update(zip(a.split()[1:], map(int, b.split()[1:])))
    return {
        k: out[k]
        for k in (
            "RetransSegs",
            "OutSegs",
            "TCPTimeouts",
            "TCPLossProbes",
            "TCPSackRecovery",
            "TCPSpuriousRTOs",
        )
    }


def tcpinfo(cc):
    import re

    for _ in range(4):
        lines = sh(ns() + "ss -Htin state established dport = :18443")
        records = [x.strip() for x in lines.splitlines() if "cwnd:" in x]
        if len(records) == 9 and sum(cc in x.split() for x in records) == (
            9 if cc == "cubic" else 8
        ):
            break
        time.sleep(0.01)
    assert len(records) == 9 and sum(cc in x.split() for x in records) == (
        9 if cc == "cubic" else 8
    ), [x[:40] for x in records]

    def field(x, k):
        m = re.search(r"(?:^| )" + k + r":([0-9.]+)", x)
        return float(m[1]) if m else 0

    return [
        [
            field(x, k)
            for k in ("cwnd", "rtt", "rto", "bytes_sent", "bytes_retrans", "notsent")
        ]
        + [x.split()[0]]
        for x in records
    ]


def snapshot():
    import re

    lines = sh(ns() + "ss -Htin state established dport = :18443")
    pairs = re.findall(r"10\.77\.1\.2:(\d+).*?\n\s*([^\n]+)", lines)

    def val(x, k):
        m = re.search(r"(?:^| )" + k + r":([0-9.]+)", x)
        return float(m[1]) if m else 0

    return {
        p: [x.split()[0]]
        + [
            val(x, k)
            for k in (
                "bytes_sent",
                "bytes_retrans",
                "cwnd",
                "rtt",
                "notsent",
                "snd_wnd",
            )
        ]
        for p, x in pairs
    }


def profile():
    def extract(proc):
        root = Path(f"/proc/{proc.pid}")
        stat = (root / "stat").read_text().split()
        ticks = os.sysconf("SC_CLK_TCK")
        val = dict(
            user=int(stat[13]) / ticks, kernel=int(stat[14]) / ticks, vol=0, forced=0
        )
        for t in (root / "task").iterdir():
            try:
                for line in (t / "status").read_text().splitlines():
                    if line.startswith("voluntary_ctxt_switches:"):
                        val["vol"] += int(line.split()[1])
                    if line.startswith("nonvoluntary_ctxt_switches:"):
                        val["forced"] += int(line.split()[1])
            except FileNotFoundError:
                pass
        for line in (root / "io").read_text().splitlines():
            k, v = line.split()
            if k in ("syscr:", "syscw:"):
                val[k[:-1]] = int(v)
        return val

    return [extract(p) for p in procs]


def offload(flag):
    import re

    out = {}
    for pre, d in [("", "va"), (ns(), "vb"), (mid(), "ra"), (mid(), "rb")]:
        host = d.startswith("v")
        gro = "on" if host and flag in ("rx", "all") else "off"
        tx = (
            "on"
            if host and (not splitter or d == "vb") and flag in ("tx", "all")
            else "off"
        )
        sh(pre + f"ethtool -K {d} gro {gro} gso {tx} tso {tx}")
        actual = sh(pre + f"ethtool -k {d}")
        out[d] = [
            re.search("^" + name + r": (on|off)", actual, re.M)[1]
            for name in [
                "generic-receive-offload",
                "generic-segmentation-offload",
                "tcp-segmentation-offload",
            ]
        ]
        assert out[d] == [gro, tx, tx], out
        if not host:
            sh(pre + f"tc qdisc add dev {d} clsact")
            sp.check_call(
                (pre + f"tc filter add dev {d} egress basic match").split()
                + ["meta(pkt_len gt 1514)", "action", "pass"]
            )
    return out


def netstats():
    import re

    out = []
    for dev in ["ra", "rb"]:
        stats = sh(mid() + f"tc -s filter show dev {dev} egress")
        large = re.search(r"Sent (\d+) bytes (\d+) pkt", stats)
        q = next(
            x
            for x in json.loads(sh(mid() + f"tc -s -j qdisc show dev {dev}"))
            if x["kind"] == "netem"
        )
        out.append([int(large[1]), int(large[2]), q["bytes"], q["packets"], q["drops"]])
    return out


def sample(duration):
    pids = ",".join(str(p.pid) for p in procs)
    Path("roles").write_text(pids)
    return sp.Popen(
        [
            "../prof",
            "record",
            "--no-buildid",
            "-o",
            "profile.data",
            "-F",
            "199",
            "-e",
            "cpu-clock",
            "-p",
            pids,
            "--",
            "sleep",
            str(duration - 1),
        ]
    )


def qsetup():
    q = os.getenv("Q", "none")
    if q in ("low16", "low64", "low256"):
        # Restrict only the isolated sender namespace created for this run.
        threshold = int(q[3:]) * 1024
        sh(ns() + f"sysctl -qw net.ipv4.tcp_notsent_lowat={threshold}")
        assert int(sh(ns() + "sysctl -n net.ipv4.tcp_notsent_lowat")) == threshold
        sh(ns() + "tc qdisc replace dev vb root fq limit 2048 flow_limit 256")
        assert qstate()["kind"] == "fq"
        return q
    if q.startswith("flow"):
        rate = int(q[4:])
        assert 130 <= rate <= 200
        sh(
            ns()
            + f"tc qdisc replace dev vb root fq limit 2048 flow_limit 256 maxrate {rate}mbit"
        )
        assert qstate()["kind"] == "fq"
        return q
    if q.startswith("cap"):
        rate = int(q[3:])
        assert 850 <= rate <= 1000
        sh(
            ns()
            + f"tc qdisc replace dev vb root handle 1: tbf rate {rate}mbit burst 64kb latency 25ms"
        )
        sh(
            ns()
            + "tc qdisc replace dev vb parent 1:1 handle 10: fq limit 2048 flow_limit 256"
        )
        assert qstate()["kind"] == "tbf"
        return q
    args = {
        "none": "",
        "fq": "fq limit 2048 flow_limit 256",
        "paced": "fq limit 2048 flow_limit 256 maxrate 220mbit",
        "codel": "fq_codel limit 2048 target 5ms interval 100ms",
    }[q]
    if args:
        sh(ns() + "tc qdisc replace dev vb root " + args)
    kind = qstate()["kind"]
    assert kind == dict(none="noqueue", fq="fq", paced="fq", codel="fq_codel")[q], (
        kind,
        q,
    )
    return q


def qstate():
    return json.loads(sh(ns() + "tc -s -j qdisc show dev vb"))[0]


def workers(method, first=False):
    out = []
    for j, proc in enumerate(procs):
        seen = {}
        for d in Path(f"/proc/{proc.pid}/task").iterdir():
            name = (d / "comm").read_text().strip()
            if name not in ("lab-io", "lab-tls", "wssmux-net"):
                continue
            tid = int(d.name)
            if first and "S" in method and "F" in method:
                os.sched_setaffinity(tid, {2 * j + int(name == "lab-io")})
            t = (d / "stat").read_text().split()
            seen[str(tid)] = [
                name,
                sorted(os.sched_getaffinity(tid)),
                int(t[13]),
                int(t[14]),
            ]
        if "S" in method:
            assert set(v[0] for v in seen.values()) == {"lab-io", "lab-tls"}, seen
        out.append(seen)
    return out
