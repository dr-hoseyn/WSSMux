import csv
import json
from statistics import mean
from pathlib import Path

from stats import parse, pct

D = Path(__file__).resolve().parent


def table(name, rows):
    if not rows:
        return
    with (D / (name + ".csv")).open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0])
        w.writeheader()
        w.writerows(rows)


screen = []
runs = []
windows = []
groups = {}
for f in sorted(D.glob("*.jsonl"), key=lambda path: path.name):
    r = parse(f)
    raw = [json.loads(line) for line in f.open()]
    data = [x for x in raw if "t" in x]
    meta = raw[1]
    assert len(raw[-1]["blocks"]) == 4 and min(raw[-1]["blocks"]) > 0
    assert {z[0] for x in data for z in x["rtt"]} == {0, 1}
    assert meta["duration"] <= r["seconds"] < meta["duration"] + 1
    assert all(flags == ["off"] * 3 for flags in meta["features"].values())
    assert any("ports" in x for x in data)
    assert all(
        sum(z[0] == "bbr" for z in x["ports"].values())
        == (0 if r["mode"] == "22c" else 8)
        for x in data
        if "ports" in x
    )
    r["rep"] = f.stem.split("_")[0]
    assert meta["off"] == "off" and meta["isolated_load"]
    r["queue"] = meta["q"]
    r["suites"] = " ".join(raw[-1].get("suites", []))
    mode = r["mode"]
    r["limit"] = meta["limits"][0] if meta["limits"] else 0
    if mode.startswith("22pife"):
        assert r["limit"] == (131072 if "B" in mode else 65536)
        bulk = [
            port
            for kind, *pair in meta["routes"]
            if kind == "bulk"
            for port in pair
            if port
        ]
        echo = [port for kind, port, _ in meta["routes"] if kind == "echo"]
        assert len(bulk) == len(set(bulk)) == 7
        assert len(echo) == 2 and echo[0] == echo[1] and echo[0] not in bulk
    q0, q1 = raw[-1]["queue"]
    r["qdrops"] = q1["drops"] - q0["drops"]
    r["qpackets"] = q1["packets"] - q0["packets"]
    r["fds"] = max(x["resources"][1] for x in data if "resources" in x)
    w0, w1 = raw[-1]["workers"]
    for j, key in enumerate(["server", "client"]):
        task = "wssmux-net"
        ids = [tid for tid, v in w0[j].items() if v[0] == task]
        if mode.startswith("22pife"):
            for core in (2 * j, 2 * j + 1):
                assert any(
                    w0[j][tid][1] == [core] and tid in w1[j] and w1[j][tid][1] == [core]
                    for tid in ids
                )
    a, b = raw[-1]["network"]
    r["large"] = sum(y[1] - x[1] for x, y in zip(a, b))
    assert r["large"] == 0, f
    r["netpackets"] = b[0][3] - a[0][3]
    r["drops"] = b[0][4] - a[0][4]
    r["wire_Mbps"] = (b[0][2] - a[0][2]) * 8 / 1e6 / r["seconds"]
    r["send_queue_MiB"] = mean(x["feedback"][3] for x in data) / 2**20
    r["guard_pct"] = 100 * mean(x["feedback"][-1] == "guard" for x in data)
    r["slowest_Mbps"] = min(raw[-1]["blocks"]) * 0.524288 / r["seconds"]
    r["sndbuf"] = max(meta.get("sendbuf", []), default=0)
    r["window"] = meta.get("window", 0)
    r["cwnd_route"] = meta.get("cwnd", 0)
    r["cwnd_max"] = max(
        p[3] for x in data for p in x.get("ports", {}).values() if p[1] > 1_000_000
    )
    r["snd_wnd_max"] = max(
        (
            p[6]
            for x in data
            for p in x.get("ports", {}).values()
            if p[0] == "bbr" and len(p) > 6 and p[1] > 1_000_000
        ),
        default=0,
    )
    if r["window"]:
        # A route metric and the peer's scaled advertised window are distinct.
        assert r["snd_wnd_max"] > 0, f
    if "-W" in mode:
        assert r["window"] == 1024 * int(mode.split("-W")[1].split("-")[0])
    if mode.endswith("-R"):
        assert all(x["feedback"][-1] in ("guard", "open") for x in data)
    r["cs"] = r["vol"] + r["forced"]
    r["cs_GiB"] = r["cs"] * r["seconds"] / r["GiB"]
    r["retrans"] = data[-1]["stats"]["RetransSegs"]
    prev = 0.0
    blocks = 0
    cpu = 0
    vals = []
    for i in range(5, int(meta["duration"]) + 1, 5):
        x = (
            min(data, key=lambda x: abs(x["t"] - i))
            if i < meta["duration"]
            else data[-1]
        )
        dt = x["t"] - prev
        now = sum(x["counts"])
        speed = (now - blocks) * 0.524288 / dt
        used = (x["cput"] - cpu) / dt
        vals.append(speed)
        windows.append(dict(name=f.stem, end=i, seconds=dt, Mbps=speed, cores=used))
        prev = x["t"]
        blocks = now
        cpu = x["cput"]
    r["min5"] = min(vals)
    r["over5"] = sum(x > 900 for x in vals)
    r["n5"] = len(vals)
    if f.name.startswith(("scan", "sw", "prof", "try", "test")):
        screen.append(r)
        continue
    runs.append(r)
    groups.setdefault((meta["duration"], r["queue"], r["loss"], r["mode"]), []).append(
        (r, [z[2] for x in data for z in x["rtt"]])
    )
if runs:
    has_followup = any(r["mode"] == "22pifeC-W1024-R" for r in runs)
    for rep in {x["rep"] for x in runs}:
        modes = [x["mode"] for x in runs if x["rep"] == rep]
        if has_followup:
            assert modes.count("22pifeC-W1024-R") == 1, rep
            modes.remove("22pifeC-W1024-R")
        assert len(modes) == len(set(modes)) == 3 and {"22Nc", "22pifeaB"} <= set(
            modes
        ), rep
table("windows", windows)
table("screen", screen)
for r in runs:
    ref = next(x for x in runs if x["rep"] == r["rep"] and x["mode"] == "22Nc")
    assert (
        ref["seed"] == r["seed"]
        and ref["loss"] == r["loss"]
        and ref["queue"] == r["queue"]
    )
    r["delta"] = 100 * (r["p99"] / ref["p99"] - 1)
    r["latency"] = int(r["delta"] <= 10)
    r["budget"] = int(r["cores"] < 4)
    r["speed"] = int(r["Mbps"] > 900)
    r["passed"] = r["speed"] * r["budget"] * r["latency"]
    r["stable"] = int(r["passed"] and r["min5"] > 900)
table("runs", runs)
summary = []
for (duration, off, loss, mode), items in sorted(groups.items()):
    a = [x[0] for x in items]
    total = lambda k: sum(x[k] for x in a)
    row = dict(
        duration=duration,
        queue=off,
        loss=loss,
        mode=mode,
        n=len(a),
        Mbps=total("GiB") * 8589.934592 / total("seconds"),
        min5=min(x["min5"] for x in a),
        p99=pct(sum([x[1] for x in items], [])),
        samples=total("samples"),
        rss=max(x["rss"] for x in a),
    )
    for k in (
        "cores",
        "cs",
        "user",
        "kernel",
        "client",
        "server",
        "syscr",
        "syscw",
        "vol",
        "forced",
        "wire_Mbps",
        "send_queue_MiB",
        "guard_pct",
        "slowest_Mbps",
    ):
        row[k] = sum(x[k] * x["seconds"] for x in a) / total("seconds")
    for k in ("cores", "cs"):
        row[k + "_GiB"] = row[k] * total("seconds") / total("GiB")
    for k in (
        "qdrops",
        "qpackets",
        "large",
        "netpackets",
        "drops",
        "retrans",
        "budget",
        "speed",
        "latency",
        "passed",
        "stable",
        "over5",
        "n5",
    ):
        row[k] = total(k)
    summary.append(row)
for r in summary:
    ref = next(
        x
        for x in summary
        if x["duration"] == r["duration"]
        and x["queue"] == r["queue"]
        and x["loss"] == r["loss"]
        and x["mode"] == "22Nc"
    )
    r["delta"] = 100 * (r["p99"] / ref["p99"] - 1)
    print(
        *(
            round(v, 2) if isinstance(v, float) else v
            for v in [
                r[k]
                for k in [
                    "duration",
                    "queue",
                    "loss",
                    "mode",
                    "Mbps",
                    "min5",
                    "p99",
                    "delta",
                    "cores",
                    "cs",
                    "large",
                    "latency",
                    "passed",
                    "over5",
                    "n5",
                ]
            ]
        )
    )
table("summary", summary)
