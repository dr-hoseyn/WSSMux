import csv
import json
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
cpu_pair = []
for f in sorted(D.glob("*.jsonl")):
    r = parse(f)
    raw = [json.loads(line) for line in f.open()]
    data = [x for x in raw if "t" in x]
    meta = raw[1]
    assert len(raw[-1]["blocks"]) == 4 and min(raw[-1]["blocks"]) > 0
    assert {z[0] for x in data for z in x["rtt"]} == {0, 1}
    assert meta["duration"] <= r["seconds"] < meta["duration"] + 1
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
    q0, q1 = raw[-1]["queue"]
    r["qdrops"] = q1["drops"] - q0["drops"]
    r["qpackets"] = q1["packets"] - q0["packets"]
    r["fds"] = max(x["resources"][1] for x in data if "resources" in x)
    w0, w1 = raw[-1]["workers"]
    for j, key in enumerate(["server", "client"]):
        for task in ("lab-tls", "lab-io", "wssmux-net"):
            ids = [tid for tid, v in w0[j].items() if v[0] == task]
            if "S" in mode and task != "wssmux-net":
                assert ids
                mask = (
                    [2 * j + int(task == "lab-io")]
                    if "F" in mode
                    else [2 * j, 2 * j + 1]
                )
                assert all(
                    w0[j][tid][1] == mask
                    and (tid not in w1[j] or w1[j][tid][1] == mask)
                    for tid in ids
                )
            r[key + "_" + task] = (
                sum(
                    sum(w1[j][tid][2:]) - sum(w0[j][tid][2:])
                    for tid in ids
                    if tid in w1[j]
                )
                / meta["ticks"]
                / r["seconds"]
            )
    a, b = raw[-1]["network"]
    r["large"] = sum(y[1] - x[1] for x, y in zip(a, b))
    r["netpackets"] = b[0][3] - a[0][3]
    r["drops"] = b[0][4] - a[0][4]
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
    if r["rep"] in ("before", "after"):
        cpu_pair.append(r)
        continue
    if f.name.startswith(("scan", "sw", "prof", "try", "test")):
        screen.append(r)
        continue
    runs.append(r)
    groups.setdefault((meta["duration"], r["queue"], r["loss"], r["mode"]), []).append(
        (r, [z[2] for x in data for z in x["rtt"]])
    )
table("windows", windows)
table("screen", screen)
table("cpu_pair", cpu_pair)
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
        "server_lab-tls",
        "server_lab-io",
        "client_lab-tls",
        "client_lab-io",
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
