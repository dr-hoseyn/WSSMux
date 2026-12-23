import json, sys, math
from pathlib import Path


def pct(x):
    return sorted(x)[math.ceil(0.99 * len(x)) - 1]


def parse(f):
    a = [json.loads(l) for l in Path(f).read_text().splitlines()]
    assert a[-1]["complete"]
    meta = a[1]
    r = [x for x in a if "t" in x]
    dt = r[-1]["t"]
    gib = sum(a[-1]["blocks"]) / 16384
    costs = a[-1]["cost"]
    cpu = [(x["user"] + x["kernel"]) / dt for x in costs]
    lat = [z[2] for x in r for z in x["rtt"]]
    return dict(
        name=Path(f).stem,
        mode=meta["meta"],
        seed=meta["seed"],
        loss=meta["phases"][0],
        seconds=dt,
        GiB=gib,
        Mbps=gib * 8589.934592 / dt,
        p99=pct(lat),
        samples=len(lat),
        cores=sum(cpu),
        server=cpu[0],
        client=cpu[1],
        cpu_GiB=sum(cpu) * dt / gib,
        rss=max(x["resources"][0] for x in r if "resources" in x),
        **{k: sum(x[k] for x in costs) / dt for k in costs[0]},
    )


if __name__ == "__main__":
    for f in sys.argv[1:]:
        r = parse(f)
        print(
            r["name"],
            *[
                round(r[k], 2)
                for k in (
                    "Mbps",
                    "p99",
                    "cores",
                    "server",
                    "client",
                    "cpu_GiB",
                    "user",
                    "kernel",
                    "vol",
                    "syscw",
                )
            ],
        )
