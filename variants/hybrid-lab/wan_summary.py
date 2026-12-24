"""Summarize paired WAN driver JSONL. Pass file stems in trial order."""

import csv
import itertools
import json
import math
import sys
from pathlib import Path


def summarize(stem):
    server, client = (Path(f"{stem}{i}.jsonl").read_text().splitlines() for i in (0, 1))
    seen = {}
    rows = []
    for left, right in zip(server, client, strict=True):
        a, b = json.loads(left), json.loads(right)
        case = a["id"]
        if (case, a["at"]) != (b["id"], b["at"]) or not a["lat"]:
            raise ValueError("unpaired or missing latency")
        rep = seen.get(case, 0) + 1
        seen[case] = rep
        speed = a["trace"]
        bins = [(x + y) / 2 for x, y in zip(speed[::2], speed[1::2], strict=True)]
        lat = sorted(a["lat"])
        p99 = lat[math.ceil(0.99 * len(lat)) - 1]
        # The final observation is after the last bin and cannot affect this run.
        control = [c for c in b["control"][:-1] if isinstance(c, dict) and c["active"]]
        caps = [limit for c in control for limit in c.get("limits", {}).values()]
        users = [count * 8e-6 / len(bins) for count in a["users"]]
        phases = [
            c["mode"] for c in b["control"][:-1] if isinstance(c, dict) and "mode" in c
        ]
        cpu = a["cpu"] + b["cpu"]
        rows.append(
            {
                "trial": Path(stem).name,
                "case": case,
                "rep": rep,
                "mode": a["mode"],
                "seconds": len(bins),
                "six_samples": phases.count("six"),
                "return_count": sum(
                    left == "release" and right == "seven"
                    for left, right in itertools.pairwise(phases)
                ),
                "alternate_echoes": len(a.get("alternate", [])),
                "mbps": a["mbps"],
                "min_1s": round(min(bins), 2),
                "min_5s": round(
                    min(sum(bins[i : i + 5]) / 5 for i in range(len(bins) - 4)), 2
                ),
                "above_900": sum(x > 900 for x in bins),
                "cpu": round(cpu, 4),
                "with_load": round(cpu + a["harness"] + b["harness"], 4),
                "echoes": len(lat),
                "p99_ms": p99,
                "errors": len(a["errors"]) + len(b["errors"]),
                "min_rate": min((c["rate"] for c in control), default=""),
                "max_rate": max((c["rate"] for c in control), default=""),
                "min_lane_cap": min(caps, default=""),
                "max_lane_cap": max(caps, default=""),
                "slowest_user": round(min(users), 2),
                "fastest_user": round(max(users), 2),
                "peak_cgroup_mib": round(a["mib"] + b["mib"], 2),
                "pressure_samples": sum(
                    max(c["pressure"].values(), default=0) >= 1 for c in control
                ),
            }
        )
    for row in rows:
        ref = next(
            (
                x
                for x in rows
                if x["case"] == "0" + row["case"][1:] and x["rep"] == row["rep"]
            ),
            None,
        )
        if ref is None and not row["case"].endswith("v"):
            raise ValueError("missing stock reference")
        row["p99_delta_pct"] = (
            round(100 * (row["p99_ms"] / ref["p99_ms"] - 1), 2) if ref else ""
        )
        row["pass"] = (
            (
                row["above_900"] == row["seconds"]
                and row["with_load"] < 4
                and not row["errors"]
                and not ref["errors"]
                and row["p99_ms"] <= ref["p99_ms"] * 1.1
            )
            if ref
            else ""
        )
    return rows


if __name__ == "__main__":
    data = [row for prefix in sys.argv[1:] for row in summarize(prefix)]
    if not data:
        raise SystemExit("usage: wan_summary.py active shift steady guard")
    writer = csv.DictWriter(sys.stdout, fieldnames=data[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(data)
