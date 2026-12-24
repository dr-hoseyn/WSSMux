"""Cross-check server LABMAP lines against client pacing samples in run order."""

import json
import sys
from collections import Counter
from pathlib import Path


def verify(lines, runs):
    assignments = iter(line.split() for line in lines if line.startswith("LABMAP "))
    count = 0
    for run in runs:
        if run["mode"] not in ("lanes", "redistribute", "reserve"):
            continue
        n = int(run["id"][2])
        group = [next(assignments, None) for _ in range(n + 4)]
        if None in group:
            raise ValueError("incomplete carrier assignments")
        echoes = Counter(a for _, kind, a, _ in group if kind == "echo")
        bulk = [
            port
            for _, kind, a, b in group
            if kind == "bulk"
            for port in (a, b)
            if port != "0"
        ]
        if sorted(echoes.values()) != [2, 2] or not set(echoes).isdisjoint(bulk):
            raise ValueError("interactive carrier isolation failed")
        if len(set(bulk)) != min(2 * n, 6) or len(bulk) != len(set(bulk)):
            raise ValueError("unexpected bulk assignments")
        limited = {port for c in run["control"] for port in c["limits"]}
        if limited != set(bulk):
            raise ValueError("pacing and bulk sockets differ")
        if run["mode"] in ("redistribute", "reserve"):
            expected = sorted((a, b) for _, kind, a, b in group if kind == "bulk")
            initial = run["control"][0]["ports"]
            for sample in run["control"]:
                caps = sample["limits"]
                ports = [str(p) for p in sample["ports"]]
                if (
                    len(ports) != 6
                    or sample["ports"] != initial
                    or sorted(
                        [
                            (ports[0], ports[1]),
                            (ports[2], ports[3]),
                            (ports[4], "0"),
                            (ports[5], "0"),
                        ]
                    )
                    != expected
                    or min(caps.values(), default=0) <= 0
                    or set(caps) != set(bulk)
                    or set(ports) != set(bulk)
                    or sum(caps.values()) > sample["budget"]
                    or any(caps[ports[i]] != caps[ports[i + 1]] for i in (0, 2))
                ):
                    raise ValueError("invalid redistributed caps")
        count += 1
    if next(assignments, None) is not None or not count:
        raise ValueError("unmatched assignments or missing trials")
    return count


if __name__ == "__main__":
    records = (
        json.loads(line)
        for name in sys.argv[2:]
        for line in Path(name).read_text().splitlines()
    )
    print(
        verify(Path(sys.argv[1]).read_text().splitlines(), records),
        "verified lane trials",
    )
