"""Audit automatic role transitions against peer mappings and receiver counts."""

import json
import sys
from pathlib import Path


def pinned_ports(lines, auto, n=4):
    rows = sorted(
        tuple(map(int, line.split()[1:]))
        for line in lines
        if line.startswith("LABPIN ")
    )
    if [row[0] for row in rows] != list(range(n)):
        raise ValueError("invalid pinned flow IDs")
    ports = []
    for i, main, side in rows:
        if main <= 0 or (side != 0) != (i < (3 if auto else 2)):
            raise ValueError("wrong pinned pair")
        ports.append(main)
        if side:
            ports.append(side)
    if len(ports) != len(set(ports)):
        raise ValueError("duplicate pinned port")
    return ports


def bulk_ports(lines):
    if len(lines) != 4 or [a[3] == "0" for a in lines] != [False, False, False, True]:
        raise ValueError("expected three pairs and one single")
    ports = [
        int(p) for _, kind, x, y in lines if kind == "bulk" for p in (x, y) if p != "0"
    ]
    if len(set(ports)) != 7:
        raise ValueError("expected seven distinct bulk carriers")
    return ports


def check_trace(samples, port):
    last = "seven"
    quiet = 0
    entered = 0
    for s in samples:
        mode = s["mode"]
        if s["port"] != port:
            raise ValueError("unexpected companion port")
        if mode != last:
            if (last, mode) not in {
                ("seven", "drain"),
                ("drain", "six"),
                ("six", "release"),
                ("release", "seven"),
            }:
                raise ValueError("invalid state transition")
            if mode == "seven" and s["mask"]:
                raise ValueError("spare user still active")
            if mode == "six":
                entered += 1
                if quiet < 1 or s["queued"] is None or s["queued"] >= 4096:
                    raise ValueError("incomplete queue drain")
        if str(port) in s.get("limits", {}) or (mode != "six" and s.get("limits")):
            raise ValueError("unexpected socket limit")
        quiet = (
            quiet + 1
            if mode == "drain"
            and last == "drain"
            and s["queued"] is not None
            and s["queued"] < 4096
            else 0
        )
        last = mode
    return entered


def verify(lines, stems, *, report_invalid=False):
    mappings = iter(line.split() for line in lines if line.startswith("LABMAP "))
    count = events = 0
    for stem in stems:
        a, b = (Path(f"{stem}{i}.jsonl").read_text().splitlines() for i in (0, 1))
        for left, right in zip(a, b, strict=True):
            client, server = json.loads(right), json.loads(left)
            if client["mode"] != "auto":
                continue
            if (client["at"], client["id"]) != (server["at"], server["id"]):
                raise ValueError("mismatched trial")
            group = [next(mappings) for _ in range(10)]
            if client["errors"] or server["errors"]:
                if not report_invalid:
                    raise ValueError("errored trial")
                print("Excluded failed trial", stem, client["id"], file=sys.stderr)
                continue
            try:
                if "pins" in server:
                    bulk = server["pins"]
                    pairs = [
                        (int(x), int(y)) for _, kind, x, y in group if kind == "bulk"
                    ]
                    if (
                        len(bulk) != 7
                        or len(set(bulk)) != 7
                        or sorted(pairs)
                        != sorted(
                            [(bulk[i], bulk[i + 1]) for i in (0, 2, 4)] + [(bulk[6], 0)]
                        )
                    ):
                        raise ValueError("pinned roles differ from assignment log")
                else:
                    bulk = bulk_ports(group[:4])
            except ValueError as exc:
                if not report_invalid:
                    raise
                print("Excluded", stem, client["id"], exc, file=sys.stderr)
                continue
            echo = [int(x) for _, kind, x, _ in group if kind == "echo"]
            port = bulk[5]
            if (
                len(echo) != 6
                or echo.count(port) != 2
                or set(bulk).intersection(echo) != {port}
                or len(set(echo)) != 2
            ):
                raise ValueError("unexpected role assignment")
            transitions = check_trace(client["control"], port)
            if transitions and not server["alternate"]:
                raise ValueError("missing alternate responses")
            events += transitions
            count += 1
    if next(mappings, None) or not count:
        raise ValueError("unmatched mappings")
    return count, events


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--report-invalid", action="store_true")
    parser.add_argument("maps", type=Path)
    parser.add_argument("stems", nargs="+")
    args = parser.parse_args()
    print(
        verify(
            args.maps.read_text().splitlines(),
            args.stems,
            report_invalid=args.report_invalid,
        )
    )
