"""Sample a WSMux status file locally. Only aggregate counters reach stdout."""

import argparse
import json
import sys
import time
from pathlib import Path

FIELDS = [
    "unix",
    "role",
    "state",
    "connections",
    "carriers",
    "current_carriers",
    "recovering_carriers",
    "retiring_carriers",
    "reconnects",
    "switches",
    "data_fallbacks",
    "carrier_resumes",
    "resume_attempts",
    "resume_failures",
    "replay_stalls",
    "slow_probe_recoveries",
    "slow_ack_recoveries",
    "slow_carrier_writes",
    "slow_first_replies",
    "control_timeout",
    "data_timeout",
    "queue_full",
    "standby_opened",
    "standby_taken",
    "repair_verification_ms",
    "repair_grace_ms",
    "repair_cancelled",
    "migration_queue_ms",
    "migration_dial_ms",
    "migration_queue_timeouts",
    "migration_dial_timeouts",
    "assignment_us_max",
    "backend_us_max",
    "sent",
    "received",
]


COUNTERS = [
    "reconnects",
    "switches",
    "data_fallbacks",
    "carrier_resumes",
    "resume_attempts",
    "resume_failures",
    "replay_stalls",
    "slow_probe_recoveries",
    "slow_ack_recoveries",
    "slow_carrier_writes",
    "slow_first_replies",
    "control_timeout",
    "data_timeout",
    "queue_full",
    "standby_opened",
    "standby_taken",
    "repair_verification_ms",
    "repair_grace_ms",
    "repair_cancelled",
    "migration_queue_ms",
    "migration_dial_ms",
    "migration_queue_timeouts",
    "migration_dial_timeouts",
]


def changes(previous, row):
    # A reset or service restart starts a new baseline, never a negative rate.
    if previous is None:
        return {"baseline": True}
    keys = [k for k in COUNTERS if k in previous and k in row]
    if (
        previous.get("role") != row.get("role")
        or row["unix"] < previous["unix"]
        or any(row[k] < previous[k] for k in keys)
    ):
        return {"baseline": True}
    return {k: row[k] - previous[k] for k in keys if row[k] > previous[k]}


def event_for(previous, row):
    delta = changes(previous, row)
    event = {"unix": row["unix"], "role": row["role"], "changes": delta}
    if delta.get("baseline") and "state" in row:
        event["state"] = {"state": row["state"]}
    if not delta.get("baseline"):
        # This is the interval between observed status timestamps. It
        # includes observer stalls, publication delays and clock changes.
        for key in ("state", "carriers", "current_carriers", "recovering_carriers", "retiring_carriers"):
            if key in previous and key in row and previous[key] != row[key]:
                event.setdefault("state", {})[key] = row[key]
        gap = row["unix"] - previous["unix"]
        if gap > 3:
            event["sample_gap_s"] = gap
        if "last_delay" in row and row["last_delay"] != previous.get("last_delay"):
            event["last_delay"] = row["last_delay"]
    return event if delta or "state" in event or "sample_gap_s" in event or "last_delay" in event else None


def sample(path):
    status = json.loads(path.read_bytes())
    if not isinstance(status, dict) or status.get("protocol") != "wsmux":
        raise ValueError("expected WSMux status")
    if not isinstance(status.get("unix"), int) or status.get("role") not in (
        "client",
        "server",
    ):
        raise ValueError("invalid timestamp or role")
    result = {k: status[k] for k in FIELDS if k in status}
    delay = status.get("last_delay")
    if delay:
        result["last_delay"] = {k: delay[k] for k in ("kind", "ms", "unix_ms")}
    # PID reuse is common across container restarts. Keep identity private
    # and fall back to the PID for snapshots from older binaries.
    identity = (status.get("pid"), status.get("process_start_ticks"), status.get("status_instance"))
    return identity, result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("status", type=Path)
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument(
        "--events", action="store_true", help="show baseline, carrier state, delays, gaps and counter increases"
    )
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error("--seconds must be positive")
    end = time.monotonic() + args.seconds
    previous = None
    old_identity = None
    changed_at = time.monotonic()
    stale = False
    while time.monotonic() < end:
        try:
            identity, row = sample(args.status)
        except (OSError, ValueError, KeyError) as error:
            if previous is None:
                parser.error(str(error))
            print(type(error).__name__, file=sys.stderr)
        else:
            if identity != old_identity:
                previous = None
                old_identity = identity
            if row != previous:
                changed_at = time.monotonic()
                if stale:
                    previous = None
                    stale = False
                if args.events:
                    event = event_for(previous, row)
                    if event:
                        print(json.dumps(event, separators=(",", ":")), flush=True)
                else:
                    print(json.dumps(row, separators=(",", ":")), flush=True)
                previous = row
            elif args.events and not stale and time.monotonic() - changed_at > 3:
                stale = True
                print(json.dumps({"unix": row["unix"], "role": row["role"],
                                  "stale": True}), flush=True)
        time.sleep(1)


if __name__ == "__main__":
    main()
