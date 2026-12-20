"""Wait for a live WSSMux publisher to report a warm data pool twice."""
import argparse
import json
import subprocess
import sys
import time


def wait(binary, config, minimum, timeout):
    deadline = time.monotonic() + timeout
    previous = None
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            result = subprocess.run([binary, "ready", "--config", config],
                                    capture_output=True, timeout=min(remaining, 5))
            status = json.loads(result.stdout) if result.returncode == 0 else None
        except (ValueError, subprocess.TimeoutExpired):
            status = None
        if not (isinstance(status, dict) and status.get("wssmux") is True
                and status.get("state") == "running"
                and all(type(status.get(key)) is int and status[key] >= 0
                        for key in ("pid", "unix", "reconnects", "carriers"))
                and status["carriers"] >= minimum):
            previous = None
        else:
            if (previous and previous["pid"] == status["pid"]
                    and previous["reconnects"] == status["reconnects"]
                    and previous["unix"] < status["unix"]
                    and time.monotonic() < deadline):
                return status["carriers"]
            previous = status
        time.sleep(max(0, min(.5, deadline - time.monotonic())))
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="/usr/local/bin/wssmux")
    parser.add_argument("--config", required=True)
    parser.add_argument("--minimum", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()
    if not 1 <= args.minimum <= 1024 or not 1 <= args.timeout <= 3600:
        parser.error("minimum must be 1..1024 and timeout must be 1..3600 seconds")
    try:
        count = wait(args.binary, args.config, args.minimum, args.timeout)
    except OSError as error:
        parser.error(str(error))
    if count is None:
        print(f"did not confirm {args.minimum} live carriers in {args.timeout}s", file=sys.stderr)
        return 1
    print(f"warm pool: {count} carriers")
    return 0


if __name__ == "__main__":
    sys.exit(main())
