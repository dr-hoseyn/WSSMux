"""Show total line coverage and the delta to an available base report."""

from pathlib import Path
import sys


def line_coverage(path):
    totals = {"LH": 0, "LF": 0}
    for line in path.read_text(encoding="utf-8").splitlines():
        field, _, value = line.partition(":")
        if field in totals:
            totals[field] += int(value)
    if not totals["LF"]:
        raise ValueError(f"No instrumented lines in {path}")
    return 100 * totals["LH"] / totals["LF"]


if __name__ == "__main__":
    coverage = line_coverage(Path(sys.argv[1]))
    print(f"Rust line coverage **{coverage:.2f}%**")
    if len(sys.argv) > 2:
        base = Path(sys.argv[2])
        if base.is_file():
            print(f"\nBase **{line_coverage(base):.2f}%**, "
                  f"change **{coverage - line_coverage(base):+.2f} percentage points**.")
        else:
            print("\nNo coverage artifact was available for the exact base commit.")
