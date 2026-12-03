"""Sum `brokkr check --timings` per-test lines by sweep.

Usage: python3 scripts/timing_by_sweep.py CHECK_OUTPUT_FILE
"""

import re
import sys
from collections import defaultdict

LINE = re.compile(r"^(?:\d+:)?\[run\]\s+([0-9.]+)s \[([a-z0-9-]+)\] (\S+)")


def main(path):
    total = defaultdict(float)
    count = defaultdict(int)
    slow = defaultdict(float)
    over_1s = []
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            m = LINE.match(raw)
            if not m:
                continue
            secs, sweep, name = float(m.group(1)), m.group(2), m.group(3)
            total[sweep] += secs
            count[sweep] += 1
            if secs >= 0.1:
                slow[sweep] += secs
            if secs >= 1.0:
                over_1s.append((secs, sweep, name))
    grand = sum(total.values())
    print(f"{'sweep':24} {'tests':>7} {'serial s':>9} {'>=0.1s s':>9}")
    for sweep in sorted(total, key=total.get, reverse=True):
        print(f"{sweep:24} {count[sweep]:7} {total[sweep]:9.1f} {slow[sweep]:9.1f}")
    print(f"{'TOTAL':24} {sum(count.values()):7} {grand:9.1f}")
    print()
    print("tests at or above 1s:")
    for secs, sweep, name in sorted(over_1s, reverse=True):
        print(f"  {secs:6.3f} {sweep:20} {name}")


if __name__ == "__main__":
    main(sys.argv[1])
