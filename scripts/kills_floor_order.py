#!/usr/bin/env python3
"""The shared-disk floor run's arm order for one runner: a Latin square by RUN mod 3.

    scripts/kills_floor_order.py RUN      -> "sync async short short async sync"

The six scored blocks follow it; the three kill-free blocks follow its first three.
"""

import sys

SQUARE = (
    ("sync", "async", "short", "short", "async", "sync"),
    ("async", "short", "sync", "sync", "short", "async"),
    ("short", "sync", "async", "async", "sync", "short"),
)


def order(run: int) -> tuple[str, ...]:
    if run < 0:
        raise ValueError(f"run must be >= 0, got {run}")
    return SQUARE[run % 3]


if __name__ == "__main__":
    print(" ".join(order(int(sys.argv[1]))))
