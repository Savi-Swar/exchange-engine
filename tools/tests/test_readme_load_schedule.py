"""README labels every committed auction result whose gRPC load generator sent in bursts.

`auction_loadgen`'s gRPC mode sent each thread's calls on one shared schedule until
`--schedule even` existed (2026-12-23): T threads sent together, a burst of T calls every
T / R s. Each README passage quoting such a result says so, with that run's thread count
(declared in readme-numbers.json from the result's own config). These phrases pin the
wording so an edit cannot drop a label.
"""

from __future__ import annotations

import re
from pathlib import Path

README = Path(__file__).resolve().parents[2] / "README.md"

LABELS = [
    # headline table: the gRPC row and the binary row's gRPC comparison
    "Load generator sending in bursts of its thread count (`--schedule burst`) |",
    "The gRPC comparison's load generator sent in bursts of its thread count "
    "(`--schedule burst`) |",
    # the generated auction block (auction-bench, 64 threads)
    "Load schedule of the gRPC rows above: `auction_loadgen` ran its default "
    "`--schedule burst`, so its threads sent together, in bursts of 64 calls (its thread "
    "count), one burst every `T / R` s, not one call every `1 / R`; `--schedule even` "
    "spaces them.",
    # the ceiling run (auction_ceiling.py)
    "Its load generator sent in bursts of its thread count (`--schedule burst`), with 16 "
    "threads, 64 threads and 256 threads.",
    # the callback A/B and its unscored thread cell
    "In both arms the load generator sent in bursts of its 64 threads (`--schedule burst`).",
    "These runs, too, sent in bursts of the thread count (`--schedule burst`), with 64 "
    "threads, 128 threads and 256 threads.",
    # EBA1: the binary sender is not bursty by thread; its gRPC rows were
    "The binary client does not send in bursts of a thread count: one sender thread writes "
    "whatever is due every tick (`--tick-us 50`). The gRPC rows of those jobs did: bursts "
    "of 64 calls (`--schedule burst`).",
]


def test_every_bursty_grpc_result_is_labelled():
    text = re.sub(r"\s+", " ", README.read_text())
    missing = [label for label in LABELS if label not in text]
    assert not missing, missing
