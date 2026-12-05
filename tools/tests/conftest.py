import os
import shutil
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]

# getpriority(PRIO_DARWIN_PROCESS, 0) is 1 when this process (or a parent) runs at
# background QoS, as `taskpolicy -b` and ~/Projects/bin/guarded run it. Background
# QoS coalesces timers (a 5 ms sleep wakes at a median of about 73 ms), so a test that
# asserts a latency bound measures the coalescing, not the code. Those tests carry
# @pytest.mark.timing and are checked where timers are not coalesced: Actions, or a
# local run with GUARDED_NO_BG=1 when no bench lock is held.
_PRIO_DARWIN_PROCESS = 4


def background_qos() -> bool:
    if sys.platform != "darwin":
        return False
    try:
        return os.getpriority(_PRIO_DARWIN_PROCESS, 0) == 1
    except OSError:
        return False


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "timing: asserts latency bounds; skipped under macOS background QoS"
    )


def pytest_collection_modifyitems(config, items):
    if not background_qos():
        return
    skip = pytest.mark.skip(
        reason="background QoS (taskpolicy -b) coalesces timers; latency bounds are "
        "checked on Actions or with GUARDED_NO_BG=1"
    )
    for item in items:
        if "timing" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def replay_bin() -> Path:
    env = os.environ.get("EXCHANGE_REPLAY")
    cands = [Path(env)] if env else []
    cands += [REPO / "build" / "src" / "replay" / "replay", REPO / "build" / "replay"]
    for c in cands:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    found = shutil.which("replay")
    if found:
        return Path(found)
    pytest.skip("replay binary not built (set EXCHANGE_REPLAY or build into ./build)")
