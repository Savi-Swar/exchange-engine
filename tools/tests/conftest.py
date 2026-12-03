import os
import shutil
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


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
