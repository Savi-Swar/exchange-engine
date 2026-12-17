"""scripts/m4_3shard.py cool_down: waits until at most `limit` cores are busy or `cap_s`
passes, and records the limit, the cap, the last reading and whether the gate was met
(--gate / --gate-cap-s, bench/predictions/2026-12-17-bx-quiet-gate.md)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


runner = load("m4_3shard")


class Clock:
    def __init__(self, readings):
        self.t, self.readings = 0.0, list(readings)

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s

    def cpubusy(self):
        return self.readings.pop(0) if len(self.readings) > 1 else self.readings[0]


def patch(monkeypatch, readings):
    c = Clock(readings)
    monkeypatch.setattr(runner.time, "monotonic", c.monotonic)
    monkeypatch.setattr(runner.time, "sleep", c.sleep)
    monkeypatch.setattr(runner, "cpubusy", c.cpubusy)
    return c


def test_waits_until_the_reading_is_at_or_under_the_limit(monkeypatch):
    patch(monkeypatch, [1.2, 0.9, 0.6, 0.5, 0.2])
    out = runner.cool_down(0.5, 600)
    assert out == {"waited_s": 15.0, "cpubusy": 0.5, "limit": 0.5, "cap_s": 600,
                   "quiet_gate_met": True}  # fmt: skip


def test_the_default_limit_is_unchanged(monkeypatch):
    patch(monkeypatch, [1.6, 1.5])
    out = runner.cool_down()
    assert out["limit"] == 1.5 and out["cap_s"] == 180 and out["cpubusy"] == 1.5
    assert out["quiet_gate_met"] is True


def test_gives_up_at_the_cap_and_says_the_gate_was_not_met(monkeypatch):
    patch(monkeypatch, [0.8])
    out = runner.cool_down(0.5, 60)
    assert out["quiet_gate_met"] is False and out["cpubusy"] == 0.8
    assert 60 <= out["waited_s"] <= 65


def test_no_reading_never_meets_the_gate(monkeypatch):
    patch(monkeypatch, [None])
    assert runner.cool_down(0.5, 10)["quiet_gate_met"] is False
