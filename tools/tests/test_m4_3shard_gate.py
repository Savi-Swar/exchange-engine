"""scripts/m4_3shard.py cool_down: waits until at most `limit` cores are busy or `cap_s`
passes, and records the limit, the cap, the last reading and whether the gate was met
(--gate / --gate-cap-s, bench/predictions/2026-12-17-bx-quiet-gate.md)."""

from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

import pytest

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


# -- the flags reach cool_down through main() and run_once, and the result records them --


class Stop(BaseException):
    """Stops main() like an external stop: since the 2026-12-24 addendum of
    bench/predictions/2026-12-24-m4-grpc-quiet.md main() records any Exception from a
    run as a failed row and goes on, so the stop must not be an Exception."""


class FakeShard:
    pid = 1

    def send_signal(self, sig):
        pass

    def wait(self, timeout=None):
        return 0


def stub_run(monkeypatch, tmp_path):
    """main() up to the cool-down: no servers start; cool_down records its arguments and
    stops the run, and so does machine() (reached only without a cool-down)."""
    seen = []

    def fake_cool_down(*args, **kw):
        seen.append((args, kw))
        raise Stop

    def no_machine(ours):
        raise Stop

    monkeypatch.setattr(runner.subprocess, "Popen", lambda *a, **k: FakeShard())
    monkeypatch.setattr(runner, "free_port", lambda: 1)
    monkeypatch.setattr(runner, "wait_port", lambda port, proc, timeout=20: None)
    monkeypatch.setattr(runner, "listening", lambda port: [])
    monkeypatch.setattr(runner, "cool_down", fake_cool_down)
    monkeypatch.setattr(runner, "machine", no_machine)
    (tmp_path / "in.bin").write_bytes(b"")
    base = ["--build", str(tmp_path), "--input", str(tmp_path / "in.bin"),
            "--out", str(tmp_path / "out.json"), "--repeat", "1"]  # fmt: skip
    return seen, base


def called_with(seen):
    ((args, kw),) = seen
    names = ("limit", "cap_s")
    return {**dict(zip(names, args, strict=False)), **kw}


def test_gate_flags_reach_cool_down(monkeypatch, tmp_path):
    seen, base = stub_run(monkeypatch, tmp_path)
    with pytest.raises(Stop):
        runner.main(base + ["--gate", "0.5", "--gate-cap-s", "600"])
    assert called_with(seen) == {"limit": 0.5, "cap_s": 600}


def test_gate_defaults_are_1_5_cores_and_180_s(monkeypatch, tmp_path):
    seen, base = stub_run(monkeypatch, tmp_path)
    with pytest.raises(Stop):
        runner.main(base)
    assert called_with(seen) == {"limit": 1.5, "cap_s": 180}


def test_no_cool_down_skips_the_gate(monkeypatch, tmp_path):
    seen, base = stub_run(monkeypatch, tmp_path)
    with pytest.raises(Stop):
        runner.main(base + ["--no-cool-down", "--gate", "0.5"])
    assert seen == []


class Done:
    stdout = "1\n"


@pytest.mark.parametrize("flags, gate", [
    (dict(cool_down=True, gate=0.5, gate_cap_s=600.0), {"busy_cores": 0.5, "cap_s": 600.0}),
    (dict(cool_down=True, gate=1.5, gate_cap_s=180.0), {"busy_cores": 1.5, "cap_s": 180.0}),
    (dict(cool_down=False, gate=0.5, gate_cap_s=600.0), None)])  # fmt: skip
def test_the_result_records_the_gate(monkeypatch, flags, gate):
    monkeypatch.setattr(runner.subprocess, "run", lambda *a, **k: Done())
    monkeypatch.setattr(runner.platform, "platform", lambda: "test")
    a = argparse.Namespace(input=Path("in.bin"), symbols=24, rate=150000.0, warmup=30000,
                           mode="binary", loadgen_args=[], clients={}, **flags)  # fmt: skip
    assert runner.doc(a, [], [])["gate"] == gate
