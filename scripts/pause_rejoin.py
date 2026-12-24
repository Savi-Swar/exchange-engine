"""Long-pause rejoin: SIGSTOP a follower for --pause seconds under light load,
SIGCONT it, and time (a) its first Info answer on its existing channel, (b) its
first Info answer on a brand-new channel, (c) its commit index reaching the
leader's commit index at the moment of SIGCONT. One JSON line per repeat.

  cd tools && uv run python ../scripts/pause_rejoin.py --pause 120 --repeat 5 \
      --modes md-snap,plain --out /tmp/pause.json

Modes: md-snap is the case first seen (2026-12-10, Mac): --snapshot-every 40 and an
open SubscribeMarketData stream on the follower, so it must install an image;
plain has neither (catch-up by log replay). Diagnostics only, not a test.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import grpc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools" / "tests"))
import test_replication as t  # noqa: E402

pb, rpc = t.pb, t.rpc


def fresh_info(addr: str, timeout: float):
    try:
        with grpc.insecure_channel(addr, t.FRESH) as ch:
            return rpc.ExchangeStub(ch).Info(pb.InfoRequest(), timeout=timeout)
    except grpc.RpcError:
        return None


def one(mode: str, pause: float, rate: float, deadline: float) -> dict:
    root = Path(tempfile.mkdtemp(prefix=f"pause-{mode}-"))
    extra = ["--snapshot-every", "40"] if mode == "md-snap" else []
    # The v1 Raft files, as the committed runs had (the server's default before
    # 2026-12-24), so a rerun keeps their arm.
    c = t.Cluster(root, extra=[*t.V1_FILES, *extra])
    for i in range(3):
        c.start(i)
    stop = threading.Event()
    sent = [0]
    call = None
    out: dict = {"mode": mode, "pause_s": pause, "rate": rate}
    try:
        leader = c.leader()
        follower = (leader + 1) % 3
        out.update(leader=leader, follower=follower)
        k0 = [1]

        def drive() -> None:
            nxt = time.time()
            while not stop.is_set():
                t.submit_following_leader(c, k0[0], start=leader)
                k0[0] += 1
                sent[0] += 1
                nxt += 1.0 / rate
                time.sleep(max(0.0, nxt - time.time()))

        th = threading.Thread(target=drive, daemon=True)
        th.start()
        time.sleep(2)
        c.wait_converged()
        if mode == "md-snap":
            call = c.stubs[follower].SubscribeMarketData(pb.MarketDataRequest())

            def drain() -> None:
                try:
                    for _ in call:
                        pass
                except grpc.RpcError:  # cancelled at the end of the run
                    pass

            threading.Thread(target=drain, daemon=True).start()
            time.sleep(0.5)
        c.procs[follower].send_signal(signal.SIGSTOP)
        time.sleep(pause)
        target = c.answer(leader).commit_index
        c.procs[follower].send_signal(signal.SIGCONT)
        t0 = time.time()
        got = {"old_channel_s": None, "new_channel_s": None, "caught_up_s": None}
        last = None
        while time.time() - t0 < deadline and None in got.values():
            el = round(time.time() - t0, 3)
            x = c.info(follower)
            if x is not None:
                last = (x.role, x.term, x.commit_index, x.snapshots_installed)
                if got["old_channel_s"] is None:
                    got["old_channel_s"] = el
                if got["caught_up_s"] is None and x.commit_index >= target:
                    got["caught_up_s"] = el
            if got["new_channel_s"] is None and fresh_info(c.addrs[follower], 0.5) is not None:
                got["new_channel_s"] = round(time.time() - t0, 3)
            time.sleep(0.05)
        out.update(got)
        out.update(target_commit=target, follower_last=last, orders_sent=sent[0])
        out["follower_alive"] = c.procs[follower].poll() is None
        if None in got.values():
            out["diagnose"] = c.diagnose()
        out["leader_after"] = c.answer(leader).commit_index
    finally:
        stop.set()
        if call is not None:
            call.cancel()
        try:
            for p in c.procs:  # a stopped follower would ignore SIGTERM
                if p is not None:
                    p.send_signal(signal.SIGCONT)
            c.stop()
        except Exception as e:  # noqa: BLE001
            out["stop_error"] = repr(e)
            for p in c.procs:
                if p is not None and p.poll() is None:
                    p.kill()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pause", type=float, default=120.0)
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--rate", type=float, default=20.0)
    ap.add_argument("--deadline", type=float, default=60.0)
    ap.add_argument("--modes", default="md-snap,plain")
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    cpu = platform.processor()
    if platform.system() == "Darwin":
        r = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
        )
        cpu = r.stdout.strip() or cpu
    if Path("/proc/cpuinfo").exists():
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    runs = []
    for r in range(a.repeat):
        for mode in a.modes.split(","):
            res = one(mode, a.pause, a.rate, a.deadline)
            res["repeat"] = r
            print(
                json.dumps({k: v for k, v in res.items() if k != "diagnose"}),
                flush=True,
            )
            if "diagnose" in res:
                print(res["diagnose"], flush=True)
            runs.append(res)
    if a.out:
        Path(a.out).write_text(
            json.dumps(
                {
                    "_source": "scripts/pause_rejoin.py",
                    "cpu_model": cpu,
                    "nproc": os.cpu_count(),
                    "pause_s": a.pause,
                    "rate": a.rate,
                    "deadline_s": a.deadline,
                    "runs": runs,
                },
                indent=1,
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
