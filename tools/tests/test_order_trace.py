"""The order trace (exchange_server --order-trace, loadgen --trace) and its report.

A hand-built trace of one order checks the report's joins and arithmetic: each hop
is the gap between two named records, and the hops add up to the RTT. A live
3-replica group with binary order entry checks that every order is attributed
from real records and that the hops that cannot be negative are not. The live test
is skipped unless the gRPC build exists.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess

import numpy as np
import pytest
from test_binary_replicated import LOADGEN, BinCluster
from test_replication import REPO, SERVER

spec = importlib.util.spec_from_file_location(
    "order_trace_report", REPO / "scripts" / "order_trace_report.py"
)
otr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(otr)


US = 1000  # ns


def write_server(path, recs):
    a = np.zeros(len(recs), otr.SERVER_DT)
    for k, (kind, typ, peer, sym, idx, seq, t) in enumerate(recs):
        t = tuple(x * US for x in t)  # the test's times are in microseconds
        a[k] = (kind, typ, peer, sym, idx, seq, t + (0,) * (5 - len(t)))
    head = np.array([otr.SERVER_MAGIC, otr.SERVER_DT.itemsize, len(a), 0], "<u8")
    path.write_bytes(head.tobytes() + a.tobytes())


def write_client(path, recs, warmup=0):
    a = np.array([(s, 0, q, t0 * US, t1 * US) for s, q, t0, t1 in recs], otr.CLIENT_DT)
    head = np.array([otr.CLIENT_MAGIC, otr.CLIENT_DT.itemsize, len(a), warmup], "<u8")
    path.write_bytes(head.tobytes() + a.tobytes())


def test_one_order_hop_by_hop(tmp_path):
    EN, OU, IN, HA, FL = otr.ENTRY, otr.OUT, otr.IN, otr.HANDLE, otr.FLUSH
    A, R = otr.APPEND, otr.APPEND_RESP
    # Order (symbol 3, seq 0) is entry 7. Leader is replica 1; follower 0 answers
    # first (its answer commits), follower 2 later. Times are distinct so a wrong
    # join shows as a wrong hop.
    write_client(tmp_path / "lg.bin", [(3, 0, 1000, 3000)])
    leader = [
        (EN, 0, 0, 3, 7, 0, (1010, 1030, 2500, 2540)),
        # appends carrying entries 6..7 to followers 0 and 2, produced at 1030
        (OU, A, 0, 0, 7, 2, (1030, 1100, 1150)),
        (OU, A, 2, 0, 7, 2, (1030, 1120, 1170)),
        # follower 0's answer: produced 1400, received 2300, taken by pass 2500
        (IN, R, 0, 0, 7, 0, (1400, 2300)),
        (HA, R, 0, 0, 7, 0, (2300, 2500)),
        # follower 2's answer arrives later in the same pass: not the committing one
        (IN, R, 2, 0, 7, 0, (1450, 2400)),
        (HA, R, 2, 0, 7, 0, (2400, 2500)),
        (FL, 0, 0, 3, 0, 1, (2600, 2650)),
    ]
    f0 = [
        (IN, A, 1, 0, 7, 2, (1030, 1200)),
        (HA, A, 1, 0, 7, 2, (1200, 1260)),
        (OU, R, 1, 0, 7, 0, (1400, 1500, 1520)),
    ]
    f2 = [
        (IN, A, 1, 0, 7, 2, (1030, 1250)),
        (HA, A, 1, 0, 7, 2, (1250, 1300)),
        (OU, R, 1, 0, 7, 0, (1450, 1600, 1610)),
    ]
    for name, recs in (("r0", f0), ("r1", leader), ("r2", f2)):
        write_server(tmp_path / f"{name}.bin", recs)
    out = otr.report(tmp_path / "lg.bin", [tmp_path / f"r{i}.bin" for i in range(3)])
    assert out["leader"] == 1 and out["attributed"] == 1 and out["missing"] == {}
    assert out["hops_sum_to_rtt"] and out["committed_by"] == {"0": 1}
    got = out["worst"][0]
    want = {
        "rtt_us": 2000,
        "to_leader": 10,  # 1000 -> 1010
        "queue": 20,  # -> 1030
        "leader_hold": 70,  # -> 1100 (write to follower 0 starts)
        "leader_write": 50,  # -> 1150
        "to_follower": 50,  # -> 1200
        "follower_wake": 60,  # -> 1260
        "follower_hold": 240,  # -> 1500
        "follower_write": 20,  # -> 1520
        "to_leader_ack": 780,  # -> 2300
        "leader_wake": 200,  # -> 2500
        "apply": 40,  # -> 2540
        "to_worker": 60,  # -> 2600
        "send": 50,  # -> 2650
        "to_client": 350,  # -> 3000
    }
    assert {k: round(v) for k, v in got.items()} == want


def test_an_order_with_no_entry_is_counted_not_attributed(tmp_path):
    write_client(tmp_path / "lg.bin", [(3, 0, 1000, 3000), (3, 1, 1100, 3100)], warmup=0)
    write_server(tmp_path / "r0.bin", [(otr.ENTRY, 0, 0, 3, 7, 5, (1, 2, 3, 4))])
    write_server(tmp_path / "r1.bin", [])
    out = otr.report(tmp_path / "lg.bin", [tmp_path / "r0.bin", tmp_path / "r1.bin"])
    assert out["orders"] == 2 and out["attributed"] == 0
    assert out["missing"] == {"entry": 2}


# Hops that are the gap between two events on one thread, or across a hand-over
# that happens strictly after: never negative. The transits (to_follower,
# to_leader_ack, to_client) and to_worker are measured against the end of a
# write call or the start of a take, which the other side can beat.
NON_NEGATIVE = [
    "to_leader",
    "queue",
    "leader_hold",
    "leader_write",
    "follower_wake",
    "follower_hold",
    "follower_write",
    "leader_wake",
    "apply",
    "send",
]


@pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")
def test_live_group_every_order_attributed(tmp_path):
    c = BinCluster(tmp_path, extra=["--order-trace"])
    try:
        lead = c.leader()
        out = tmp_path / "lg.json"
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{c.bports[lead]}",
                "--input",
                str(REPO / "fixtures" / "flow_20k.bin"),
                "--count",
                "4000",
                "--warmup",
                "500",
                "--mode",
                "binary",
                "--rate",
                "4000",
                "--trace",
                str(tmp_path / "lg-trace.bin"),
                "--json",
                str(out),
            ],
            capture_output=True,
            timeout=120,
        )
        lg = json.loads(out.read_text()) if out.exists() else {}
        assert r.returncode == 0, (r.stderr.decode()[-2000:], lg)
        assert lg["errors"] == 0 and lg["status_frames"] == 0, lg
        c.wait_converged(timeout=20)
    finally:
        killed = c.stop()  # SIGTERM: each replica writes its trace on the way out
    assert not killed, killed
    files = [tmp_path / f"r{i}" / "order-trace.bin" for i in range(3)]
    for i, f in enumerate(files):
        assert f.is_file(), (i, c.diagnose())
    rep = otr.report(tmp_path / "lg-trace.bin", files)
    assert rep["leader"] == lead
    assert rep["records_dropped"] == [0, 0, 0]
    # loadgen counts warmup per connection (500 over the flow's symbols); the trace
    # keeps the same orders.
    assert rep["orders"] == lg["rtt"]["count"], (rep["orders"], lg["rtt"])
    assert rep["attributed"] == rep["orders"] and rep["missing"] == {}, rep["missing"]
    assert rep["hops_sum_to_rtt"]
    client, head = otr.read(tmp_path / "lg-trace.bin", otr.CLIENT_MAGIC, otr.CLIENT_DT)
    reps = [otr.read(f, otr.SERVER_MAGIC, otr.SERVER_DT)[0] for f in files]
    # the replicated path records its own hops; the unreplicated Serve kind (6, PR 194)
    # never appears in a replica's trace
    assert all(not (x["kind"] == 6).any() for x in reps), [np.unique(x["kind"]) for x in reps]
    a = otr.attribute(client, head[3], reps)
    for h in NON_NEGATIVE:
        assert np.nanmin(a["hops"][h]) >= 0, (h, np.nanmin(a["hops"][h]))
