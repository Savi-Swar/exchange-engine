"""cycle() and run_main() of the zone-loss harness against a fake cluster: kubectl,
the in-pod commands and the pod processes are replaced, the control flow is real."""

import argparse
import json
import time

import pytest

from exchange_sdk import zoneloss as zl


class FakeStdout:
    def __init__(self, first: list[str], rest):
        self.first, self.rest = list(first), rest

    def readline(self) -> str:
        return self.first.pop(0) + "\n" if self.first else ""

    def __iter__(self):
        return iter(self.rest().splitlines(keepends=True))


class FakeProc:
    def __init__(self, first: list[str], rest):
        self.stdout = FakeStdout(first, rest)

    def communicate(self, timeout=None):
        return self.stdout.rest(), None

    def terminate(self):
        pass

    def kill(self):
        pass

    def wait(self, timeout=None):
        return 0


class Cluster:
    """Three replicas, one per zone; deleting the leader moves leadership on and leaves
    the replacement Pending until its node is uncordoned."""

    def __init__(self, catch_up: bool = True):
        self.zones = {"cp": "", "w0": "zone-a", "w1": "zone-b", "w2": "zone-c"}
        self.pods = {
            f"shard0-{i}": {
                "uid": f"u{i}-0",
                "home": f"w{i}",
                "node": f"w{i}",
                "ip": f"10.0.{i}.1",
                "ready": True,
            }
            for i in range(3)
        }
        self.leader, self.term = 0, 1
        self.cordoned: set[str] = set()
        self.deletes: list[tuple[float, int, int, int]] = []  # (t, victim, new leader, term before)
        self.ready_at: dict[str, float] = {}
        self.catch_up = catch_up
        self.t0 = time.time()

    # -- kubectl ------------------------------------------------------------
    def pod_json(self, name: str) -> dict:
        p = self.pods[name]
        conds = [{"type": "Ready", "status": "True" if p["ready"] else "False"}]
        conds.append(
            {"type": "PodScheduled", "status": "True"}
            if p["node"]
            else {
                "type": "PodScheduled",
                "status": "False",
                "reason": "Unschedulable",
                "message": "1 node(s) were unschedulable",
            }
        )
        return {
            "metadata": {"name": name, "uid": p["uid"]},
            "spec": {"nodeName": p["node"]},
            "status": {
                "phase": "Running" if p["node"] else "Pending",
                "podIP": p["ip"],
                "conditions": conds,
            },
        }

    def kubectl(self, *args, check=True, timeout=120):
        if args[:2] == ("get", "nodes"):
            if "json" in args:
                items = [
                    {"metadata": {"name": n, "labels": {"topology.kubernetes.io/zone": z}}}
                    for n, z in self.zones.items()
                ]
                return json.dumps({"items": items})
            return "NAME ZONE\n"
        if args[:2] == ("get", "pods"):
            if "json" in args:
                return json.dumps({"items": [self.pod_json(n) for n in self.pods]})
            return "NAME READY\n"
        if args[:2] == ("get", "pod"):
            if args[2] == "zclient":
                return json.dumps({"spec": {"nodeName": "cp"}})
            return json.dumps(self.pod_json(args[2]))
        if args[0] == "cordon":
            self.cordoned.add(args[1])
            return ""
        if args[0] == "uncordon":
            self.cordoned.discard(args[1])
            for name, p in self.pods.items():
                if p["node"] is None and p["home"] == args[1]:
                    i = int(name[-1])
                    p.update(node=p["home"], ip=f"10.0.{i}.{int(p['uid'].split('-')[1]) + 1}")
                    p["ready"] = True
                    self.ready_at[name] = time.time()
            return ""
        if args[0] == "delete":
            name = args[2]
            i = int(name[-1])
            p = self.pods[name]
            gen = int(p["uid"].split("-")[1]) + 1
            p.update(uid=f"u{i}-{gen}", node=None, ip=None, ready=False)
            new = (i + 1) % 3
            self.deletes.append((time.time(), i, new, self.term))
            self.leader, self.term = new, self.term + 1
            return ""
        if args[0] == "logs":
            return f"2026-12-08T00:00:00Z peer {args[1]} about shard0-0.shard0\nunrelated\n"
        if args[0] == "exec":
            return ""
        raise AssertionError(f"unexpected kubectl {args}")

    # -- in-pod commands ----------------------------------------------------
    def info(self, i: int) -> dict | None:
        p = self.pods[f"shard0-{i}"]
        if not p["ready"]:
            return None
        return {
            "role": "leader" if i == self.leader else "follower",
            "term": self.term,
            "leader": zl.REPLICAS[self.leader],
            "messages": 100,
            "last_seq": 100,
            "commit_index": 100,
        }

    def in_client(self, client_pod, *args, timeout=120):
        if args[0] == "info":
            return [self.info(i) for i in range(3)]
        if args[0] == "catchup":
            now = time.time()
            return {
                "t_sampled": now,
                "leader": self.leader,
                "target_commit": 100,
                "t_first_answer": now + 0.1,
                "t_first_named_leader": now + 0.5 if self.catch_up else None,
                "t_caught_up": now + 0.5 if self.catch_up else None,
                "polls": 3,
                "last": None,
            }
        raise AssertionError(f"unexpected in_client {args}")

    def start_watch(self, client_pod, seconds):
        def rest():
            t, victim, new, term = self.deletes[-1]
            samples = []
            for k in range(20):  # 50 ms apart; the new leader shows up at 0.25 s
                row = []
                for i in range(3):
                    if i == victim:
                        row.append(None)
                    elif k < 5:
                        row.append(["follower", term, zl.REPLICAS[victim], 100])
                    else:
                        row.append(
                            ["leader" if i == new else "follower", term + 1, zl.REPLICAS[new], 100]
                        )
                samples.append([t + 0.05 * k, row])
            return json.dumps(samples) + "\n"

        return FakeProc(["WATCHING"], rest)

    def start_dns_probe(self, survivor, name, seconds):
        def rest():
            victim = f"shard0-{self.deletes[-1][1]}"
            ip, t = self.pods[victim]["ip"], self.ready_at[victim]
            return f"{t - 0.5:.3f} {ip} {name}\n{t + 0.5:.3f} {ip} {name}\n"

        return FakeProc([], rest)

    def start_client(self, client_pod, rate, seconds):
        def rest():
            now = time.time()
            starts, ends, oks, errors = [], [], [], []
            t = self.t0
            while t < now:
                bad = any(d <= t < d + 0.2 for d, *_ in self.deletes)
                starts.append(t)
                ends.append(t + 0.005)
                oks.append(0 if bad else 1)
                if bad:
                    errors.append([t, "shard0-1.shard0:50051", "UNAVAILABLE"])
                t += 0.01
            res = {
                "starts": starts,
                "ends": ends,
                "oks": oks,
                "errors": errors,
                "errors_capped": False,
                "acked": sum(oks),
                "failed": len(oks) - sum(oks),
                "sdk_retries": 0,
                "sdk_redirects": 0,
                "rate": rate,
                "symbols": 4,
                "client_timeout_s": 5.0,
            }
            return "RESULT " + json.dumps(res) + "\n"

        return FakeProc(["READY"], rest)


@pytest.fixture
def cluster(monkeypatch):
    def make(**kw) -> Cluster:
        c = Cluster(**kw)
        monkeypatch.setattr(zl, "kubectl", c.kubectl)
        monkeypatch.setattr(zl, "in_client", c.in_client)
        monkeypatch.setattr(zl, "start_watch", c.start_watch)
        monkeypatch.setattr(zl, "start_dns_probe", c.start_dns_probe)
        monkeypatch.setattr(zl, "start_client", c.start_client)
        return c

    return make


def args(tmp_path, **kw) -> argparse.Namespace:
    a = dict(
        client_pod="zclient",
        hold=2.2,
        watch_seconds=1.0,
        logs_dir="",
        cycles=2,
        baseline=0.0,
        settle=0.0,
        rate=100.0,
        max_seconds=60.0,
        replica_env="",
        out=str(tmp_path / "z.json"),
    )
    a.update(kw)
    return argparse.Namespace(**a)


def test_cycle_records_the_zone_loss(cluster, tmp_path):
    c = cluster()
    rec = zl.cycle(0, args(tmp_path), zl.node_zones(), None)
    assert rec["victim"] == "shard0-0" and rec["zone"] == "zone-a"
    assert rec["t_delete"] <= rec["t_delete_returned"]
    assert rec["replacement_stayed_pending"] and rec["pending_samples"] >= 1
    assert rec["replacement_sched_reason"] == "Unschedulable"
    assert rec["survivors_have_leader"] and rec["leader_during"] == 1
    assert rec["new_ip"] == "10.0.0.2" and rec["old_ip"] == "10.0.0.1"
    assert 0.45 <= rec["caught_up_after_ready_s"] < 1.0
    assert rec["election"]["new_leader"] == "shard0-1"
    assert 0.1 < rec["election"]["leader_after_s"] < 0.4
    assert rec["election"]["both_survivors_name_it_after_s"] == rec["election"]["leader_after_s"]
    assert rec["dns"]["first_new_ip_s"] == pytest.approx(-0.5, abs=0.05)
    assert rec["replica_logs"]["shard0-1"]["n"] == 1
    assert "zone-a" not in c.cordoned and "w0" not in c.cordoned  # uncordoned again


def test_run_main_writes_every_cycle_and_the_client_view(cluster, tmp_path):
    cluster()
    a = args(tmp_path)
    assert zl.run_main(a) == 0
    d = json.loads((tmp_path / "z.json").read_text())
    assert d["converged"] and d["final_replicas_agree"] and d["one_replica_per_zone"]
    assert d["summary"]["cycles"] == 2
    assert [c["victim"] for c in d["cycles"]] == ["shard0-0", "shard0-1"]
    assert d["settle_s"] == 0.0 and "closed loop" in d["client_loop"]
    for c in d["cycles"]:
        assert c["longest_silence_ms"] >= 150  # the fake client fails 0.2 s after each delete
        assert c["calls_while_zone_down"]["failed"] > 0
        assert c["client_gap_after_delete_returned_ms"] is not None
        assert c["client_errors"]["n"] == c["calls_while_zone_down"]["failed"]
    assert d["summary"]["election_leader_after_s"]["n"] == 2


def test_run_main_fails_when_a_replica_never_catches_up(cluster, tmp_path):
    cluster(catch_up=False)
    a = args(tmp_path, cycles=1)
    assert zl.run_main(a) == 3
    d = json.loads((tmp_path / "z.json").read_text())  # written before failing
    assert not d["converged"]
    assert d["cycles"][0]["caught_up_after_ready_s"] is None
