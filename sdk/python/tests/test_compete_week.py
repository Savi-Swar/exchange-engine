"""Pure parts of the simulated competition: who takes part, and the reconciliation."""

import os
from collections import Counter

from exchange_sdk.compete_week import (
    MIX,
    cpu_summary,
    parse_cputime,
    population,
    proc_cpu_s,
    reconcile,
)


def test_population_has_every_kind_and_unique_accounts():
    pop = population(200, seed=1)
    kinds = Counter(p["kind"] for p in pop)
    assert len(pop) == 200 and set(kinds) == set(MIX)
    assert len({p["account"] for p in pop}) == 200
    assert kinds["mm"] == 40 and kinds["fix"] == 28 and kinds["flood"] == 4
    # FIX traders and slow consumers read the websocket feed; a third of the rest do.
    assert all(p["md"] == "ws" for p in pop if p["kind"] in ("fix", "slowws"))
    grpc_kinds = ("mm", "noise", "momo", "meanrev", "arb", "vanish")
    grpc_traders = [p for p in pop if p["kind"] in grpc_kinds]
    ws = sum(p["md"] == "ws" for p in grpc_traders)
    assert abs(ws - len(grpc_traders) / 3) <= 1


def test_population_is_deterministic_and_small_fields_keep_one_of_each():
    assert population(50, seed=3) == population(50, seed=3)
    small = Counter(p["kind"] for p in population(10, seed=1))
    assert sum(small.values()) == 10 and set(small) == set(MIX)
    assert sum(1 for _ in population(3, seed=1)) == 3


def test_reconcile_requires_exact_counts_except_late_fills_of_vanished_bots():
    log = {
        1: {"accepted": 10, "fills": 4},
        2: {"accepted": 5, "fills": 7},
        3: {"accepted": 5, "fills": 3},
    }
    mine = {
        1: {"accepted": 10, "fills": 4},  # exact
        2: {"accepted": 5, "fills": 6},  # vanished: a fill after it left is fine
        3: {"accepted": 6, "fills": 3},  # acknowledged an order the log lacks: lost
    }
    bad = reconcile(mine, log, vanished={2})
    assert [b["account"] for b in bad] == [3]
    bad = reconcile(mine, log, vanished=set())
    assert [b["account"] for b in bad] == [2, 3]


def test_parse_cputime_reads_every_ps_format():
    assert parse_cputime("0:01.23") == 1.23  # macOS
    assert parse_cputime("00:02:05") == 125  # Linux procps
    assert parse_cputime("1-00:00:01") == 86401
    assert parse_cputime(" 12:00 ") == 720


def test_proc_cpu_s_measures_this_process_and_none_for_a_dead_pid():
    t = proc_cpu_s(os.getpid())
    assert t is not None and t >= 0
    assert proc_cpu_s(2**22 + 12345) is None


def test_cpu_summary_names_the_busiest_process_per_day():
    s = cpu_summary(
        {"shard0": 10.0, "fix_gateway": 5.0, "ws_gateway": None},
        {"shard0": 70.0, "fix_gateway": 245.0, "ws_gateway": 3.0},
        {"host-grpc-0": 90.0, "host-fix-0": 30.0, "host-fix-1": 30.0},
        [("flood", 50.0), ("flood", 20.0), ("slowws", 1.0)],
        wall=100.0,
    )
    assert s["venue"] == {
        "shard0": {"cpu_s": 60.0, "cores": 0.6},
        "fix_gateway": {"cpu_s": 240.0, "cores": 2.4},
    }  # a process with no sample at the start has no day figure
    assert s["venue_cores"] == 3.0
    assert s["host_groups_cores"] == {"fix": 0.6, "grpc": 0.9}
    assert s["singles_by_kind"]["flood"] == {
        "procs": 2,
        "cpu_s": 70.0,
        "max_cpu_s": 50.0,
        "cores": 0.7,
    }
    assert s["hot_spot"] == "fix_gateway" and s["hot_spot_cores"] == 2.4


def test_a_badfix_that_died_before_its_health_check_is_one_incident_not_two():
    from exchange_sdk.compete_week import badfix_health_incidents

    line = "day 3: FIX gateway did not serve a clean session after malformed ones"
    # Raised before the health check: its error is the incident; this line was a second count.
    assert badfix_health_incidents(3, {"row": None, "error": "FixTimeout()"}) == ([], [line])
    # The health check ran and failed: still an incident.
    assert badfix_health_incidents(3, {"cases": {}, "healthy_after": False}) == ([line], [])
    assert badfix_health_incidents(3, {"cases": {}, "healthy_after": True}) == ([], [])
    # No result fields and no error: never drop it silently.
    assert badfix_health_incidents(3, {}) == ([line], [])
