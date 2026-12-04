"""Pure parts of the simulated competition: who takes part, and the reconciliation."""

from collections import Counter

from exchange_sdk.compete_week import MIX, population, reconcile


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
