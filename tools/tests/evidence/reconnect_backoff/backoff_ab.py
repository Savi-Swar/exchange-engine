"""A/B for tools/tests/evidence/reconnect_backoff.md: the chaos harness with the SDK's
capped reconnect backoff, or with gRPC's defaults (CHANNEL_OPTIONS emptied).

    cd sdk/python && uv run python ../../tools/tests/evidence/reconnect_backoff/backoff_ab.py \
        ../../build out.json capped|default [restart_after_s] [kills]
"""

import json
import sys
import tempfile
from pathlib import Path

import exchange_sdk.client as sdk_client


def main() -> None:
    build, out, mode = sys.argv[1], sys.argv[2], sys.argv[3]
    restart_after = float(sys.argv[4]) if len(sys.argv) > 4 else 10.0
    kills = int(sys.argv[5]) if len(sys.argv) > 5 else 4
    if mode == "default":
        sdk_client.CHANNEL_OPTIONS.clear()  # channel() reads the list at call time
    from exchange_sdk import chaos

    with tempfile.TemporaryDirectory() as d:
        r = chaos.run(Path(build), 3, kills, 1.0, restart_after, 2, Path(d), 5, False)
    keys = ("failover_ms", "election_ms", "restart_ready_ms", "client_reachable_ms")
    keep = {k: r[k] for k in (*keys, "client_backoff_ms", "rejoin_ms", "client_channel_options")}
    keep["check"] = r["check"]
    keep |= {"mode": mode, "restart_after_s": restart_after, "kills": kills}
    keep["per_kill"] = [{k: f.get(k) for k in (*keys, "rejoin_ms")} for f in r["failovers"]]
    Path(out).write_text(json.dumps(keep, indent=1))
    print(json.dumps(keep, indent=1))


if __name__ == "__main__":
    main()
