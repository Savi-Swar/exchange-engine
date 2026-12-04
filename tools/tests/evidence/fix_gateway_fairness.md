# Evidence: tests/test_fix_gateway_fairness.py fails with the old read loop

Recorded 2026-12-04T19:46Z on an Apple Silicon Mac, macOS 27.2.1, 10 cores;
load averages after the runs: 8.89 5.45 5.17. Builds and tests ran through
`scripts/lock-gate.sh` (`-j2`, `taskpolicy -b`), Release, `EXCHANGE_BUILD_GRPC=ON`.

## Found by

Competition diagnostics (Actions run 47405530575, 50-bot day): the gateway printed one
stats line in 600 s with `loop_max_ms 603229` (one poll-loop pass lasted the whole day),
and its stack 60 s in was `main → read_from → … → submit`. FIX bots had pipelined
about 30,000 orders each (for example 32,543 sent, 138 accepted).

## Without the fix (old `read_from`: read until a short read): 1 failed

Session B's logon gets no reply within 1 s while session A is still pipelining.

```text
                    # PossDup resend of something we had not seen
                    self.in_seq = seq + 1
                if m.get(35) == b"4" and m.get(123) == b"Y":
                    self.in_seq = int(m.get(36))
                if self.auto_admin and m.get(35) == b"1":  # TestRequest
                    self.send("0", [(112, m.get(112).decode())])
                    continue
                return m
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise FixTimeout("no FIX message within timeout")
            self.sock.settimeout(remaining)
            try:
                data = self.sock.recv(65536)
            except TimeoutError as e:
>               raise FixTimeout("no FIX message within timeout") from e
E               exchange_sdk.fix.FixTimeout: no FIX message within timeout
../sdk/python/exchange_sdk/fix.py:122: FixTimeout
=============================== warnings summary ===============================
tests/test_fix_gateway_fairness.py::test_a_pipelining_session_does_not_starve_a_new_one
  <repo>/tools/.venv/lib/python3.12/site-packages/_pytest/threadexception.py:54: PytestUnhandledThreadExceptionWarning: Exception in thread Thread-1 (pipeline)
  Traceback (most recent call last):
    File "<uv-python>/cpython-3.12.16-macos-aarch64-none/lib/python3.12/threading.py", line 1075, in _bootstrap_inner
      self.run()
    File "<uv-python>/cpython-3.12.16-macos-aarch64-none/lib/python3.12/threading.py", line 1012, in run
      self._target(*self._args, **self._kwargs)
    File "<repo>/tools/tests/test_fix_gateway_fairness.py", line 48, in pipeline
      a.new_order(f"a{i}", "SYM0", "1", qty=1, price=1 + i % 50)
    File "<repo>/sdk/python/exchange_sdk/fix.py", line 191, in new_order
      self.send("D", fields)
    File "<repo>/sdk/python/exchange_sdk/fix.py", line 87, in send
      self.sock.sendall(m.encode())
  BrokenPipeError: [Errno 32] Broken pipe
  Enable tracemalloc to get traceback where the object was allocated.
  See https://docs.pytest.org/en/stable/how-to/capture-warnings.html#resource-warnings for more info.
    warnings.warn(pytest.PytestUnhandledThreadExceptionWarning(msg))
-- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
=========================== short test summary info ============================
FAILED tests/test_fix_gateway_fairness.py::test_a_pipelining_session_does_not_starve_a_new_one
========================= 1 failed, 1 warning in 5.14s =========================
```

## With the fix (one 8 KB read per connection per pass): 3 of 3 passed

```text
============================== 1 passed in 3.65s ===============================
============================== 1 passed in 3.44s ===============================
============================== 1 passed in 3.30s ===============================
```

## Logon wait with the fix (verifier request): 3 of 3 passed

Rerun 2026-12-04 ~20:15Z with `-s` so the test prints how long QUIETB's logon took
while FLOODA was still pipelining; same machine, load averages 5.03 / 4.87 / 5.04
(1-min) after each run, `taskpolicy -b`.

```text
QUIETB logon answered after 39.6 ms   1 passed in 3.97s
QUIETB logon answered after 32.0 ms   1 passed in 3.90s
QUIETB logon answered after 49.0 ms   1 passed in 4.22s
```

What the fix bounds and what it does not: a waiting session is served within one
poll pass, and a pass now costs at most one 8 KB read (about 40 synchronous
Submits) per busy session. That is a bound in messages, not in time: with N
sessions all pipelining, a new logon waits up to N x 40 Submits. This test has one
busy session. A per-session message-rate limit (the follow-up PR) is what turns it
into a time bound. The gateway's reply buffer for a client that never reads still
grows without limit here; the same follow-up caps it.
