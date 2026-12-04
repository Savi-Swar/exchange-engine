# Evidence: tests/test_fix_gateway_fill_order.py fails without the wait

Recorded 2026-12-04T17:43Z at commit 928c8dd (PR 6) on an Apple Silicon Mac, macOS 27.2.1,
10 cores; load averages at the end of the runs: 4.43 4.56 4.35.
Builds and tests ran through `scripts/lock-gate.sh` (`-j2`, `taskpolicy -b`), Release build with `EXCHANGE_BUILD_GRPC=ON`.

## Method

1. Apply the patch below (removes the one call that waits for the drop copy), rebuild `fix_gateway`, run the test once.
2. Revert the patch, rebuild, run the test three times.

```bash
cmake --build build -j2 --target fix_gateway
cd tools && EXCHANGE_BUILD=../build uv run pytest -p no:cacheprovider tests/test_fix_gateway_fill_order.py
```

```diff
--- a/src/server/fix_gateway_main.cpp
+++ b/src/server/fix_gateway_main.cpp
@@ -593,7 +593,7 @@
   void dispatch(const xv1::OrderResponse& resp, MsgKind kind, const fix::Message* in, Conn* c,
                 const Message& req) {
     // A new order never rested before this response: nothing of it is in flight.
-    sync_drop_copy(resp, shard_of(req), kind == MsgKind::New ? req.order_id : 0);
+    (void)req;  // EVIDENCE: wait removed
     for (const auto& ev : resp.events()) {
       auto type = static_cast<EventType>(ev.type());
       switch (type) {
```

## Without the wait: 1 failed

The cancel's ExecutionReport arrives; the fill's never does (the gateway had already forgotten the order),
so the second `expect` times out. Full pytest output:

```text
============================= test session starts ==============================
platform darwin -- Python 3.12.16, pytest-9.2.0, pluggy-1.7.0
rootdir: <repo>/tools
configfile: pyproject.toml
plugins: hypothesis-6.170.27
collected 1 item

tests/test_fix_gateway_fill_order.py F                                   [100%]

=================================== FAILURES ===================================
_______ test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it _______

self = <exchange_sdk.fix.FixClient object at 0x10a866f00>
timeout = 2.999998749997758

    def recv(self, timeout: float | None = None) -> simplefix.FixMessage:
        """Next inbound message of any type (admin auto-handled if auto_admin)."""
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            m = self.parser.get_message()
            if m is not None:
                seq = int(m.get(34))
                if m.get(43) != b"Y" and seq == self.in_seq:
                    self.in_seq += 1
                elif m.get(43) == b"Y" and seq >= self.in_seq:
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
>               data = self.sock.recv(65536)
                       ^^^^^^^^^^^^^^^^^^^^^
E               TimeoutError: timed out

../sdk/python/exchange_sdk/fix.py:120: TimeoutError

The above exception was the direct cause of the following exception:

tmp_path = PosixPath('<pytest tmp_path>')

    def test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it(tmp_path):
        from exchange_sdk.client import BUY, IOC, ExchangeClient
    
        sp, gp = free_port(), free_port()
        s = shard(sp, tmp_path / "s")
        env = os.environ | {"FIX_GATEWAY_TEST_DROP_COPY_DELAY_MS": str(LAG_MS)}
        gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            wait_port(gp)
            c = FixClient("127.0.0.1", gp, sender="A4400")
            c.logon(reset=True)
            c.new_order("r1", "SYM1", "2", qty=5, price=90)  # sell 5 @ 90, rests
            c.expect("8", **{"39": "0"})
            taker = ExchangeClient([f"127.0.0.1:{sp}"], account=4401)
            taker.new(1, BUY, 2, 90, IOC)  # fills 2 over gRPC; drop copy is LAG_MS late
            c.cancel("k1", "r1", "SYM1", "2")  # overtakes the fill on the Submit path
            first = fields(c.expect("8", timeout=3))
>           second = fields(c.expect("8", timeout=3))
                            ^^^^^^^^^^^^^^^^^^^^^^^^

tests/test_fix_gateway_fill_order.py:57: 
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ 
../sdk/python/exchange_sdk/fix.py:133: in expect
    m = self.recv(max(0.01, deadline - time.monotonic()))
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
_ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ 

self = <exchange_sdk.fix.FixClient object at 0x10a866f00>
timeout = 2.999998749997758

    def recv(self, timeout: float | None = None) -> simplefix.FixMessage:
        """Next inbound message of any type (admin auto-handled if auto_admin)."""
        deadline = time.monotonic() + (self.timeout if timeout is None else timeout)
        while True:
            m = self.parser.get_message()
            if m is not None:
                seq = int(m.get(34))
                if m.get(43) != b"Y" and seq == self.in_seq:
                    self.in_seq += 1
                elif m.get(43) == b"Y" and seq >= self.in_seq:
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
=========================== short test summary info ============================
FAILED tests/test_fix_gateway_fill_order.py::test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it
============================== 1 failed in 6.99s ===============================
```

## With the wait (928c8dd as committed): 3 of 3 passed

```text
============================== 1 passed in 4.44s ===============================
============================== 1 passed in 3.92s ===============================
============================== 1 passed in 4.46s ===============================
```
