"""One competition participant in its own OS process.

    python -m exchange_sdk.botproc --kind mm --account 101 --targets h:p,h:p \\
        --symbols 8 --seconds 60 --out bot-101.json [--md ws --ws ws://h:p/] [--fix h:p]

Kinds trading over gRPC (the Bot framework; market data from the gRPC stream or the
websocket gateway): mm, noise, momo, meanrev, arb, flood, vanish. `vanish` quotes
like a market maker and then exits abruptly partway through without cancelling,
like a client that crashes or loses its network. `fix` trades over the FIX gateway
(SenderCompID "A<account>") with market data from the websocket gateway.

Adversarial kinds that do not trade: `badfix` sends malformed FIX (garbage before
logon, a bad checksum, a missing required tag, a sequence number too low, an
oversized message) and then checks that a clean session still works; `slowws`
opens websocket subscriptions and never reads them, so the gateway has to close
them at its buffer limit instead of buffering without bound.

Each process writes one JSON object to --out: what it did, its own fill count
(checked against the shard logs by the orchestrator), and its peak RSS.
"""

from __future__ import annotations

import argparse
import base64
import faulthandler
import json
import os
import random
import resource
import signal
import socket
import sys
import threading
import time
from pathlib import Path

from exchange_sdk.book import L2Book
from exchange_sdk.bots import BotRunner, MarketMaker, Momentum, NoiseTrader
from exchange_sdk.compete_carry import Sync, read_adopt
from exchange_sdk.strategies import CrossSymbolArb, Flooder, MeanReversion

# SIGTERM from the orchestrator ends the day: every kind stops, reports and exits.
STOP = threading.Event()
_stop_hooks: list = []
_term = False


def _on_term(*_):
    # Only a flag: the handler runs on the main thread between bytecodes, possibly
    # while that thread holds an Event's lock (or inside an earlier handler's
    # Event.set when a second SIGTERM arrives), and threading locks are not
    # reentrant, so taking one here deadlocked hosts at the end of the day.
    global _term
    _term = True


def _term_watch() -> None:
    """Turn the flag into STOP.set() and stop hooks, from a thread that may take locks.

    Keeps running so a hook registered after the signal (a runner still starting up)
    is called as well."""
    while not _term:
        time.sleep(0.1)
    STOP.set()
    called = 0
    while True:
        while called < len(_stop_hooks):
            _stop_hooks[called]()
            called += 1
        time.sleep(0.1)


GRPC_KINDS = ("mm", "noise", "momo", "meanrev", "arb", "flood", "vanish")
# Kinds that can share a process (`--kind host`): one BotRunner, one market data feed
# per shard for the whole group, a drop copy and a result file per bot. Vanishers die
# without cleanup and flooders are meant to hog their own process, so they stay alone.
HOSTABLE = ("mm", "noise", "momo", "meanrev", "arb")
KINDS = (*GRPC_KINDS, "fix", "badfix", "slowws", "host")
FIX_DRAIN_S = 10.0  # end-of-session wait for reports; compete-week allows 30 s past --seconds


def cpu_s() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF)
    return round(r.ru_utime + r.ru_stime, 2)


def peak_rss_mb() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(r / 2**20 if sys.platform == "darwin" else r / 2**10, 1)


class Vanisher(MarketMaker):
    """Quotes like a market maker; leaves its quotes resting when it goes."""

    name = "vanish"

    def on_stop(self, ctx) -> None:
        pass


def make_bot(kind: str, account: int, symbols: int, seed: int):
    rng = random.Random(seed)
    syms = list(range(symbols))
    if kind == "mm":
        return MarketMaker(account, symbols=syms, seed=seed, half_spread=1 + rng.randint(0, 2))
    if kind == "noise":
        return NoiseTrader(account, symbols=syms, seed=seed, p=0.4)
    if kind == "momo":
        return Momentum(account, symbols=syms, seed=seed, k=2 + rng.randint(0, 2))
    if kind == "meanrev":
        return MeanReversion(account, symbols=syms, seed=seed, band=2 + rng.randint(0, 2))
    if kind == "arb":
        a = rng.randrange(symbols)
        b = (a + 1 + rng.randrange(symbols - 1)) % symbols if symbols > 1 else a
        return CrossSymbolArb(account, pair=(a, b), seed=seed, edge=1 + rng.randint(0, 1))
    if kind == "flood":
        return Flooder(account, symbols=syms, seed=seed)
    if kind == "vanish":
        return Vanisher(account, symbols=syms, seed=seed)
    raise ValueError(kind)


# -- gRPC bots ---------------------------------------------------------------
def id_base(day: int, part: int) -> int:
    """Where a process's order-id counter starts: the day in bits 40..47 and the part
    of the day (compete-week --parts) in bits 38..39, so no two processes of one
    account ever reuse an id. Part 0 is the id base days had before parts."""
    if not (0 <= day < 256 and 0 <= part < 4):
        raise ValueError(f"day {day} part {part}: day 0..255, part 0..3")
    return (day << 40) | (part << 38)


def parts_kw(a) -> dict:
    """BotRunner's id base, and for a day in parts its barrier, kept orders and carry."""
    sync, adopt = getattr(a, "sync", ""), getattr(a, "adopt", "")
    return {
        "id_base": id_base(a.day, getattr(a, "part", 0)),
        "keep_orders": getattr(a, "keep_orders", False),
        "sync": Sync(Path(sync)) if sync else None,
        "adopt": read_adopt(Path(adopt)) if adopt else None,
    }


def run_grpc(a) -> dict:
    bot = make_bot(a.kind, a.account, a.symbols, a.seed)
    md_ws = a.ws if a.md == "ws" else None
    runner = BotRunner(
        a.targets.split(","), a.symbols, rate_limit=a.rate_limit, md_ws=md_ws, **parts_kw(a)
    )
    if a.tick_ms:
        bot.tick_ms = a.tick_ms
    if a.kind == "flood" and a.flood_burst:
        bot.burst = a.flood_burst
    runner.add(bot)
    _stop_hooks.append(runner.stop)
    seconds = a.seconds
    if a.kind == "vanish":
        seconds = (a.vanish_after or a.seconds) * random.Random(a.seed).uniform(0.2, 0.8)
    res = runner.run(seconds)
    row = res["bots"][0]
    out = {
        "front": "grpc",
        "md": res.get("md_source", "grpc"),
        "row": row,
        "drop_copy_ready": res["drop_copy_ready"],
        "drop_copy_drained": res["drop_copy_drained"],
        "md_updates": res["md_updates"],
        "md_dropped": res["md_dropped"],
        "vanished": a.kind == "vanish",
        "ran_s": round(seconds, 1),
        "sync": res.get("sync"),
    }
    return out


def run_host(a) -> dict[int, dict]:
    """Several gRPC bots in one process: per-account results, same shape as run_grpc."""
    group = json.loads(a.group)
    md_ws = a.ws if a.md == "ws" else None
    runner = BotRunner(
        a.targets.split(","), a.symbols, rate_limit=a.rate_limit, md_ws=md_ws, **parts_kw(a)
    )
    for g in group:
        if g["kind"] not in HOSTABLE:
            raise ValueError(f"{g['kind']} cannot be hosted")
        bot = make_bot(g["kind"], g["account"], a.symbols, g["seed"])
        tick = g.get("tick_ms") or a.tick_ms  # the member's own think time, else the host's
        if tick:
            bot.tick_ms = tick
        runner.add(bot)
    _stop_hooks.append(runner.stop)
    res = runner.run(a.seconds)
    shared = {
        "front": "grpc",
        "md": res.get("md_source", "grpc"),
        "drop_copy_ready": res["drop_copy_ready"],
        "drop_copy_drained": res["drop_copy_drained"],
        "md_updates": res["md_updates"],
        "md_dropped": res["md_dropped"],
        "vanished": False,
        "ran_s": round(a.seconds, 1),
        "host_bots": len(group),
        "sync": res.get("sync"),
    }
    return {row["account"]: {**shared, "row": row} for row in res["bots"]}


# -- FIX trader --------------------------------------------------------------
class FixTrader:
    """Noise-style trader over FIX: marketable IOC orders at the touch and resting
    limits near the mid, keeping at most `max_open` resting. Fills are counted from
    ExecutionReports (ExecType F)."""

    def __init__(
        self, host: str, port: int, account: int, symbols: int, seed: int, prefix: str = "f"
    ):
        from exchange_sdk.fix import FixClient

        self.c = FixClient(host, port, sender=f"A{account}", timeout=5)
        self.account, self.symbols = account, symbols
        self.rng = random.Random(seed)
        self.open: dict[str, tuple[str, str]] = {}  # cl_ord_id -> (symbol, side)
        self.n = 0
        self.sent = self.fills = self.volume = self.rejects = self.accepted = 0
        self.position: dict[int, int] = {}
        self.max_open = 10
        # Orders and cancels sent and not yet answered. A real client caps this; without
        # a cap a bot pipelined ~30k orders into a gateway that had fallen behind.
        self.inflight: set[str] = set()
        self.max_inflight = 8
        self.inflight_skips = 0
        self.throttled = 0  # BusinessMessageRejects from the gateway's per-session throttle
        self.prefix = prefix

    def _id(self) -> str:
        self.n += 1
        return f"{self.prefix}{self.n}"

    def _handle(self, m) -> None:
        if m.get(35) == b"9":  # cancel reject answers the cancel's ClOrdID
            self.inflight.discard((m.get(11) or b"").decode())
            return
        if m.get(35) == b"j":  # throttled: the message never reached a shard
            cl = (m.get(379) or b"").decode()
            self.inflight.discard(cl)
            self.open.pop(cl, None)
            self.throttled += 1
            return
        if m.get(35) != b"8":
            return
        cl = (m.get(11) or b"").decode()
        self.inflight.discard(cl)
        et = m.get(150)
        if et == b"F":
            qty = int(m.get(32))
            sym = int((m.get(55) or b"0").decode().removeprefix("SYM"))
            sign = 1 if m.get(54) == b"1" else -1
            self.position[sym] = self.position.get(sym, 0) + sign * qty
            self.fills += 1
            self.volume += qty
        elif et == b"0":
            self.accepted += 1
        elif et == b"8":
            self.rejects += 1
        if m.get(39) in (b"2", b"4", b"8", b"C"):
            self.open.pop(cl, None)
            # a cancel's report names the cancel in 11 and the order it closed in 41
            self.open.pop((m.get(41) or b"").decode(), None)

    def _pump(self, wait: float) -> None:
        from exchange_sdk.fix import FixTimeout

        try:
            while True:
                self._handle(self.c.recv(wait))
                wait = 0.0005
        except FixTimeout:
            pass
        if len(self.c.sent) > 2000:  # resend store: keep the recent tail only
            for k in sorted(self.c.sent)[:-1000]:
                del self.c.sent[k]

    def _drain(self, quiet: float) -> None:
        """Read until no message arrives for `quiet` seconds. _pump only takes what is
        already buffered, which at the end of a session would miss reports in flight."""
        from exchange_sdk.fix import FixTimeout

        try:
            while True:
                self._handle(self.c.recv(quiet))
        except FixTimeout:
            pass

    def _logout_and_count(self) -> None:
        """Log out, then count what arrived before the Logout reply: the client parks
        every other message in `inbox` while it waits for it, and those reports were
        never counted when the drain above gave up at its limit."""
        self.c.logout()
        for m in self.c.inbox:
            self._handle(m)
        self.c.inbox.clear()

    def _drain_until_settled(self, limit: float) -> None:
        """Read until nothing is in flight or resting, or `limit` seconds pass."""
        from exchange_sdk.fix import FixTimeout

        end = time.monotonic() + limit
        try:
            while (self.inflight or self.open) and (left := end - time.monotonic()) > 0:
                self._handle(self.c.recv(max(0.01, left)))
        except FixTimeout:
            pass

    def tick(self, books: dict[int, L2Book], lock: threading.Lock) -> None:
        if len(self.inflight) >= self.max_inflight:
            self.inflight_skips += 1
            return
        sym = self.rng.randrange(self.symbols)
        with lock:
            b = books.get(sym)
            bid, ask = (b.best_bid(), b.best_ask()) if b else (None, None)
            last = b.last_trade_px if b else None
        side = self.rng.choice(("1", "2"))
        qty = self.rng.randint(1, 5)
        s = f"SYM{sym}"
        if self.rng.random() < 0.6 and bid and ask:
            px = ask if side == "1" else bid
            cl = self._id()
            self.c.new_order(cl, s, side, qty, px, tif="3")
            self.inflight.add(cl)
        else:
            ref = (bid + ask) // 2 if bid and ask else (last or 10_000)
            off = self.rng.randint(1, 4)
            px = ref - off if side == "1" else ref + off
            cl = self._id()
            self.c.new_order(cl, s, side, qty, px, tif="1")
            self.inflight.add(cl)
            self.open[cl] = (s, side)
        self.sent += 1
        if len(self.open) > self.max_open:
            old = next(iter(self.open))
            s0, side0 = self.open.pop(old)
            k = self._id()
            self.c.cancel(k, old, s0, side0)
            self.inflight.add(k)
            self.sent += 1

    def run(self, seconds: float, ws_url: str, tick_s: float = 0.05) -> dict:
        from exchange_sdk import wsfeed

        books: dict[int, L2Book] = {}
        lock = threading.Lock()
        stop = threading.Event()
        stats: dict = {}
        t = threading.Thread(target=wsfeed.run, args=(ws_url, books, lock, stop, stats))
        t.daemon = True
        t.start()
        self.c.logon(reset=True)
        end = time.monotonic() + seconds
        # Fixed-period ticks: at most one order and one cancel per tick, however fast
        # the replies come back (pumping until the next tick, not until the first
        # reply, which let the loop run as fast as the round trip).
        nxt = time.monotonic()
        while time.monotonic() < end and not STOP.is_set():
            self.tick(books, lock)
            nxt += tick_s
            while (left := nxt - time.monotonic()) > 0:
                self._pump(left)
            if -left > tick_s:  # fell behind: do not burst to catch up
                nxt = time.monotonic()
        for cl, (s, side) in list(self.open.items()):
            self.c.cancel(self._id(), cl, s, side)
            self.sent += 1
        # Every report for what was sent: wait for each in-flight order and each resting
        # order's cancel, then a quiet second for stragglers. A loaded gateway answers
        # seconds late, so a quiet second alone ended sessions with reports still queued.
        self._drain_until_settled(FIX_DRAIN_S)
        self._drain(1.0)
        self._logout_and_count()
        self.c.close()
        stop.set()
        return {
            "front": "fix",
            "md": "ws",
            "row": {
                "account": self.account,
                "name": "fix",
                "fills": self.fills,
                "volume": self.volume,
                "sent": self.sent,
                "rejects": self.rejects,
                "accepted": self.accepted,
                "position": self.position,
                "open_orders": len(self.open),
                "inflight_skips": self.inflight_skips,
                "throttled": self.throttled,
            },
            "md_updates": stats.get("ws_frames", 0),
            "md_dropped": bool(stats.get("ws_error")),
        }


# -- adversarial: malformed FIX ----------------------------------------------
def _fix_frame(body: str) -> bytes:
    head = f"8=FIX.4.4\x019={len(body)}\x01"
    raw = head + body
    ck = sum(raw.encode()) % 256
    return (raw + f"10={ck:03d}\x01").encode()


def seconds_arg(text: str) -> float:
    """argparse type for a wait in seconds: finite and not negative."""
    v = float(text)
    if not 0 <= v < float("inf"):  # false for nan too
        raise argparse.ArgumentTypeError(f"{text!r}: seconds, 0 or more")
    return v


HEALTH_DEADLINE_S = 1.5  # the clean session's order must be answered within this
HEALTH_WAIT_S = 10.0  # how long it waits, to time a late answer
UNANSWERED = "ignored"  # a case's outcome when nothing came back within its wait


def unanswered_cases(cases: dict[str, str]) -> list[str]:
    """The malformed-FIX cases the gateway left unanswered, in the order they ran.

    Every case owes an answer within its wait: garbage before a logon and a bad
    checksum make the gateway close the connection (fix_message.h parse() is
    Malformed, fix_session.h on_bytes() disconnects), so the order sent after the
    bad checksum also meets a closed socket; a NewOrderSingle without a Symbol gets
    a rejecting execution report; a MsgSeqNum too low without PossDupFlag gets a
    Logout; the 1 MB order is read and answered like any order. "closed" is an
    answer. Only a wait that ended with nothing (UNANSWERED) is not, whichever case
    it was. The compiled host (bot_host.cpp run_badfix) writes the same outcome
    strings, so compete-week counts both implementations with this function."""
    return [name for name, got in cases.items() if got == UNANSWERED]


def run_badfix(host: str, port: int, account: int, seconds: float, delay_s: float = 0.0) -> dict:
    """Each case on its own connection; the outcome is what the gateway did.

    The cases start after `delay_s` (at most the day); `cases_at_s` and `health_ms`
    say when they ran and how long the clean session's order took to be answered.
    """
    from exchange_sdk.fix import FixClient, FixTimeout

    t0 = time.monotonic()
    delay = min(max(delay_s, 0.0), seconds)
    STOP.wait(delay)
    cases_at = time.monotonic() - t0

    def outcome(c, wait=1.5) -> str:
        try:
            m = c.recv(wait)
            return {
                b"3": "reject",
                b"5": "logout",
                b"j": "business_reject",
                b"8": "exec_report",
            }.get(m.get(35), f"msg:{(m.get(35) or b'').decode()}")
        except FixTimeout:
            return UNANSWERED
        except (ConnectionError, OSError):
            return "closed"

    cases: dict[str, str] = {}
    comp = f"A{account}"
    # 1. garbage before logon
    s = socket.create_connection((host, port), timeout=3)
    s.sendall(os.urandom(256))
    s.settimeout(2)
    try:
        cases["garbage_before_logon"] = "closed" if s.recv(1) == b"" else "answered"
    except TimeoutError:
        cases["garbage_before_logon"] = UNANSWERED
    except OSError:
        cases["garbage_before_logon"] = "closed"
    s.close()
    # 2. bad checksum after logon, then a valid order on the same session
    c = FixClient(host, port, sender=comp, timeout=3)
    c.logon(reset=True)
    bad = _fix_frame(
        f"35=D\x0149={comp}\x0156=EXCHANGE\x0134={c.seq}\x0111=x1\x0155=SYM0\x0154=1\x0138=1\x0140=2\x0144=1\x0159=1\x01"
    )
    c.send_raw(bad[:-4] + b"999\x01")
    cases["bad_checksum"] = outcome(c, 1.0)
    try:
        c.new_order("x2", "SYM0", "1", 1, 1, tif="3")
        cases["valid_after_bad_checksum"] = outcome(c)
    except OSError:
        cases["valid_after_bad_checksum"] = "closed"
    c.close()
    # 3. missing required tag (no Symbol)
    c = FixClient(host, port, sender=comp, timeout=3)
    c.logon(reset=True)
    c.send("D", [(11, "x3"), (54, "1"), (38, 1), (40, "2"), (44, 1), (59, "1")])
    cases["missing_symbol"] = outcome(c)
    c.close()
    # 4. sequence number too low without PossDupFlag
    c = FixClient(host, port, sender=comp, timeout=3)
    c.logon(reset=True)
    c.send("0", [], seq=1, consume_seq=False)
    cases["seq_too_low"] = outcome(c)
    c.close()
    # 5. oversized message (1 MB of a text field)
    c = FixClient(host, port, sender=comp, timeout=3)
    c.logon(reset=True)
    try:
        c.send(
            "D",
            [
                (11, "x5"),
                (55, "SYM0"),
                (54, "1"),
                (38, 1),
                (40, "2"),
                (44, 1),
                (59, "1"),
                (58, "x" * 2**20),
            ],
        )
        cases["oversized"] = outcome(c)
    except OSError:
        cases["oversized"] = "closed"
    c.close()
    # The gateway still serves a clean session afterwards.
    time.sleep(min(1.0, seconds))
    c = FixClient(host, port, sender=comp, timeout=3)
    health_ms = None  # order sent to its execution report; None = none within HEALTH_WAIT_S
    try:
        c.logon(reset=True)
        sent = time.monotonic()
        c.new_order("ok1", "SYM0", "1", 1, 1, tif="3")
        if outcome(c, HEALTH_WAIT_S) == "exec_report":
            health_ms = round((time.monotonic() - sent) * 1000)
        healthy = health_ms is not None and health_ms <= HEALTH_DEADLINE_S * 1000
        c.logout()
    except (FixTimeout, OSError):
        healthy = False
    c.close()
    return {
        "front": "fix",
        "md": None,
        "cases": cases,
        "healthy_after": healthy,
        "badfix_delay_s": round(delay, 1),
        "cases_at_s": round(cases_at, 1),
        "health_ms": health_ms,
        "row": None,
    }


# -- adversarial: slow websocket consumer ------------------------------------
def run_slowws(ws_url: str, seconds: float, conns: int = 3) -> dict:
    """Subscribe and never read. Small receive buffers so the gateway's per-client
    buffer fills quickly; at the end, report whether the gateway closed each one."""
    host_port = ws_url.removeprefix("ws://").rstrip("/").split("/")[0]
    host, port = host_port.split(":")
    socks = []
    for _ in range(conns):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s.connect((host, int(port)))
        key = base64.b64encode(os.urandom(16)).decode()
        s.sendall(
            (
                f"GET / HTTP/1.1\r\nHost: {host_port}\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n"
            ).encode()
        )
        socks.append(s)
    STOP.wait(seconds)
    closed = 0
    for s in socks:  # drain what is buffered; EOF means the gateway closed us
        s.setblocking(False)
        eof = False
        try:
            while True:
                d = s.recv(1 << 20)
                if not d:
                    eof = True
                    break
        except BlockingIOError:
            pass
        except OSError:
            eof = True
        closed += eof
        s.close()
    return {
        "front": "ws",
        "md": "ws",
        "slow_conns": conns,
        "closed_by_gateway": closed,
        "row": None,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--kind", choices=KINDS, required=True)
    ap.add_argument("--account", type=int, default=0)
    ap.add_argument(
        "--group", default="", help="host: JSON list of {kind, account, seed[, tick_ms]}"
    )
    ap.add_argument("--targets", default="")
    ap.add_argument("--symbols", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--day", type=int, default=0, help="competition day: separates order ids")
    ap.add_argument("--part", type=int, default=0, help="part of the day (--parts): ids too")
    ap.add_argument(
        "--keep-orders",
        action="store_true",
        help="stop without cancelling (a part not last)",
    )
    ap.add_argument("--sync", default="", help="part barrier directory (compete_carry.Sync)")
    ap.add_argument("--adopt", default="", help="carried orders, positions and cash (adopt file)")
    ap.add_argument("--rate-limit", type=int, default=200)
    ap.add_argument("--md", choices=("grpc", "ws"), default="grpc")
    ap.add_argument("--ws", default="", help="ws://host:port/ of md_ws_gateway")
    ap.add_argument("--fix", default="", help="host:port of fix_gateway")
    ap.add_argument("--tick-ms", type=int, default=0, help="override the bot's tick (think time)")
    ap.add_argument(
        "--flood-burst", type=int, default=0, help="flood: orders per tick (0 = Flooder's 200)"
    )
    ap.add_argument(
        "--vanish-after", type=float, default=0, help="vanish: expected day length, seconds"
    )
    ap.add_argument(
        "--badfix-delay-s",
        type=seconds_arg,
        default=0,
        help="badfix: wait this long (at most the day) before the malformed cases",
    )
    ap.add_argument("--out", type=Path, required=True, help="result file (host: directory)")
    a = ap.parse_args(argv)
    signal.signal(signal.SIGTERM, _on_term)
    threading.Thread(target=_term_watch, daemon=True).start()
    faulthandler.register(signal.SIGUSR1, all_threads=True)  # stacks to stderr on demand
    t0 = time.monotonic()
    if a.kind == "host":
        group = json.loads(a.group)
        try:
            results = run_host(a)
            for r in results.values():
                r["error"] = None
        except Exception as ex:  # noqa: BLE001  every member reports the host's failure
            results = {g["account"]: {"row": None, "error": repr(ex)} for g in group}
        kinds = {g["account"]: g["kind"] for g in group}
        host = {"wall_s": round(time.monotonic() - t0, 1), "peak_rss_mb": peak_rss_mb()}
        for acct, r in results.items():
            r.update(kind=kinds.get(acct), account=acct, host_cpu_s=cpu_s(), **host)
            (a.out / f"{acct}.json").write_text(json.dumps(r))
        return 0
    try:
        if a.kind in GRPC_KINDS:
            res = run_grpc(a)
        elif a.kind == "fix":
            h, p = a.fix.split(":")
            res = FixTrader(h, int(p), a.account, a.symbols, a.seed, prefix=f"d{a.day}f").run(
                a.seconds, a.ws, tick_s=(a.tick_ms or 50) / 1000
            )
        elif a.kind == "badfix":
            h, p = a.fix.split(":")
            res = run_badfix(h, int(p), a.account, a.seconds, a.badfix_delay_s)
        else:
            res = run_slowws(a.ws, a.seconds)
        res["error"] = None
    except Exception as ex:  # noqa: BLE001  the orchestrator records it as an incident
        res = {"row": None, "error": repr(ex)}
    res.update(
        kind=a.kind,
        account=a.account,
        wall_s=round(time.monotonic() - t0, 1),
        peak_rss_mb=peak_rss_mb(),
        cpu_s=cpu_s(),
    )
    a.out.write_text(json.dumps(res))
    if a.kind == "vanish":
        os._exit(0)  # no cleanup: streams and resting quotes are left as they are
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
