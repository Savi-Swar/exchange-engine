"""botproc's SIGTERM handler must not take a lock.

Regression for hosts that hung at the end of a compete-week day (smoke run cw8-5):
the handler called Event.set() on the main thread; a second SIGTERM arrived while
the first handler's set() held the Event's lock, and the nested set() blocked on
that same non-reentrant lock forever (faulthandler stack: _on_term -> set ->
__enter__, twice, above BotRunner.run). The handler now only sets a flag and a
watcher thread does the locking work.
"""

from __future__ import annotations

import threading
import time

from exchange_sdk import botproc


def test_handler_returns_while_the_stop_event_lock_is_held(monkeypatch):
    monkeypatch.setattr(botproc, "STOP", threading.Event())
    monkeypatch.setattr(botproc, "_stop_hooks", [])
    monkeypatch.setattr(botproc, "_term", False)
    returned = threading.Event()

    def nested_signal():  # what a second SIGTERM during the first handler's set() does
        with botproc.STOP._cond:
            botproc._on_term()
        returned.set()

    t = threading.Thread(target=nested_signal, daemon=True)
    t.start()
    assert returned.wait(2), "the SIGTERM handler blocked on the Event's lock"


def test_watcher_sets_stop_and_calls_hooks_registered_late(monkeypatch):
    monkeypatch.setattr(botproc, "STOP", threading.Event())
    hooks: list = []
    monkeypatch.setattr(botproc, "_stop_hooks", hooks)
    monkeypatch.setattr(botproc, "_term", False)
    threading.Thread(target=botproc._term_watch, daemon=True).start()
    botproc._on_term()
    assert botproc.STOP.wait(2)
    late = threading.Event()
    hooks.append(late.set)  # a runner that registered after the signal
    assert late.wait(2)
    time.sleep(0.3)  # and it is called once, not on every pass
    assert len(hooks) == 1
