"""scripts/perf_kernel_split.py: perf script stacks -> (role, thread group, kind, detail)."""

from __future__ import annotations

import importlib.util

from test_replication import REPO

spec = importlib.util.spec_from_file_location(
    "perf_kernel_split", REPO / "scripts" / "perf_kernel_split.py"
)
pks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pks)

K = "[kernel.kallsyms]"
SCRIPT = f"""\
raft-send-1 100/105
\tffffffff81000001 copy_user_generic ({K})
\tffffffff81000002 tcp_sendmsg_locked ({K})
\tffffffff81000003 __x64_sys_sendmsg ({K})
\tffffffff81000004 do_syscall_64 ({K})
\t7f0000000001 sendmsg (/usr/lib/x86_64-linux-gnu/libc.so.6)

nexting_thread 200/210
\tffffffff81000010 finish_task_switch.isra.0 ({K})
\tffffffff81000011 __schedule ({K})
\tffffffff81000012 futex_wait ({K})
\tffffffff81000013 __x64_sys_futex ({K})
\t7f0000000002 syscall (/usr/lib/x86_64-linux-gnu/libc.so.6)

raft-loop 100/101
\t5600000001 raft::Node::step (/home/runner/work/build/src/server/exchange_server)
\t5600000002 RaftHost::loop (/home/runner/work/build/src/server/exchange_server)

nexting_thread 200/211
\t7f0000000003 grpc_core::Something (/usr/lib/x86_64-linux-gnu/libgrpc.so.10)

lg-read 300/301
\tffffffff81000020 tcp_v4_rcv ({K})
\tffffffff81000021 net_rx_action ({K})
\tffffffff81000022 __do_softirq ({K})
\tffffffff81000023 irq_exit_rcu ({K})

swapper 0/0
\tffffffff81000030 intel_idle ({K})

bin-work 100/107
\tffffffff81000040 clear_page_erms ({K})
\tffffffff81000041 asm_exc_page_fault ({K})
\t5600000003 memcpy (/usr/lib/x86_64-linux-gnu/libc.so.6)

kworker/1:0 55/55
\tffffffff81000050 process_one_work ({K})
\tffffffff81000051 worker_thread ({K})
"""


def test_classifies_each_kind():
    got = dict(
        ((r, g, k, d), n)
        for r, g, k, d, n in pks.rows(
            pks.split(SCRIPT, {"100": "leader", "200": "follower", "300": "loadgen"})
        )
    )
    assert got == {
        ("leader", "raft-send", "syscall", "sendmsg:net"): 1,
        ("follower", "nexting_thread", "syscall", "futex:sched"): 1,
        ("leader", "raft-loop", "user", "self"): 1,
        ("follower", "nexting_thread", "user", "grpc"): 1,
        ("loadgen", "lg-read", "softirq", ""): 1,
        ("idle", "", "idle", ""): 1,
        ("leader", "bin-work", "kernel", "asm_exc_page_fault"): 1,
        ("other", "kworker/1:", "kernel", "worker_thread"): 1,
    }


def test_outermost_syscall_wins_and_group_strips_number():
    s = f"""\
raft-send-2 9/9
\tffffffff81000001 ep_poll ({K})
\tffffffff81000002 do_epoll_wait ({K})
\tffffffff81000003 __x64_sys_epoll_wait ({K})
\tffffffff81000004 __se_sys_epoll_pwait ({K})
"""
    assert pks.rows(pks.split(s, {})) == [["other", "raft-send", "syscall", "epoll_pwait:other", 1]]
