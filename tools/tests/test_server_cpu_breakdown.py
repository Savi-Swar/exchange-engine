"""The perf attribution rules of scripts/server_cpu_breakdown.py, on synthetic
`perf script` output (no perf or Linux needed)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "server_cpu_breakdown", REPO / "scripts" / "server_cpu_breakdown.py"
)
bd = importlib.util.module_from_spec(_spec)
sys.modules["server_cpu_breakdown"] = bd
_spec.loader.exec_module(bd)

SRV = "/tmp/b/src/server/exchange_server"
GRPC = "/usr/lib/x86_64-linux-gnu/libgrpc.so.29.0.0"
LIBC = "/usr/lib/x86_64-linux-gnu/libc.so.6"
PROTO = "/usr/lib/x86_64-linux-gnu/libprotobuf.so.32.0.12"

RISK = (
    "exchange::RiskEngine<exchange::Engine<exchange::ArrayLevels> >"
    "::apply(exchange::Message const&)"
)
PARSE = (
    "exchange::v1::OrderRequest::_InternalParse"
    "(char const*, google::protobuf::internal::ParseContext*)"
)
HANDLE = (
    "(anonymous namespace)::Service<exchange::RiskEngine<exchange::Engine<"
    "exchange::ArrayLevels> > >::handle(grpc::ServerContextBase*, "
    "exchange::v1::OrderRequest const&, exchange::v1::OrderResponse*)"
)

SCRIPT = f"""nexting_thread
\t    ffffffff8a1 tcp_sendmsg_locked+0x1a ([kernel.kallsyms])
\t    ffffffff8a2 tcp_sendmsg+0x2b ([kernel.kallsyms])
\t    ffffffff8a3 __sys_sendmsg+0x10 ([kernel.kallsyms])
\t    7f0000001 sendmsg+0x5 ({LIBC})
\t    7f0000002 grpc_core::TcpFlush+0x40 ({GRPC})

nexting_thread
\t    ffffffff8b1 _raw_spin_unlock_irqrestore+0x1 ([kernel.kallsyms])
\t    ffffffff8b2 try_to_wake_up+0x99 ([kernel.kallsyms])
\t    ffffffff8b3 futex_wake+0x10 ([kernel.kallsyms])

nexting_thread
\t    7f0000003 __memmove_avx_unaligned_erms+0x9 ({LIBC})
\t    5500001 {RISK}+0x77 ({SRV})

nexting_thread
\t    5500002 exchange::OrderBook<exchange::ArrayLevels>::add(exchange::Order*)+0x12 ({SRV})

nexting_thread
\t    5500003 {PARSE}+0x3 ({SRV})

nexting_thread
\t    5500004 {HANDLE}+0x1 ({SRV})

nexting_thread
\t    5500005 exchange::MarketDataBuilder::on_event(exchange::Event const&)+0x1 ({SRV})

nexting_thread
\t    7f0000004 malloc+0x1 ({LIBC})
\t    7f0000005 google::protobuf::Arena::Allocate+0x1 ({PROTO})

nexting_thread
\t    7f0000006 free+0x1 ({LIBC})

nexting_thread
\t    ffffffff8c1 entry_SYSCALL_64+0x1 ([kernel.kallsyms])
"""


def test_each_sample_lands_in_its_bucket():
    got = [bd.attribute(f)[0] for f in bd.parse_samples(SCRIPT)]
    assert got == [
        "kernel_network",  # tcp frames anywhere in the kernel stack
        "kernel_sched",  # wake-up, no network frame
        "risk",  # libc leaf charged to its caller; templates do not make it matching
        "matching",
        "protobuf",  # generated message code in our binary
        "glue",  # Service::handle, despite grpc:: in its argument list
        "market_data",
        "protobuf",  # malloc called from libprotobuf
        "libc_no_caller",
        "kernel_other",
    ]


def test_template_arguments_do_not_decide_the_bucket():
    assert bd.strip_templates("a::B<c::D<e> >::f") == "a::B::f"
    assert bd.classify_own("exchange::RiskEngine<exchange::OrderBook<x> >::apply(int)") == "risk"
    assert bd.classify_own("exchange::Engine<exchange::ArrayLevels>::apply(int)") == "matching"


def test_unparseable_lines_are_ignored_and_the_last_sample_counts():
    s = "comm\n\tgarbage\n\t    1 f+0x1 (" + SRV + ")"
    assert [bd.attribute(f)[0] for f in bd.parse_samples(s)] == ["glue"]


def test_network_wins_over_scheduling_when_a_stack_has_both():
    """The loopback receive path wakes the reader: tcp frames under a wake-up."""
    s = (
        "nexting_thread\n"
        "\t    1 _raw_spin_unlock_irqrestore+0x1 ([kernel.kallsyms])\n"
        "\t    2 try_to_wake_up+0x1 ([kernel.kallsyms])\n"
        "\t    3 ep_poll_callback+0x1 ([kernel.kallsyms])\n"
        "\t    4 sock_def_readable+0x1 ([kernel.kallsyms])\n"
        "\t    5 tcp_rcv_established+0x1 ([kernel.kallsyms])\n"
    )
    assert [bd.attribute(f)[0] for f in bd.parse_samples(s)] == ["kernel_network"]


def test_a_write_syscall_is_network_only_on_a_socket():
    def one(*syms):
        s = "t\n" + "".join(f"\t    1 {x}+0x1 ([kernel.kallsyms])\n" for x in syms)
        return [bd.attribute(f)[0] for f in bd.parse_samples(s)]

    assert one("ext4_buffered_write_iter", "vfs_write", "__x64_sys_write") == ["kernel_other"]
    assert one("eventfd_write", "vfs_write", "__x64_sys_write") == ["kernel_other"]
    assert one("tcp_sendmsg", "sock_write_iter", "vfs_write", "__x64_sys_write") == [
        "kernel_network"
    ]


def test_our_binary_names_are_read_without_the_anonymous_namespace():
    enc = (
        "(anonymous namespace)::Service<exchange::Engine<x> >"
        "::encode_entry(exchange::MdUpdate const&)"
    )
    assert bd.classify_own(enc) == "market_data"
    assert bd.classify_own(HANDLE) == "glue"
    assert bd.classify_own(
        "grpc::internal::CallOpSet<grpc::internal::CallOpSendMessage>::Fin()"
    ) == ("grpc")
    fh = (
        "std::_Function_handler<void (bool), grpc::internal::CallbackBidiHandler<a, b>"
        "::RunHandler(grpc::internal::MethodHandler::HandlerParameter const&)"
        "::{lambda(bool)#2}>::_M_invoke(std::_Any_data const&, bool&&)"
    )
    assert bd.classify_own(fh) == "grpc"
    assert bd.classify_own("std::_Sp_counted_base<(__gnu_cxx::_Lock_policy)2>::_M_release()") == (
        "glue"
    )
    assert bd.own_name("exchange::Logs::operator<<(int)") == "exchange::Logs::operator@"
