"""scripts/ci-deps-check.sh: ci-local.sh --no-docker checks the gRPC build's
dependencies before building, and on a miss exits 2 with one line naming the
command to use instead (a bare ci-local.sh on a fresh runner cost two lanes their
offload dispatches on 2026-12-31)."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CHECK = REPO / "scripts" / "ci-deps-check.sh"
CI_LOCAL = REPO / "scripts" / "ci-local.sh"
# The utilities the two scripts use before the check's verdict.
TOOLS = ("bash", "env", "dirname", "mktemp", "rm", "cat", "grep")


def instead() -> str:
    m = re.search(r"^INSTEAD='([^']*)'$", CHECK.read_text(), re.M)
    assert m, "INSTEAD not found"
    return m.group(1)


def sandbox(tmp: Path, fakes: dict[str, str]) -> dict[str, str]:
    """An env whose PATH holds only TOOLS (linked) and the given fake commands."""
    b = tmp / "bin"
    b.mkdir(parents=True)
    for t in TOOLS:
        real = shutil.which(t)
        assert real, t
        (b / t).symlink_to(real)
    for name, body in fakes.items():
        (b / name).write_text(f"#!/bin/sh\n{body}\n")
        (b / name).chmod(0o755)
    return {"PATH": str(b), "HOME": str(tmp), "TMPDIR": str(tmp)}


def run(cmd: list[str], env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60, cwd=REPO)


def test_the_command_to_use_instead_is_a_passing_ci_equivalents_install():
    """The line names the dependency install and ci-local call of an offload
    CI-equivalent; the committed offload log of one carries the same command."""
    log = (REPO / "tools/tests/evidence/raft_files_ab_cancelled/offload.log").read_text()
    cmd = next(ln for ln in log.splitlines() if ln.startswith("cmd: "))
    assert instead() in cmd
    assert "libgrpc++-dev" in instead() and instead().endswith("scripts/ci-local.sh --no-docker")


def test_no_protoc_and_no_cmake_exit_2_with_one_line(tmp_path):
    r = run(["bash", str(CHECK)], sandbox(tmp_path, {}))
    assert r.returncode == 2 and r.stdout == ""
    assert (
        r.stderr == f"ci-local.sh --no-docker: not found: protoc, cmake. Run instead: {instead()}\n"
    )


def test_a_missing_cmake_package_is_named(tmp_path):
    """protoc and cmake found, but the probe project finds no gRPC config: the line
    names the package. (The fake cmake prints what the probe prints on that miss.)"""
    for printed, named in (
        ('echo "-- CI_DEPS_MISSING gRPC"', "gRPC CMake package"),
        ('echo "-- CI_DEPS_MISSING Protobuf"', "Protobuf CMake package"),
        (
            'echo "-- CI_DEPS_MISSING Protobuf"; echo "-- CI_DEPS_MISSING gRPC"',
            "Protobuf CMake package, gRPC CMake package",
        ),
    ):
        env = sandbox(tmp_path / str(len(named)), {"protoc": "exit 0", "cmake": printed})
        r = run(["bash", str(CHECK)], env)
        assert r.returncode == 2, printed
        assert (
            r.stderr == f"ci-local.sh --no-docker: not found: {named}. Run instead: {instead()}\n"
        )
    env = sandbox(tmp_path / "b", {"protoc": "exit 0", "cmake": "exit 1"})
    r = run(["bash", str(CHECK)], env)
    assert r.returncode == 2 and "not found: a C++ compiler for cmake." in r.stderr


def probe_text() -> str:
    """The probe project the check writes (its heredoc between <<'CM' and CM)."""
    m = re.search(r"<<'CM'\n(.*?)\nCM\n", CHECK.read_text(), re.S)
    assert m, "probe heredoc not found"
    return m.group(1)


def finds(cmake: str) -> list[str]:
    """The Protobuf and gRPC lookups in order, up to gRPC's: find_package calls and the
    if/endif around the fallback, with QUIET and REQUIRED dropped (the probe never
    fails on a miss; it reports it)."""
    out = []
    for ln in cmake.splitlines():
        ln = re.sub(r"\s+(QUIET|REQUIRED)\b", "", ln.strip())
        if re.match(r"find_package\((Protobuf|gRPC)\b|if\(NOT Protobuf_FOUND\)|endif\(\)", ln):
            out.append(ln)
        if ln.startswith("find_package(gRPC"):
            break
    return out


def test_the_probe_looks_up_the_packages_as_the_server_build_does():
    server = (REPO / "src" / "server" / "CMakeLists.txt").read_text()
    want = [
        "find_package(Protobuf CONFIG)",
        "if(NOT Protobuf_FOUND)",
        "find_package(Protobuf)",
        "endif()",
        "find_package(gRPC CONFIG)",
    ]
    assert finds(server) == want
    assert finds(probe_text()) == want


@pytest.mark.skipif(not shutil.which("cmake"), reason="no cmake on this machine")
def test_the_probe_reports_each_package_real_cmake_does_not_find(tmp_path):
    (tmp_path / "CMakeLists.txt").write_text(probe_text() + "\n")
    off = ["-DCMAKE_DISABLE_FIND_PACKAGE_Protobuf=ON", "-DCMAKE_DISABLE_FIND_PACKAGE_gRPC=ON"]
    r = subprocess.run(
        ["cmake", "-S", str(tmp_path), "-B", str(tmp_path / "b"), *off],
        capture_output=True, text=True, timeout=120,
    )  # fmt: skip
    assert r.returncode == 0, r.stderr[-2000:]
    lines = [ln for ln in r.stdout.splitlines() if "CI_DEPS_MISSING" in ln]
    assert lines == ["-- CI_DEPS_MISSING Protobuf", "-- CI_DEPS_MISSING gRPC"], r.stdout


def test_ci_local_no_docker_stops_at_the_check_and_only_then(tmp_path):
    env = sandbox(tmp_path, {})
    r = run(["bash", str(CI_LOCAL), "--no-docker", "--no-python", "--no-smoke", "--no-asan"], env)
    assert r.returncode == 2
    assert r.stderr.splitlines() == [
        f"ci-local.sh --no-docker: not found: protoc, cmake. Run instead: {instead()}"
    ]
    src = CI_LOCAL.read_text()
    assert re.search(
        r'if \[ "\$docker" = 0 \]; then\n  scripts/ci-deps-check.sh \|\| exit \$\?\nfi', src
    )
    assert src.index("scripts/ci-deps-check.sh ||") < src.index('if [ "$docker" = 1 ]')


@pytest.mark.skipif(
    not shutil.which("protoc") or not shutil.which("cmake"),
    reason="no gRPC toolchain on this machine (the check's own miss path is tested above)",
)
def test_the_installed_toolchain_passes(tmp_path):
    """Where the gRPC build works (Homebrew's grpc and protobuf on the Mac, apt's on a
    runner), the check passes and prints nothing."""
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    r = run(["bash", str(CHECK)], {**os.environ, "TMPDIR": str(tmp)})
    assert (r.returncode, r.stdout, r.stderr) == (0, "", ""), r.stderr
    assert list(tmp.iterdir()) == [], "the probe's temp dir is removed"
