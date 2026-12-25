"""scripts/kills_disk_probe.py: the backing disks of the probe's filesystem."""

from __future__ import annotations

import importlib.util
import json
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "kills_disk_probe", ROOT / "scripts/kills_disk_probe.py"
)
probe = importlib.util.module_from_spec(spec)
sys.modules["kills_disk_probe"] = probe
spec.loader.exec_module(probe)


def disk(sysfs: Path, name: str, model: str | None, parts: tuple[str, ...] = ()) -> Path:
    """/sys/devices/.../block/NAME with device/model and partitions NAMEpN."""
    d = sysfs / "devices" / "pci0000:00" / "block" / name
    (d / "device").mkdir(parents=True)
    (d / "dev").write_text("259:0\n")
    if model is not None:
        (d / "device" / "model").write_text(model + "    \n")
    for p in parts:
        (d / p).mkdir()
        (d / p / "partition").write_text("1\n")
        (d / p / "dev").write_text("259:1\n")
    return d


def stacked(sysfs: Path, name: str, under: list[Path]) -> Path:
    """/sys/devices/virtual/block/NAME with slaves/ linking to the nodes under it."""
    d = sysfs / "devices" / "virtual" / "block" / name
    (d / "slaves").mkdir(parents=True)
    (d / "dev").write_text("252:0\n")
    for u in under:
        (d / "slaves" / u.name).symlink_to(u)
    return d


def test_a_partition_gives_its_disk(tmp_path):
    sda = disk(tmp_path, "sda", "Virtual Disk", ("sda1",))
    assert probe.disks_under((sda / "sda1").resolve()) == [{"name": "sda", "model": "Virtual Disk"}]


def test_a_whole_disk_gives_itself(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "MSFT NVMe Accelerator v1.0")
    assert probe.disks_under(nv.resolve()) == [
        {"name": "nvme0n1", "model": "MSFT NVMe Accelerator v1.0"}
    ]


def test_device_mapper_over_two_nvme_devices_gives_both_sorted(tmp_path):
    # The AWS runners of run 51657856929: cow-root (dm-0) on nvme0n1p1 and on nvme1n1.
    ebs = disk(tmp_path, "nvme0n1", "Amazon Elastic Block Store", ("nvme0n1p1",))
    inst = disk(tmp_path, "nvme1n1", "Amazon EC2 NVMe Instance Storage")
    dm = stacked(tmp_path, "dm-0", [inst, ebs / "nvme0n1p1"])
    assert probe.disks_under(dm.resolve()) == [
        {"name": "nvme0n1", "model": "Amazon Elastic Block Store"},
        {"name": "nvme1n1", "model": "Amazon EC2 NVMe Instance Storage"},
    ]


def test_two_levels_of_stacking_and_a_disk_without_a_model(tmp_path):
    a = disk(tmp_path, "sdb", None, ("sdb1",))
    b = disk(tmp_path, "sdc", "Disk C", ("sdc1",))
    md = stacked(tmp_path, "md0", [a / "sdb1", b / "sdc1"])
    dm = stacked(tmp_path, "dm-1", [md])
    assert probe.disks_under(dm.resolve()) == [
        {"name": "sdb", "model": None},
        {"name": "sdc", "model": "Disk C"},
    ]


def test_a_disk_reached_twice_is_listed_once(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M", ("nvme0n1p1", "nvme0n1p2"))
    dm = stacked(tmp_path, "dm-0", [nv / "nvme0n1p1", nv / "nvme0n1p2"])
    assert probe.disks_under(dm.resolve()) == [{"name": "nvme0n1", "model": "M"}]


def test_backing_disks_reads_the_files_st_dev(tmp_path, monkeypatch):
    sda = disk(tmp_path, "sda", "Virtual Disk", ("sda1",))
    f = tmp_path / "probe.dat"
    f.write_bytes(b"x")
    dev = f.stat().st_dev
    link = tmp_path / "dev" / "block" / f"{probe.os.major(dev)}:{probe.os.minor(dev)}"
    link.parent.mkdir(parents=True)
    link.symlink_to(sda / "sda1")
    assert probe.backing_disks(f, sys_root=tmp_path) == [{"name": "sda", "model": "Virtual Disk"}]


def test_backing_disks_is_none_without_a_sysfs_entry(tmp_path):
    f = tmp_path / "probe.dat"
    f.write_bytes(b"x")
    assert probe.backing_disks(f, sys_root=tmp_path) is None
    assert probe.backing_disks(tmp_path / "missing", sys_root=tmp_path) is None


def test_the_start_line_carries_backing_disks(tmp_path, monkeypatch):
    seen = []

    def stub(p):
        seen.append(p)
        return [{"name": "sda", "model": "Virtual Disk"}]

    monkeypatch.setattr(probe, "backing_disks", stub)
    out = tmp_path / "out.jsonl"
    p = probe.Probe(tmp_path / "d.dat", out, 10.0, 10.0)
    p.stop = True  # one start line, no loop
    p.run()
    first = json.loads(out.read_text().splitlines()[0])
    assert first["type"] == "start"
    assert first["backing_disks"] == [{"name": "sda", "model": "Virtual Disk"}]
    assert seen == [tmp_path / "d.dat"]  # the data file, not another path


def test_a_blank_model_file_reads_as_none(tmp_path):
    d = disk(tmp_path, "vda", None)
    (d / "device" / "model").write_text("   \n")
    assert probe.disks_under(d.resolve()) == [{"name": "vda", "model": None}]


def test_a_cycle_of_stacked_devices_ends_with_no_disk(tmp_path):
    a = stacked(tmp_path, "dm-0", [])
    b = stacked(tmp_path, "dm-1", [a])
    (a / "slaves" / "dm-1").symlink_to(b)
    got = []
    t = threading.Thread(target=lambda: got.append(probe.disks_under(a.resolve())), daemon=True)
    t.start()
    t.join(timeout=5.0)  # a walk that loops fails here in seconds, not at the job's limit
    assert not t.is_alive(), "the walk did not end within 5 s"
    assert got == [[]]


def test_a_dangling_slave_link_is_skipped(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M")
    dm = stacked(tmp_path, "dm-0", [nv])
    (dm / "slaves" / "gone").symlink_to(tmp_path / "devices" / "virtual" / "block" / "nowhere")
    assert probe.disks_under(dm.resolve()) == [{"name": "nvme0n1", "model": "M"}]


def test_nested_device_mapper_over_md_over_partitions(tmp_path):
    a = disk(tmp_path, "nvme0n1", "A", ("nvme0n1p1",))
    b = disk(tmp_path, "nvme1n1", "B", ("nvme1n1p1",))
    md = stacked(tmp_path, "md127", [a / "nvme0n1p1", b / "nvme1n1p1"])
    inner = stacked(tmp_path, "dm-1", [md])
    outer = stacked(tmp_path, "dm-2", [inner])
    assert probe.disks_under(outer.resolve()) == [
        {"name": "nvme0n1", "model": "A"},
        {"name": "nvme1n1", "model": "B"},
    ]


def test_a_partition_whose_parent_is_not_a_block_device_stands_for_itself(tmp_path):
    loose = tmp_path / "devices" / "virtual" / "block" / "loop0p1"
    (loose / "device").mkdir(parents=True)
    (loose / "partition").write_text("1\n")
    (loose / "device" / "model").write_text("L\n")
    assert probe.disks_under(loose.resolve()) == [{"name": "loop0p1", "model": "L"}]


def test_only_the_model_string_is_recorded(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M")
    (nv / "device" / "serial").write_text("SERIAL123\n")
    (nv / "wwid").write_text("eui.0123456789abcdef\n")
    (nv / "device" / "wwid").write_text("eui.0123456789abcdef\n")
    got = probe.disks_under(nv.resolve())
    assert got == [{"name": "nvme0n1", "model": "M"}]
    assert all(set(d) == {"name", "model"} for d in got)
    assert "SERIAL123" not in repr(got) and "eui." not in repr(got)


def test_the_failover_scorer_reads_old_and_new_start_lines_alike():
    """Old probe files (no backing_disks) and new ones give the scorer the same answer."""
    sspec = importlib.util.spec_from_file_location(
        "failover_ab_score_for_probe_test", ROOT / "scripts/failover_ab_score.py"
    )
    score = importlib.util.module_from_spec(sspec)
    sspec.loader.exec_module(score)
    ab = {"host": "h", "gh_run_id": "1"}
    blocks = {(0, b): {"cpu_model": "C", "ab": ab} for b in range(score.BLOCKS)}
    old = {
        "type": "start",
        "t_ns": 1,
        "matrix_run": 0,
        "host": "h",
        "gh_run_id": "1",
        "cpu_model": "C",
        "disk_model": None,
    }
    new = {**old, "backing_disks": [{"name": "nvme0n1", "model": "Amazon Elastic Block Store"}]}
    assert score.runner_problems(blocks, {0: [old]}, 0) == score.runner_problems(
        blocks, {0: [new]}, 0
    )
    assert score.runner_problems(blocks, {0: [new]}, 0) == {b: [] for b in range(score.BLOCKS)}


def linked(sysfs: Path, node: Path) -> Path:
    """A file whose st_dev's /sys/dev/block entry (under sysfs) links to node."""
    f = sysfs / "probe.dat"
    f.write_bytes(b"x")
    dev = f.stat().st_dev
    link = sysfs / "dev" / "block" / f"{probe.os.major(dev)}:{probe.os.minor(dev)}"
    link.parent.mkdir(parents=True, exist_ok=True)
    link.symlink_to(node)
    return f


def test_a_model_that_is_not_utf8_gives_none_not_an_exception(tmp_path):
    nv = disk(tmp_path, "nvme0n1", None)
    (nv / "device" / "model").write_bytes(b"\xff\xfe bad \x80\n")
    assert probe.backing_disks(linked(tmp_path, nv), sys_root=tmp_path) is None


def test_a_slaves_directory_that_cannot_be_listed_gives_none(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M")
    dm = stacked(tmp_path, "dm-0", [nv])
    f = linked(tmp_path, dm)
    (dm / "slaves").chmod(0)
    try:
        if probe.os.access(dm / "slaves", probe.os.R_OK):
            pytest.skip("running as a user that can read a mode-0 directory")
        assert probe.backing_disks(f, sys_root=tmp_path) is None
    finally:
        (dm / "slaves").chmod(0o755)


def test_a_slave_linking_to_itself_is_skipped_on_every_python(tmp_path):
    # Lax resolve() raises on 3.12 and returns the path from 3.13; follow() is strict,
    # so the walk completes and finds no disk on every version.
    dm = stacked(tmp_path, "dm-0", [])
    (dm / "slaves" / "loop").symlink_to(dm / "slaves" / "loop")
    assert probe.backing_disks(linked(tmp_path, dm), sys_root=tmp_path) == []


def test_a_self_linked_slave_beside_a_real_disk_keeps_the_disk(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M")
    dm = stacked(tmp_path, "dm-0", [nv])
    (dm / "slaves" / "loop").symlink_to(dm / "slaves" / "loop")
    assert probe.backing_disks(linked(tmp_path, dm), sys_root=tmp_path) == [
        {"name": "nvme0n1", "model": "M"}
    ]


def test_a_device_entry_that_leads_nowhere_gives_none(tmp_path):
    f = tmp_path / "probe.dat"
    f.write_bytes(b"x")
    dev = f.stat().st_dev
    link = tmp_path / "dev" / "block" / f"{probe.os.major(dev)}:{probe.os.minor(dev)}"
    link.parent.mkdir(parents=True)
    link.symlink_to(link)  # a loop: lax resolve() differs by version, follow() does not
    assert probe.backing_disks(f, sys_root=tmp_path) is None


def test_follow_is_none_for_a_loop_and_a_dangling_link(tmp_path):
    (tmp_path / "loop").symlink_to(tmp_path / "loop")
    (tmp_path / "dang").symlink_to(tmp_path / "nowhere")
    (tmp_path / "real").mkdir()
    (tmp_path / "ok").symlink_to(tmp_path / "real")
    assert probe.follow(tmp_path / "loop") is None
    assert probe.follow(tmp_path / "dang") is None
    assert probe.follow(tmp_path / "ok") == (tmp_path / "real").resolve()


def test_the_probe_still_writes_its_start_line_when_the_walk_raises(tmp_path, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("symlink loop")

    monkeypatch.setattr(probe, "disks_under", boom)
    nv = disk(tmp_path, "nvme0n1", "M")
    linked(tmp_path, nv)
    real = probe.backing_disks
    monkeypatch.setattr(probe, "backing_disks", lambda p: real(p, sys_root=tmp_path))
    out = tmp_path / "out.jsonl"
    p = probe.Probe(tmp_path / "probe.dat", out, 10.0, 10.0)
    p.stop = True
    p.run()
    first = json.loads(out.read_text().splitlines()[0])
    assert first["type"] == "start" and first["backing_disks"] is None


def test_a_slave_link_outside_the_sysfs_root_is_not_followed(tmp_path):
    sysfs = tmp_path / "sys"
    outside = tmp_path / "elsewhere" / "block" / "evil"
    (outside / "device").mkdir(parents=True)
    (outside / "device" / "model").write_text("SECRET\n")
    nv = disk(sysfs, "nvme0n1", "M")
    dm = stacked(sysfs, "dm-0", [nv, outside])
    got = probe.backing_disks(linked(sysfs, dm), sys_root=sysfs)
    assert got == [{"name": "nvme0n1", "model": "M"}]


def test_only_the_first_line_of_a_model_is_kept(tmp_path):
    nv = disk(tmp_path, "nvme0n1", None)
    (nv / "device" / "model").write_text("Model A  \nsecond line\n")
    assert probe.disks_under(nv.resolve()) == [{"name": "nvme0n1", "model": "Model A"}]


def old_disk_model_read(disk: Path) -> str:
    """disk_model's model read before the first-line rule (d05c016)."""
    return (disk / "device" / "model").read_text().strip()


@pytest.mark.parametrize(
    "raw",
    [
        "Virtual Disk    \n",
        "MSFT NVMe Accelerator v1.0\n",
        "Amazon Elastic Block Store              \n",
        "  M  ",
    ],
)
def test_disk_model_reads_a_one_line_model_exactly_as_before(tmp_path, raw):
    nv = disk(tmp_path, "nvme0n1", None, ("nvme0n1p1",))
    (nv / "device" / "model").write_text(raw)
    got = probe.disk_model(linked(tmp_path, nv / "nvme0n1p1"), sys_root=tmp_path)
    assert got == old_disk_model_read(nv) and got.encode() == old_disk_model_read(nv).encode()


def test_disk_model_keeps_a_models_first_line_and_blank_stays_empty(tmp_path):
    nv = disk(tmp_path, "nvme0n1", None)
    (nv / "device" / "model").write_text("Model A  \nsecond line\n")
    assert probe.disk_model(linked(tmp_path, nv), sys_root=tmp_path) == "Model A"
    (nv / "device" / "model").write_text("   \n")
    assert probe.disk_model(tmp_path / "probe.dat", sys_root=tmp_path) == ""


def test_disk_model_with_a_non_utf8_model_gives_none(tmp_path):
    nv = disk(tmp_path, "nvme0n1", None)
    (nv / "device" / "model").write_bytes(b"\xff\xfe bad \x80\n")
    assert probe.disk_model(linked(tmp_path, nv), sys_root=tmp_path) is None


def test_the_start_line_is_written_when_the_probe_files_own_disk_has_a_bad_model(
    tmp_path, monkeypatch
):
    nv = disk(tmp_path, "nvme0n1", None)
    (nv / "device" / "model").write_bytes(b"\xff\xfe bad \x80\n")
    data = linked(tmp_path, nv)
    real_dm, real_bd = probe.disk_model, probe.backing_disks
    monkeypatch.setattr(probe, "disk_model", lambda p: real_dm(p, sys_root=tmp_path))
    monkeypatch.setattr(probe, "backing_disks", lambda p: real_bd(p, sys_root=tmp_path))
    out = tmp_path / "out.jsonl"
    p = probe.Probe(data, out, 10.0, 10.0)
    p.stop = True
    p.run()
    first = json.loads(out.read_text().splitlines()[0])
    assert first["type"] == "start"
    assert first["disk_model"] is None and first["backing_disks"] is None


def test_a_node_directly_under_the_sysfs_root_does_not_take_the_root_as_its_disk(tmp_path):
    (tmp_path / "dev" / "block").mkdir(parents=True)  # sysfs has a dev directory at its root
    node = tmp_path / "sda1"
    node.mkdir()
    (node / "partition").write_text("1\n")
    assert probe.disks_under(node.resolve()) == [{"name": "sda1", "model": None}]


def test_follow_treats_runtime_error_as_leading_nowhere(tmp_path, monkeypatch):
    # Up to 3.12 a strict self-link raises RuntimeError; pin that branch on any Python.
    def boom(self, strict=False):
        raise RuntimeError("Symlink loop")

    monkeypatch.setattr(probe.Path, "resolve", boom)
    assert probe.follow(tmp_path / "x") is None


def test_a_slave_that_is_a_plain_file_is_not_a_disk(tmp_path):
    nv = disk(tmp_path, "nvme0n1", "M")
    dm = stacked(tmp_path, "dm-0", [nv])
    (tmp_path / "junk").write_text("x")
    (dm / "slaves" / "junk").symlink_to(tmp_path / "junk")
    assert probe.backing_disks(linked(tmp_path, dm), sys_root=tmp_path) == [
        {"name": "nvme0n1", "model": "M"}
    ]


def test_the_start_line_carries_the_probe_files_disk_model(tmp_path, monkeypatch):
    nv = disk(tmp_path, "nvme0n1", "Model A")
    data = linked(tmp_path, nv)
    real_dm, real_bd = probe.disk_model, probe.backing_disks
    monkeypatch.setattr(probe, "disk_model", lambda p: real_dm(p, sys_root=tmp_path))
    monkeypatch.setattr(probe, "backing_disks", lambda p: real_bd(p, sys_root=tmp_path))
    out = tmp_path / "out.jsonl"
    p = probe.Probe(data, out, 10.0, 10.0)
    p.stop = True
    p.run()
    first = json.loads(out.read_text().splitlines()[0])
    assert first["disk_model"] == "Model A" == real_dm(data, sys_root=tmp_path)


def test_cpu_model_gives_none_on_an_unreadable_or_non_utf8_cpuinfo(tmp_path):
    f = tmp_path / "cpuinfo"
    f.write_text("processor : 0\nmodel name\t: Test CPU  \n")
    assert probe.cpu_model(f) == "Test CPU"
    f.write_bytes(b"model name : \xff\xfe\n")
    assert probe.cpu_model(f) is None
    assert probe.cpu_model(tmp_path / "missing") is None


def test_mount_of_skips_short_lines_and_gives_none_on_a_bad_file(tmp_path):
    f = tmp_path / "mounts"
    (tmp_path / "mnt" / "x").mkdir(parents=True)
    target = tmp_path / "mnt" / "x" / "probe.dat"
    target.write_text("")
    f.write_text(f"short line\n/dev/a / ext4 rw 0 0\n/dev/b {tmp_path / 'mnt'} ext4 ro 0 0\n")
    got = probe.mount_of(target, f)
    assert got == {
        "device": "/dev/b",
        "mount": str(tmp_path / "mnt"),
        "fstype": "ext4",
        "options": "ro",
    }
    f.write_bytes(b"/dev/a / ext4 \xff 0 0\n")
    assert probe.mount_of(target, f) is None
    assert probe.mount_of(target, tmp_path / "missing") is None
