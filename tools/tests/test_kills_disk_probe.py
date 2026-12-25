"""scripts/kills_disk_probe.py: the backing disks of the probe's filesystem."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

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
    if model is not None:
        (d / "device" / "model").write_text(model + "    \n")
    for p in parts:
        (d / p).mkdir()
        (d / p / "partition").write_text("1\n")
    return d


def stacked(sysfs: Path, name: str, under: list[Path]) -> Path:
    """/sys/devices/virtual/block/NAME with slaves/ linking to the nodes under it."""
    d = sysfs / "devices" / "virtual" / "block" / name
    (d / "slaves").mkdir(parents=True)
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
    monkeypatch.setattr(
        probe, "backing_disks", lambda p: [{"name": "sda", "model": "Virtual Disk"}]
    )
    out = tmp_path / "out.jsonl"
    p = probe.Probe(tmp_path / "d.dat", out, 10.0, 10.0)
    p.stop = True  # one start line, no loop
    p.run()
    import json

    first = json.loads(out.read_text().splitlines()[0])
    assert first["type"] == "start"
    assert first["backing_disks"] == [{"name": "sda", "model": "Virtual Disk"}]


def test_a_blank_model_file_reads_as_none(tmp_path):
    d = disk(tmp_path, "vda", None)
    (d / "device" / "model").write_text("   \n")
    assert probe.disks_under(d.resolve()) == [{"name": "vda", "model": None}]
