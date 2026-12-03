"""README numbers: generated from committed JSON or declared; the check must fail otherwise."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

from exchange_tools.readme_check import matches, run

REPO = Path(__file__).resolve().parents[2]
SITE = REPO / "tools" / "exchange_tools" / "site.py"


def copy_repo_docs(tmp: Path) -> tuple[Path, Path, Path]:
    """README, manifest and results in a scratch tree so tests can break them."""
    shutil.copy(REPO / "README.md", tmp / "README.md")
    shutil.copy(REPO / "readme-numbers.json", tmp / "readme-numbers.json")
    shutil.copytree(REPO / "bench" / "results", tmp / "bench" / "results")
    return tmp / "README.md", tmp / "readme-numbers.json", tmp / "bench" / "results"


def test_repo_readme_passes():
    errs = run(REPO / "README.md", REPO / "bench" / "results", REPO / "readme-numbers.json", SITE)
    assert errs == [], "\n".join(errs)


def test_hand_typed_number_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    readme.write_text(
        readme.read_text().replace("## Limits", "Quick runs reached 18M msgs/s.\n\n## Limits")
    )
    errs = run(readme, results, manifest, SITE)
    assert any("undeclared number '18'" in e for e in errs), errs


def test_stale_generated_block_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    readme.write_text(readme.read_text().replace("| 89.05 / 126.7", "| 84.3 / 126.7", 1))
    errs = run(readme, results, manifest, SITE)
    assert any("block chaos" in e for e in errs), errs


def test_measured_entry_must_match_its_json(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    readme.write_text(readme.read_text().replace("ticks every 41 ns", "ticks every 42 ns"))
    m = json.loads(manifest.read_text())
    m["measured"][0]["context"] = "ticks every 42 ns (24 MHz)"
    m["measured"][0]["number"] = "42"
    for e in m["literal"]:
        e["context"] = e["context"].replace("ticks every 41 ns", "ticks every 42 ns")
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("measured '42'" in e and "= 41" in e for e in errs), errs


def test_stale_manifest_entry_fails(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    m["literal"].append({"context": "a sentence that is gone", "number": "7", "reason": "x"})
    manifest.write_text(json.dumps(m))
    errs = run(readme, results, manifest, SITE)
    assert any("stale" in e for e in errs), errs


def test_literal_needs_a_reason(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    m = json.loads(manifest.read_text())
    m["literal"][0]["reason"] = ""
    manifest.write_text(json.dumps(m))
    assert any("needs a reason" in e for e in run(readme, results, manifest, SITE))


def test_site_page_text_numbers_are_declared(tmp_path):
    readme, manifest, results = copy_repo_docs(tmp_path)
    site = tmp_path / "site.py"
    site.write_text(SITE.read_text() + '\nX = "<p>p99 under 400 µs</p>"\n')
    errs = run(readme, results, manifest, site)
    assert any("'400' in a site.py" in e for e in errs), errs


def test_matches_uses_the_printed_precision():
    assert matches("89.05", 89.05)
    assert matches("90,070", 90070)
    assert matches("0.46", 0.004563, scale=100)
    assert not matches("84.3", 89.05)
