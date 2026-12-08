"""The rkv conformance workflow and the vendored golden vectors name one storage-engine commit."""

import hashlib
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "fixtures" / "rkv" / "SOURCE"
VECTORS = ROOT / "fixtures" / "rkv" / "protocol-vectors.json"
WORKFLOW = ROOT / ".github" / "workflows" / "rkv.yml"
# sha256 of docs/protocol-vectors.json at the commit in SOURCE; a re-vendor updates both.
VECTORS_SHA256 = "5ebab642c966c14625c293d73d4d721cc6312d0fe14963516d53250a8cea1e1e"


def source_commit():
    m = re.search(r"^commit: ([0-9a-f]{40})$", SOURCE.read_text(), re.M)
    assert m, "fixtures/rkv/SOURCE has no full commit sha"
    return m.group(1)


def test_workflow_pins_the_vendored_commit():
    wf = WORKFLOW.read_text()
    uses = re.findall(r"uses: Savi-Swar/storage-engine/\.github/actions/rkv-cluster@(\S+)", wf)
    refs = re.findall(r"^\s+ref: (\S+)$", wf, re.M)
    assert uses and set(uses) == {source_commit()}, uses
    assert len(refs) == len(uses) and set(refs) == {source_commit()}, (
        "each use of the action pins the same commit in its ref input"
    )


def test_vendored_vectors_unchanged():
    assert hashlib.sha256(VECTORS.read_bytes()).hexdigest() == VECTORS_SHA256
