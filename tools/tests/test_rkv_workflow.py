"""rkv.yml: only a run whose jobs will run joins a cancelling concurrency group."""

import re
from pathlib import Path

WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "rkv.yml"


def block(text, start, end):
    """The folded scalar after `start`, up to the line that starts with `end`, as one line."""
    m = re.search(rf"^\s*{re.escape(start)}\n(.*?)^\s*{re.escape(end)}", text, re.M | re.S)
    assert m, start
    return " ".join(m.group(1).split())


def test_the_group_condition_is_the_jobs_if():
    wf = WORKFLOW.read_text()
    found = re.findall(r"^    if: >-\n(.*?)^    runs-on:", wf, re.M | re.S)
    ifs = [" ".join(m.split()) for m in found]
    assert len(ifs) == 2 and ifs[0] == ifs[1], ifs  # conformance, replication-on-rkv
    group = block(wf, "group: >-", "cancel-in-progress: true")
    assert group == (
        "${{ (" + ifs[0] + ") && (github.event_name == 'push' && format('rkv-push-{0}', github.sha)"
        " || format('rkv-{0}', github.ref)) || format('rkv-noop-{0}', github.run_id) }}"
    ), group
