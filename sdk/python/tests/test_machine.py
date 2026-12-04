from exchange_sdk.machine import parse_ps, parse_swap

PS = """\
    1     0   0.3   20000 /sbin/launchd
  500     1  97.0  300000 /usr/libexec/mediaanalysisd
  600     1   2.0 2500000 /Applications/Ollama.app/Contents/Resources/ollama
  700     1  10.0  400000 /usr/bin/python3
  800   700  99.0  100000 /tmp/exchange_server
garbage line
"""


def test_parse_ps_keeps_busy_or_big_foreign_processes():
    heavy = parse_ps(PS, own={700})
    assert [p["command"] for p in heavy] == ["mediaanalysisd", "ollama"]
    assert heavy[1]["rss_gb"] == 2.38
    assert heavy[0]["cpu_pct"] == 97.0


def test_parse_ps_excludes_own_children():
    assert all(p["pid"] != 800 for p in parse_ps(PS, own={700}))
    assert any(p["pid"] == 800 for p in parse_ps(PS, own=set()))


def test_parse_swap_units():
    assert parse_swap("vm.swapusage: total = 2048.00M  used = 512.25M  free = 1535.75M") == 512.2
    assert parse_swap("vm.swapusage: total = 4.00G  used = 1.50G  free = 2.50G") == 1536.0
    assert parse_swap("nonsense") is None
