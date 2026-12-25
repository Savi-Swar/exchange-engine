"""k8s/exchange-deployments.yaml (bench/predictions/2026-12-25-podkill-deployments.md) is the
default StatefulSet's pod with two changes only: the shard index in its args and a 500m CPU
request. The default manifest keeps its 1 CPU request."""

from __future__ import annotations

import copy
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]


def docs(name: str) -> list[dict]:
    return [d for d in yaml.safe_load_all((REPO / "k8s" / name).read_text()) if d]


def test_three_one_pod_deployments_and_their_nodeports():
    d = docs("exchange-deployments.yaml")
    deps = [x for x in d if x["kind"] == "Deployment"]
    svcs = [x for x in d if x["kind"] == "Service"]
    assert [x["metadata"]["name"] for x in deps] == ["exchange-s0", "exchange-s1", "exchange-s2"]
    for n, (dep, svc) in enumerate(zip(deps, svcs, strict=True)):
        labels = {"app": "exchange", "shard": str(n)}
        assert dep["spec"]["replicas"] == 1
        assert dep["spec"]["selector"]["matchLabels"] == labels
        assert dep["spec"]["template"]["metadata"]["labels"] == labels
        assert svc["metadata"]["name"] == f"exchange-{n}"
        assert svc["spec"]["selector"] == labels
        assert svc["spec"]["ports"][0]["nodePort"] == 30051 + n  # as k8s/nodeports.yaml
        assert (
            f"--shard {n} --shards 3" in dep["spec"]["template"]["spec"]["containers"][0]["args"][0]
        )


def test_the_pod_differs_from_the_statefulsets_only_in_args_and_cpu_request():
    sts = next(x for x in docs("exchange.yaml") if x["kind"] == "StatefulSet")
    base = sts["spec"]["template"]["spec"]
    assert base["containers"][0]["resources"]["requests"]["cpu"] == "1"
    for dep in (x for x in docs("exchange-deployments.yaml") if x["kind"] == "Deployment"):
        pod = copy.deepcopy(dep["spec"]["template"]["spec"])
        assert pod["containers"][0]["resources"]["requests"]["cpu"] == "500m"
        a, b = copy.deepcopy(base), pod
        for p in (a, b):
            p["containers"][0].pop("args")
            p["containers"][0]["resources"]["requests"].pop("cpu")
        assert a == b
