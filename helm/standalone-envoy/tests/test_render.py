"""使用 Helm 3 和 PyYAML 验证所有策略组合。"""
from pathlib import Path
import subprocess
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1]


def render(*settings, invalid=False):
    args = ["helm", "template", "deepseek", str(CHART), "-n", "ai"]
    for setting in settings:
        args.extend(["--set", setting])
    result = subprocess.run(args, capture_output=True, text=True)
    if invalid:
        if result.returncode == 0:
            raise AssertionError(settings)
        return
    if result.returncode:
        raise AssertionError(result.stderr)
    return list(yaml.safe_load_all(result.stdout))


class ChartTests(unittest.TestCase):
    def test_strategies(self):
        for mode in ("round_robin", "context_length", "running_requests", "weighted"):
            for queue in (True, False):
                with self.subTest(mode=mode, queue=queue):
                    docs = render("routing.strategy=" + mode,
                                  "routing.priority_queue.enabled=" + str(queue).lower())
                    epp = queue or mode != "round_robin"
                    resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
                    expected = {("Service", "deepseek-models")}
                    for name in (["deepseek", "deepseek-epp"] if epp else ["deepseek"]):
                        expected.update((k, name) for k in ("Service", "Deployment", "ConfigMap"))
                    self.assertEqual(len(docs), len(expected))
                    self.assertEqual(set(resources), expected)
                    self.assertTrue(all(d["metadata"]["namespace"] == "ai" for d in docs))
                    models = resources["Service", "deepseek-models"]["spec"]
                    self.assertEqual(models["selector"], {"sfe-inference-pool": "deepseek"})
                    data = resources["ConfigMap", "deepseek"]["data"]
                    for key in ("rate-limiter-wasm.yaml", "gateway-observer.yaml"):
                        wasm = yaml.safe_load(data[key])["resources"][0]["typed_config"]["config"]
                        self.assertTrue(wasm["fail_open"])
                        self.assertEqual(wasm["vm_config"]["configuration"]["value"],
                                         {"upstream_service": "ai/deepseek", "upstream_port": 8080})
                    config = yaml.safe_load(data["envoy.yaml"])["static_resources"]
                    clusters = {c["name"]: c for c in config["clusters"]}
                    self.assertEqual(clusters["models"]["lb_policy"], "ROUND_ROBIN")
                    self.assertEqual("epp" in clusters, epp)
                    if epp:
                        raw = resources["ConfigMap", "deepseek-epp"]["data"]["plugins.yaml"]
                        cfg = yaml.safe_load(raw)
                        plugins = {p["type"] for p in cfg["plugins"]}
                        self.assertEqual("running-requests-size-scorer" in plugins,
                                         mode in ("weighted", "running_requests"))
                        self.assertEqual("context-length-aware" in plugins,
                                         mode in ("weighted", "context_length"))
                        self.assertEqual("flowControl" in cfg, queue)
                        self.assertEqual("qos-contract" in plugins, queue)
                        if queue:
                            bands = cfg["flowControl"]["priorityBands"]
                            self.assertEqual([b["priority"] for b in bands], [100, 0, -10])

    def test_custom(self):
        docs = render("upstream.selector.team=ai", "upstream.selector.model=qwen",
                      "image.repository=registry.io/envoy", "image.tag=v2",
                      "routing.strategy=weighted", "epp.service_account_name=shared")
        resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
        self.assertEqual(resources["Service", "deepseek-models"]["spec"]["selector"],
                         {"team": "ai", "model": "qwen"})
        gateway = resources["Deployment", "deepseek"]["spec"]["template"]["spec"]
        self.assertEqual([c["image"] for c in gateway["containers"]], ["registry.io/envoy:v2"])
        epp = resources["Deployment", "deepseek-epp"]["spec"]["template"]["spec"]
        self.assertEqual(epp["serviceAccountName"], "shared")
        self.assertIn("--endpoint-selector=model=qwen,team=ai", epp["containers"][0]["args"])

    def test_invalid(self):
        for bad in ("upstream.port=0", "routing.strategy=unknown", "routing.weights.context_length=0",
                    "routing.priority_queue.priorities.premium=0",
                    r"upstream.selector.app\.kubernetes\.io/instance=deepseek"):
            with self.subTest(bad=bad):
                render("routing.strategy=weighted", bad, invalid=True)


if __name__ == "__main__":
    unittest.main()
