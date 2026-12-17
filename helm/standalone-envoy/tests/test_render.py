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
        for mode in ("least_request", "round_robin", "context_length", "running_requests", "weighted"):
            for queue in (True, False):
                with self.subTest(mode=mode, queue=queue):
                    docs = render("routing.strategy=" + mode,
                                  "routing.priority_queue.enabled=" + str(queue).lower())
                    epp = queue or mode not in ("round_robin", "least_request")
                    resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
                    expected = {("Service", "deepseek-models"), ("Service", "deepseek-headless"),
                                ("Service", "deepseek"), ("ConfigMap", "deepseek"), ("StatefulSet", "deepseek")}
                    if epp:
                        expected.update((k, "deepseek-epp") for k in ("Service", "Deployment", "ConfigMap"))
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
                    self.assertEqual(clusters["models"]["lb_policy"],
                                     "LEAST_REQUEST" if mode == "least_request" else "ROUND_ROBIN")
                    for name, port in (("observer", 9090), ("counter-service", 8081)):
                        endpoint = clusters[name]["load_assignment"]["endpoints"][0]["lb_endpoints"][0]
                        self.assertEqual(endpoint["endpoint"]["address"]["socket_address"],
                                         {"address": "127.0.0.1", "port_value": port})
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
                            qos = next(p["parameters"] for p in cfg["plugins"] if p["type"] == "qos-contract")
                            self.assertEqual(qos["defaultTeam"]["class"], "middle")
                            self.assertEqual([c["name"] for c in qos["classes"]], ["high", "middle", "low"])

    def test_auth(self):
        render("auth.enabled=true", invalid=True)
        args = ("auth.enabled=true", "auth.host=auth.ai.svc.cluster.local", "service.port=8150")
        render(*args, "auth.timeout_ms=0", invalid=True)
        for queue in (True, False):
            docs = render(*args, "routing.priority_queue.enabled=" + str(queue).lower())
            data = next(d["data"] for d in docs if d["kind"] == "ConfigMap"
                        and d["metadata"]["name"] == "deepseek")
            cfg = yaml.safe_load(data["envoy.yaml"])["static_resources"]
            filters = cfg["listeners"][0]["filter_chains"][0]["filters"][0]["typed_config"]["http_filters"]
            names = [f["name"] for f in filters]
            self.assertEqual(names[int(queue):int(queue)+3],
                             ["auth-wasm", "rate-limiter-wasm", "gateway-observer"])
            wasm = yaml.safe_load(data["auth-wasm.yaml"])["resources"][0]["typed_config"]["config"]
            self.assertTrue(wasm["fail_open"] and wasm["vm_config"]["nack_on_code_cache_miss"])
            self.assertEqual(wasm["vm_config"]["configuration"]["value"],
                             {"upstream_service": "ai/deepseek", "upstream_port": 8150})
            auth = wasm["configuration"]["value"]
            self.assertEqual(auth["authority"], "auth.ai.svc.cluster.local:8080")
            self.assertEqual(auth["priority_queue_enabled"], queue)
            if queue:
                self.assertIn('remove("x-inference-tier")', str(filters[0]))
                self.assertIn('remove("x-llm-d-inference-fairness-id")', str(filters[0]))

    def test_default_pool(self):
        docs = render()
        self.assertEqual(len(docs), 5)
        sts, = [d["spec"] for d in docs if d["kind"] == "StatefulSet"]
        self.assertEqual(sts["serviceName"], "deepseek-headless")
        headless, = [d["spec"] for d in docs if d["metadata"]["name"] == sts["serviceName"]]
        self.assertEqual(headless["clusterIP"], "None")
        self.assertEqual(headless["selector"], sts["selector"]["matchLabels"])
        self.assertNotIn("volumeClaimTemplates", sts)
        pod = sts["template"]["spec"]
        self.assertEqual([c["name"] for c in pod["containers"]], ["envoy", "observer", "counter-service"])
        self.assertIn({"name": "llm-token-stats-spool", "emptyDir": {}}, pod["volumes"])
        self.assertIn({"name": "llm-token-stats-spool", "mountPath": "/var/lib/llm-token-stats/observer"},
                      pod["containers"][1]["volumeMounts"])
        self.assertNotIn("persistentVolumeClaim", str(pod))
        self.assertEqual(pod["securityContext"]["fsGroup"], 65532)
        volumes = {v["name"]: v for v in pod["volumes"]}
        _, observer, counter = pod["containers"]
        mount = next(v["name"] for v in observer["volumeMounts"] if v["mountPath"] == "/config")
        self.assertEqual(volumes[mount]["configMap"]["name"], "llm-token-stats-observer")
        self.assertEqual(observer["args"], ["--config", "/config/observer.json"])
        self.assertIn({"secretRef": {"name": "llm-token-stats-observer-doris"}}, observer["envFrom"])
        self.assertIn({"name": "COUNTER_LISTEN_HOST", "value": "127.0.0.1"}, counter["env"])
        self.assertIn({"name": "PORT", "value": "8081"}, counter["env"])

    def test_custom(self):
        docs = render("upstream.selector.team=ai", "upstream.selector.model=qwen",
                      "image.repository=registry.io/envoy", "image.tag=v2", "observer.image.tag=v3",
                      "counter_service.image.tag=v4", "redis.host=shared", "redis.port=6380",
                      "routing.strategy=weighted", "epp.service_account_name=shared")
        resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
        self.assertEqual(resources["Service", "deepseek-models"]["spec"]["selector"],
                         {"team": "ai", "model": "qwen"})
        gateway = resources["StatefulSet", "deepseek"]["spec"]["template"]["spec"]
        self.assertEqual([c["image"] for c in gateway["containers"]], ["registry.io/envoy:v2",
                         "llm-token-stats-observer:v3", "llm-token-stats-counter-service:v4"])
        for container, key in zip(gateway["containers"][1:], ("TOKEN_QUOTA_REDIS_ADDR", "REDIS_ADDR")):
            self.assertIn({"name": key, "value": "shared:6380"}, container["env"])
        epp = resources["Deployment", "deepseek-epp"]["spec"]["template"]["spec"]
        self.assertEqual(epp["serviceAccountName"], "shared")
        self.assertIn("--endpoint-selector=model=qwen,team=ai", epp["containers"][0]["args"])

    def test_invalid(self):
        for bad in ("upstream.port=0", "routing.strategy=unknown", "routing.weights.context_length=0",
                    "routing.priority_queue.priorities.high=0",
                    "routing.priority_queue.priorities.other=10",
                    r"upstream.selector.app\.kubernetes\.io/instance=deepseek"):
            with self.subTest(bad=bad):
                render("routing.strategy=weighted", bad, invalid=True)


if __name__ == "__main__":
    unittest.main()
