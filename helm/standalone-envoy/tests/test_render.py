"""使用 Helm 3 和 PyYAML 验证所有策略组合。"""
import base64
import json
from pathlib import Path
import subprocess
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1]


def render(*settings, invalid=False, chart=CHART, release="deepseek"):
    args = ["helm", "template", release, str(chart), "-n", "ai"]
    if chart.name != "standalone-common":
        args.extend(["--set", "service_id=svc,provider_id=provider,provider_name=platform"])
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
    def test_required_identity(self):
        for key in ("service_id", "provider_id", "provider_name"):
            for value in ("", "null", "   "):
                render(f"{key}={value}", invalid=True)
        render("provider_name=" + "测"*171, invalid=True)
        render("service.port=8150", invalid=True)

    def test_rejection_events(self):
        for enabled in (True, False):
            opts = [] if enabled else ["observer.rejection_events_enabled=false"]
            docs = render("auth.enabled=true", *opts)
            files = next(d["data"] for d in docs if "auth-wasm.yaml" in d.get("data", {}))
            for key in ("auth-wasm.yaml", "rate-limiter-wasm.yaml"):
                config = yaml.safe_load(files[key])["resources"][0]["typed_config"]["config"]
                settings = config["configuration"]["value"]
                if isinstance(settings, str):
                    settings = yaml.safe_load(settings)
                self.assertEqual(settings.get("rejection_observer_cluster"), "observer" if enabled else None)

    def test_shared_identity_headers(self):
        for args, users, keys in [
            ([], ["x-sfe-user-id"], ["x-sfe-api-key", "Authorization"]),
            (["observer.user_id_header={x-user,x-alt-user}",
              "observer.api_key_header={Authorization,x-key}"],
             ["x-user", "x-alt-user"], ["Authorization", "x-key"]),
        ]:
            docs = render("auth.enabled=true", *args)
            files = next(d["data"] for d in docs if "auth-wasm.yaml" in d.get("data", {}))
            for name in ("auth-wasm.yaml", "rate-limiter-wasm.yaml", "gateway-observer.yaml"):
                with self.subTest(plugin=name, args=args):
                    config = yaml.safe_load(files[name])["resources"][0]["typed_config"]["config"]
                    settings = config["configuration"]["value"]
                    if isinstance(settings, str):
                        settings = yaml.safe_load(settings)
                    self.assertEqual(settings["user_id_header"], users)
                    self.assertEqual(settings["api_key_header"], keys)

    def test_observer_capture(self):
        def capture(*args):
            files = [doc.get("data", {}) for doc in render(*args)]
            wasm = next(data["gateway-observer.yaml"] for data in files if "gateway-observer.yaml" in data)
            config = yaml.safe_load(wasm)["resources"][0]["typed_config"]["config"]
            observer = next(data["observer.json"] for data in files if "observer.json" in data)
            return config["configuration"]["value"], json.loads(observer)["observer"]

        plugin, observer = capture()
        self.assertEqual(plugin["logical_request_id_headers"], ["x-sfe-request-id"])
        self.assertEqual(plugin["extra_request_headers"], ["Content-Length"])
        self.assertIs(plugin["request_body_capture_enabled"], False)
        self.assertEqual(observer["request_body_selectors"], [])

        plugin, observer = capture(
            "observer.logical_request_id_headers[0]=x-trace",
            "observer.extra_request_headers[0]=x-region",
            "observer.request_body_capture_enabled=true",
            "observer.config.request_body_selectors[0].alias=first_role",
            "observer.config.request_body_selectors[0].path=/messages/0/role",
            "observer.config.request_body_value_max_bytes=512")
        self.assertEqual(plugin["logical_request_id_headers"], ["x-trace"])
        self.assertEqual(plugin["extra_request_headers"], ["x-region"])
        self.assertIs(plugin["request_body_capture_enabled"], True)
        self.assertEqual(observer["request_body_selectors"], [
            {"alias": "first_role", "path": "/messages/0/role"}])
        self.assertEqual(observer["request_body_value_max_bytes"], 512)
        for setting in ("user_id_header=x-user", "request_body_capture_enabled=invalid",
                        "config.request_body_selectors[0].alias=missing_path",
                        "config.request_body_value_max_bytes=32769"):
            render("observer." + setting, invalid=True)

    def test_stream_usage(self):
        key = "inject_stream_usage_enabled"
        for value in (None, "false", "true"):
            docs = render(*([] if value is None else [f"observer.{key}={value}"]))
            config = next(doc["data"]["gateway-observer.yaml"] for doc in docs
                          if "gateway-observer.yaml" in doc.get("data", {}))
            plugin = yaml.safe_load(config)["resources"][0]["typed_config"]["config"]
            settings = plugin["configuration"]["value"]
            if value == "true":
                self.assertIs(settings[key], True)
            else:
                self.assertNotIn(key, settings)
        render(f"observer.{key}=invalid", invalid=True)

    def test_istio(self):
        for settings, hosts in [
            ([], ["deepseek.ai.paic.com.cn"]),
            (["istio.hosts[0]=a.example.com", "istio.hosts[1]=*.example.org"],
             ["a.example.com", "*.example.org"]),
        ]:
            specs = {doc["kind"]: doc["spec"] for doc in render(*settings)
                     if doc["kind"] in ("Gateway", "VirtualService")}
            self.assertEqual(specs["Gateway"], {
                "selector": {"istio": "ingressgateway"},
                "servers": [{"hosts": hosts, "port": {"name": "http", "number": 80, "protocol": "HTTP"}}],
            })
            self.assertEqual(specs["VirtualService"], {
                "gateways": ["deepseek"], "hosts": hosts,
                "http": [{"route": [{"destination": {"host": "deepseek"}}]}],
            })
        kinds = {doc["kind"] for doc in render("istio.enabled=false")}
        self.assertFalse(kinds & {"Gateway", "VirtualService"})
        self.assertIn("Service", kinds)
        render("istio.hosts[0]=", invalid=True)
        render("istio.hosts=a.example.com", invalid=True)

    def test_strategies(self):
        templates = {}
        scores = {
            "context_length": "context-length-aware", "running_requests": "running-requests-size-scorer",
            "waiting_requests": "queue-scorer", "kv_cache": "kv-cache-utilization-scorer",
        }
        for mode in ("least_request", "round_robin", *scores, "weighted"):
            for queue in (True, False):
                with self.subTest(mode=mode, queue=queue):
                    docs = render("routing.strategy=" + mode,
                                  "routing.priority_queue.enabled=" + str(queue).lower())
                    smart = mode in scores or mode == "weighted"
                    resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
                    expected = {("ConfigMap", "deepseek-upstreams"), ("Service", "deepseek-headless"),
                                ("Service", "deepseek"), ("ConfigMap", "deepseek"), ("StatefulSet", "deepseek")}
                    expected.add(("ConfigMap", "deepseek-observer"))
                    expected.update((kind, "deepseek") for kind in ("Gateway", "VirtualService"))
                    expected.update((k, "deepseek-epp") for k in ("Service", "Deployment", "ConfigMap"))
                    self.assertEqual(len(docs), len(expected))
                    self.assertEqual(set(resources), expected)
                    self.assertTrue(all(d["metadata"]["namespace"] == "ai" for d in docs))
                    models = yaml.safe_load(resources["ConfigMap", "deepseek-upstreams"]["data"]["upstreams.yaml"])["pods"][0]
                    self.assertEqual(models["selector"], {"sfe-inference-pool": "deepseek"})
                    data = resources["ConfigMap", "deepseek"]["data"]
                    for key in ("rate-limiter-wasm.yaml", "gateway-observer.yaml"):
                        wasm = yaml.safe_load(data[key])["resources"][0]["typed_config"]["config"]
                        self.assertTrue(wasm["fail_open"])
                        self.assertEqual(wasm["vm_config"]["configuration"]["value"],
                                         {"service_id": "svc", "provider_id": "provider", "provider_name": "platform", "service_name": "ai/deepseek", "service_port": 8080})
                    config = yaml.safe_load(data["envoy.yaml"])["static_resources"]
                    clusters = {c["name"]: c for c in config["clusters"]}
                    self.assertEqual(clusters["models"]["lb_policy"], "LEAST_REQUEST")
                    self.assertEqual(clusters["models-rr"]["lb_policy"], "ROUND_ROBIN")
                    for name in ("models", "models-rr"):
                        self.assertEqual(clusters[name]["eds_cluster_config"]["service_name"], "models")
                    route = yaml.safe_load(data["routes.yaml"])["resources"][0]["virtual_hosts"][0]["routes"][0]
                    self.assertEqual(route["route"]["cluster"], "models" if mode == "least_request" else "models-rr")
                    policy = route["metadata"]["filter_metadata"]["envoy.filters.http.lua"]
                    self.assertEqual(policy, dict(schedule=smart or queue, queue=queue, override=smart,
                                                  timeout_ms=12000 if queue else 2000))
                    for kind, name, key in [("StatefulSet", "deepseek", "gateway"),
                                            ("Deployment", "deepseek-epp", queue)]:
                        template = resources[kind, name]["spec"]["template"]
                        self.assertEqual(template, templates.setdefault(key, template))
                    self.assertIn("--watch-config-file", template["spec"]["containers"][0]["args"])
                    self.assertIn("--v=4", template["spec"]["containers"][0]["args"])
                    for name, port in (("observer", 9090), ("counter-service", 8081)):
                        endpoint = clusters[name]["load_assignment"]["endpoints"][0]["lb_endpoints"][0]
                        self.assertEqual(endpoint["endpoint"]["address"]["socket_address"],
                                         {"address": "127.0.0.1", "port_value": port})
                    self.assertIn("epp", clusters)
                    cfg = yaml.safe_load(resources["ConfigMap", "deepseek-epp"]["data"]["plugins.yaml"])
                    plugins = {p["type"] for p in cfg["plugins"]}
                    metrics = next(p for p in cfg["plugins"] if p["type"] == "metrics-data-source")
                    self.assertEqual(metrics["parameters"]["interval"], "500ms")
                    self.assertTrue(set(scores.values()) <= plugins)
                    expected = [{"pluginRef": scores[mode], "weight": 1}] if mode in scores else []
                    if mode == "weighted":
                        expected = [{"pluginRef": scores["context_length"], "weight": 8},
                                    {"pluginRef": scores["running_requests"], "weight": 4}]
                    expected.append({"pluginRef": "max-score-picker"})
                    self.assertEqual(cfg["schedulingProfiles"], [dict(name="default", plugins=expected)])
                    self.assertEqual("flowControl" in cfg, queue)
                    self.assertEqual("qos-contract" in plugins, queue)
                    detectors = [p["parameters"] for p in cfg["plugins"] if p["type"] == "utilization-detector"]
                    expected_detector = {"metricsStalenessThreshold": "1500ms"}
                    if queue:
                        expected_detector.update(queueDepthThreshold=5, kvCacheUtilThreshold=0.8)
                    self.assertEqual(detectors, [expected_detector])
                    if queue:
                        bands = cfg["flowControl"]["priorityBands"]
                        self.assertEqual([b["priority"] for b in bands], [100, 0, -10])
                        qos = next(p["parameters"] for p in cfg["plugins"] if p["type"] == "qos-contract")
                        self.assertEqual(qos["defaultTeam"]["class"], "middle")
                        self.assertEqual([c["name"] for c in qos["classes"]], ["high", "middle", "low"])
        self.assertNotEqual(templates[True], templates[False])

    def test_session_affinity(self):
        def get_settings(*args):
            resources = {(d["kind"], d["metadata"]["name"]): d for d in render(*args)}
            envoy = resources["ConfigMap", "deepseek"]["data"]
            cfg = yaml.safe_load(resources["ConfigMap", "deepseek-epp"]["data"]["plugins.yaml"])
            route = yaml.safe_load(envoy["routes.yaml"])["resources"][0]["virtual_hosts"][0]["routes"][0]
            filters = yaml.safe_load(envoy["envoy.yaml"])["static_resources"]["listeners"][0]
            filters = filters["filter_chains"][0]["filters"][0]["typed_config"]["http_filters"]
            script = filters[-2]["typed_config"]["default_source_code"]["inline_string"]
            templates = {kind: resource["spec"]["template"] for (kind, _), resource in resources.items()
                         if kind in ("StatefulSet", "Deployment")}
            containers = templates["Deployment"]["spec"]["containers"]
            epp = next(container for container in containers if container["name"] == "epp")
            session = any(p["type"] == "session-affinity-scorer" for p in cfg["plugins"])
            queue = "flowControl" in cfg
            self.assertEqual(epp["args"].count("--allow-experimental-plugins"), int(session or queue))
            return cfg, route, script, templates

        disabled, _, lua, before = get_settings("routing.strategy=weighted")
        self.assertFalse(any(p["type"].startswith("session-affinity") for p in disabled["plugins"]))
        self.assertNotIn("session_header", lua)
        header = "routing.session_affinity.header"
        weight = "routing.weights.session_affinity"
        self.assertEqual(before, get_settings("routing.strategy=weighted",
                                             header + "=x-app-session-key")[3])
        for strategy in ("least_request", "round_robin", "running_requests", "waiting_requests",
                         "kv_cache", "context_length"):
            for queue in ("true", "false"):
                with self.subTest(ignored_strategy=strategy, queue=queue):
                    args = ("routing.strategy=" + strategy, "routing.priority_queue.enabled=" + queue)
                    self.assertEqual(get_settings(*args), get_settings(*args, weight + "=12",
                                                                       header + "=x-app-session-key"))

        for queue in ("true", "false"):
            with self.subTest(queue=queue):
                cfg, route, lua, _ = get_settings("routing.strategy=weighted",
                    "routing.priority_queue.enabled=" + queue, header + "=x-app-session-key",
                    weight + "=12", "routing.weights.kv_cache=5")
                plugin = "session-affinity-scorer"
                self.assertEqual([p for p in cfg["plugins"] if p["type"].startswith("session-affinity")], [{
                    "type": plugin, "parameters": {"strategy": "session_id",
                        "sessionIdConfig": {"sources": [{"header": "x-app-session-key"}],
                            "evictionTtlSeconds": 300, "evictionSweepSeconds": 10}}}])
                profile = cfg["schedulingProfiles"][0]["plugins"]
                self.assertEqual(profile, [
                    {"pluginRef": "context-length-aware", "weight": 8},
                    {"pluginRef": plugin, "weight": 12},
                    {"pluginRef": "running-requests-size-scorer", "weight": 4},
                    {"pluginRef": "kv-cache-utilization-scorer", "weight": 5},
                    {"pluginRef": "max-score-picker"},
                ])
                policy = route["metadata"]["filter_metadata"]["envoy.filters.http.lua"]
                self.assertTrue(policy["schedule"])
                self.assertTrue(policy["override"])
                self.assertEqual(policy["queue"], queue == "true")
                self.assertIn('local session_header = "x-app-session-key"', lua)
                self.assertIn("headers:remove(session_header)", lua)
                self.assertIn("request[session_header] = session_id", lua)

        def updated(*args):
            return get_settings("routing.strategy=weighted", *args)[3]

        initial = updated(weight + "=1")
        self.assertNotEqual(before["StatefulSet"], initial["StatefulSet"])
        self.assertNotEqual(before["Deployment"], initial["Deployment"])
        self.assertEqual(initial, updated(weight + "=16"))
        other = updated(weight + "=1", header + "=x-app-session-id")
        self.assertNotEqual(initial["StatefulSet"], other["StatefulSet"])
        self.assertNotEqual(initial["Deployment"], other["Deployment"])

    def test_session_affinity_invalid(self):
        prefix = "routing.session_affinity."
        weight = "routing.weights.session_affinity"
        for value in ("0", "-1", "101", "1.5", "bad"):
            render("routing.strategy=weighted", weight + "=" + value, invalid=True)
        common = ("routing.strategy=weighted", weight + "=1")
        for setting in ("enabled=true", "trusted_ingress=true", "mode=filter", "mode=scorer",
                        "header=authorization", "header=x-api-key",
                        "header=x-auth-session-id", "header=x-envoy-session-id",
                        "header=x-llm-d-session-id", "header=x-gateway-session-key",
                        "header=X-SESSION-ID", "header=x-session-id" + "a" * 64,
                        "ttl_seconds=300", "sweep_seconds=10", "weight=1"):
            with self.subTest(setting=setting):
                render(*common, prefix + setting, invalid=True)
        for identity in ("api_key_header", "user_id_header", "logical_request_id_headers",
                         "extra_request_headers"):
            render(*common, f"observer.{identity}[0]=X-Session-Id", invalid=True)

    def test_update_boundaries(self):
        def templates(*args):
            docs = render("auth.enabled=true", "routing.strategy=weighted",
                          "routing.priority_queue.enabled=true", *args)
            return {doc["kind"]: doc["spec"]["template"] for doc in docs
                    if doc["kind"] in ("StatefulSet", "Deployment")}

        original = templates()
        self.assertEqual(original, templates("routing.weights.waiting_requests=5"))
        for setting in ("routing.priority_queue.max_wait_seconds=30", "routing.context_length.label=other"):
            updated = templates(setting)
            self.assertEqual(original["StatefulSet"], updated["StatefulSet"])
            self.assertNotEqual(original["Deployment"], updated["Deployment"])
        self.assertNotEqual(original["StatefulSet"], templates("auth.timeout_ms=200")["StatefulSet"])

    def test_weighted_optional_metrics(self):
        for queue in (True, False):
            with self.subTest(queue=queue):
                docs = render("routing.strategy=weighted", "routing.weights.kv_cache=7", "routing.weights.waiting_requests=6",
                              "routing.priority_queue.enabled=" + str(queue).lower())
                data = next(d["data"] for d in docs if d["kind"] == "ConfigMap"
                            and d["metadata"]["name"] == "deepseek-epp")
                cfg = yaml.safe_load(data["plugins.yaml"])
                self.assertIn({"type": "kv-cache-utilization-scorer"}, cfg["plugins"])
                self.assertEqual(cfg["schedulingProfiles"][0]["plugins"], [
                    {"pluginRef": "context-length-aware", "weight": 8},
                    {"pluginRef": "running-requests-size-scorer", "weight": 4},
                    {"pluginRef": "queue-scorer", "weight": 6},
                    {"pluginRef": "kv-cache-utilization-scorer", "weight": 7},
                    {"pluginRef": "max-score-picker"},
                ])
                self.assertEqual("flowControl" in cfg, queue)

    def test_auth_env(self):
        settings = (
            "auth.env[0].name=AUTH_MODE,auth.env[0].value=test",
            "auth.env[1].name=AUTH_TOKEN,auth.env[1].valueFrom.secretKeyRef.name=auth-secret,"
            "auth.env[1].valueFrom.secretKeyRef.key=token",
            "auth.env[2].name=AUTH_URL,auth.env[2].valueFrom.configMapKeyRef.name=auth-config,"
            "auth.env[2].valueFrom.configMapKeyRef.key=url",
        )
        custom = [
            {"name": "AUTH_MODE", "value": "test"},
            {"name": "AUTH_TOKEN", "valueFrom": {"secretKeyRef": {"name": "auth-secret", "key": "token"}}},
            {"name": "AUTH_URL", "valueFrom": {"configMapKeyRef": {"name": "auth-config", "key": "url"}}},
        ]
        docs = render("auth.enabled=true", "auth.port=8123", *settings)
        pod = next(d["spec"]["template"]["spec"] for d in docs if d["kind"] == "StatefulSet")
        sidecar, = [c for c in pod["containers"] if c["name"] == "auth-service"]
        self.assertEqual(sidecar["env"], [{"name": "PORT", "value": "8123"}, *custom])
        for container in pod["containers"]:
            if container["name"] != "auth-service":
                self.assertTrue({e["name"] for e in custom}.isdisjoint(e["name"] for e in container.get("env", [])))
        for mode in ("auth.enabled=false", "auth.enabled=true,auth.host=auth.example.com"):
            self.assertEqual(render(mode, *settings), render(mode))

    def test_invalid_auth_env(self):
        for setting in ("auth.env[0].name=PORT,auth.env[0].value=other",
                        "auth.env[0].value=missing-name",
                        "auth.env[0].name=AUTH_MODE,auth.env[0].value=true",
                        "auth.env[0].name=AUTH_MODE,auth.env[0].value=test,auth.env[0].valueFrom.fieldRef.fieldPath=metadata.name"):
            with self.subTest(setting=setting):
                render("auth.enabled=true", setting, invalid=True)

    def test_auth(self):
        render("auth.enabled=true", "auth.port=8080", invalid=True)
        for opts, port, image in [
                ([], 8082, "llm-token-stats-auth-simulator:"),
                (["auth.port=8123", "auth.image.repository=real", "auth.image.tag=v2"], 8123, "real:v2")]:
            docs = render("auth.enabled=true", *opts)
            pod = next(d["spec"]["template"]["spec"] for d in docs if d["kind"] == "StatefulSet")
            sidecar, = [c for c in pod["containers"] if c["name"] == "auth-service"]
            self.assertTrue(sidecar["image"].startswith(image))
            self.assertEqual(sidecar["env"], [{"name": "PORT", "value": str(port)}])
            data = next(d["data"] for d in docs if d["kind"] == "ConfigMap" and "envoy.yaml" in d["data"])
            clusters = yaml.safe_load(data["envoy.yaml"])["static_resources"]["clusters"]
            auth, = [c for c in clusters if c["name"] == "auth-service"]
            self.assertEqual(auth["type"], "STATIC")
            endpoint = auth["load_assignment"]["endpoints"][0]["lb_endpoints"][0]["endpoint"]
            self.assertEqual(endpoint["address"]["socket_address"], {"address": "127.0.0.1", "port_value": port})
            self.assertIn(f'authority: "127.0.0.1:{port}"', data["auth-wasm.yaml"])
        args = ("auth.enabled=true", "auth.host=auth.ai.svc.cluster.local")
        render(*args, "auth.timeout_ms=0", invalid=True)
        for queue in (True, False):
            docs = render(*args, "routing.priority_queue.enabled=" + str(queue).lower())
            self.assertFalse(any(c["name"] == "auth-service" for d in docs if d["kind"] == "StatefulSet"
                                 for c in d["spec"]["template"]["spec"]["containers"]))
            data = next(d["data"] for d in docs if d["kind"] == "ConfigMap"
                        and d["metadata"]["name"] == "deepseek")
            cfg = yaml.safe_load(data["envoy.yaml"])["static_resources"]
            filters = cfg["listeners"][0]["filter_chains"][0]["filters"][0]["typed_config"]["http_filters"]
            names = [f["name"] for f in filters]
            self.assertEqual(names[1:4],
                             ["auth-wasm", "rate-limiter-wasm", "gateway-observer"])
            wasm = yaml.safe_load(data["auth-wasm.yaml"])["resources"][0]["typed_config"]["config"]
            self.assertTrue(wasm["fail_open"] and wasm["vm_config"]["nack_on_code_cache_miss"])
            self.assertEqual(wasm["vm_config"]["configuration"]["value"],
                             {"service_id": "svc", "provider_id": "provider", "provider_name": "platform", "service_name": "ai/deepseek", "service_port": 8080})
            auth = wasm["configuration"]["value"]
            self.assertEqual(auth["authority"], "auth.ai.svc.cluster.local:8080")
            self.assertTrue(auth["priority_queue_enabled"])
            if queue:
                self.assertIn('remove("x-inference-tier")', str(filters[0]))
                self.assertIn('remove("x-llm-d-inference-fairness-id")', str(filters[0]))

    def test_default_pool(self):
        docs = render()
        self.assertEqual(len(docs), 11)
        sts, = [d["spec"] for d in docs if d["kind"] == "StatefulSet"]
        self.assertEqual(sts["serviceName"], "deepseek-headless")
        self.assertIn("checksum/observer", sts["template"]["metadata"]["annotations"])
        headless, = [d["spec"] for d in docs if d["metadata"]["name"] == sts["serviceName"]]
        self.assertEqual(headless["clusterIP"], "None")
        self.assertEqual(headless["selector"], sts["selector"]["matchLabels"])
        self.assertNotIn("volumeClaimTemplates", sts)
        pod = sts["template"]["spec"]
        self.assertEqual([c["name"] for c in pod["containers"]], ["envoy", "observer", "counter-service", "discovery"])
        self.assertIn({"name": "llm-token-stats-spool", "emptyDir": {}}, pod["volumes"])
        self.assertIn({"name": "llm-token-stats-spool", "mountPath": "/var/lib/llm-token-stats/observer"},
                      pod["containers"][1]["volumeMounts"])
        self.assertNotIn("persistentVolumeClaim", str(pod))
        self.assertEqual(pod["securityContext"]["fsGroup"], 65532)
        volumes = {v["name"]: v for v in pod["volumes"]}
        _, observer, counter, discovery = pod["containers"]
        mount = next(v["name"] for v in observer["volumeMounts"] if v["mountPath"] == "/config")
        self.assertEqual(volumes[mount]["configMap"]["name"], "deepseek-observer")
        self.assertEqual(observer["args"], ["--config", "/config/observer.json"])
        self.assertEqual(pod["serviceAccountName"], "llm-token-stats-discovery")
        self.assertNotIn("DORIS", str(counter))
        self.assertNotIn("envFrom", counter)
        self.assertIn({"name": "DORIS_DSN", "valueFrom": {"secretKeyRef": {
            "name": "llm-token-stats-common-credentials", "key": "DORIS_DSN"}}}, observer["env"])
        self.assertIn({"name": "COUNTER_LISTEN_HOST", "value": "127.0.0.1"}, counter["env"])
        self.assertIn({"name": "PORT", "value": "8081"}, counter["env"])

    def test_counter_lookup_secret(self):
        docs = render("observer.config.service_lookup.uri=https://lookup.example/service",
                      "observer.config.service_lookup.credential_env=SERVICE_TOKEN")
        pod = next(d for d in docs if d["kind"] == "StatefulSet")["spec"]["template"]["spec"]
        counter = next(c for c in pod["containers"] if c["name"] == "counter-service")
        self.assertNotIn("envFrom", counter)
        env = {v["name"]: v for v in counter["env"]}
        self.assertEqual(env["SERVICE_TOKEN"]["valueFrom"]["secretKeyRef"]["key"], "SERVICE_TOKEN")
        self.assertEqual(env["TOKEN_QUOTA_OBSERVER_CONFIG"]["valueFrom"]["configMapKeyRef"]["name"], "deepseek-observer")

    def test_custom(self):
        pod = "upstream.members.pods[0]."
        docs = render(pod + "selector.team=ai", pod + "selector.model=qwen", pod + "port=8000",
                      "image.repository=registry.io/envoy", "image.tag=v2", "observer.image.tag=v3",
                      "counter_service.image.tag=v4",
                      "routing.strategy=weighted")
        resources = {(d["kind"], d["metadata"]["name"]): d for d in docs}
        self.assertEqual(yaml.safe_load(resources["ConfigMap", "deepseek-upstreams"]["data"]["upstreams.yaml"])["pods"][0]["selector"],
                         {"team": "ai", "model": "qwen"})
        gateway = resources["StatefulSet", "deepseek"]["spec"]["template"]["spec"]
        self.assertEqual([c["image"] for c in gateway["containers"]], ["registry.io/envoy:v2",
                         "llm-token-stats-observer:v3", "llm-token-stats-counter-service:v4", "registry.io/envoy:v2"])
        for container, key in zip(gateway["containers"][1:], ("TOKEN_QUOTA_REDIS_ADDR", "REDIS_ADDR")):
            self.assertIn({"name": key, "valueFrom": {"configMapKeyRef": {
                "name": "llm-token-stats-common", "key": "REDIS_ADDR"}}}, container["env"])
            self.assertIn({"name": "REDIS_USERNAME", "valueFrom": {"secretKeyRef": {
                "name": "llm-token-stats-common-credentials", "key": "REDIS_USERNAME",
                "optional": True}}}, container["env"])
        epp = resources["Deployment", "deepseek-epp"]["spec"]["template"]["spec"]
        self.assertEqual(epp["serviceAccountName"], gateway["serviceAccountName"])
        self.assertEqual(epp["containers"][1]["name"], "discovery")

    def test_common(self):
        common = CHART.parent / "standalone-common"
        render(chart=common, invalid=True)
        defaults = render("doris.dsn=synthetic", chart=common)
        secret = next(d["data"] for d in defaults if d["kind"] == "Secret")
        self.assertEqual(secret["REDIS_USERNAME"], "")
        docs = render("redis.username=synthetic-user", "redis.host=shared", "redis.port=6380", "redis.password=synthetic",
                      "doris.dsn=test@tcp(db:9030)/metering", chart=common)
        by_kind = {d["kind"]: d for d in docs}
        self.assertEqual(len(docs), 5)
        self.assertEqual(by_kind["Role"]["rules"], [
            {"apiGroups": [""], "resources": ["configmaps", "pods"], "verbs": ["list", "watch"]}])
        self.assertEqual(by_kind["RoleBinding"]["subjects"][0]["name"],
                         by_kind["ServiceAccount"]["metadata"]["name"])
        self.assertEqual(by_kind["ConfigMap"]["data"]["REDIS_ADDR"], "shared:6380")
        self.assertNotIn("synthetic", str(by_kind["ConfigMap"]))
        self.assertEqual(base64.b64decode(by_kind["Secret"]["data"]["REDIS_USERNAME"]), b"synthetic-user")
        self.assertEqual(base64.b64decode(by_kind["Secret"]["data"]["REDIS_PASSWORD"]), b"synthetic")

    def test_shared_kafka(self):
        common = CHART.parent / "standalone-common"

        def data(*settings):
            docs = render("doris.dsn=synthetic", *settings, chart=common)
            return next(d["data"] for d in docs if d["kind"] == "ConfigMap")

        defaults = data()
        servers = "kafka.bootstrap_servers={a:9092,b:9092}"
        self.assertEqual(data(servers, "kafka.topic=shared"), {
            **defaults, "KAFKA_BOOTSTRAP_SERVERS": "a:9092,b:9092", "KAFKA_TOPIC": "shared"})
        self.assertNotIn("KAFKA_TOPIC", data(servers))
        self.assertNotIn("KAFKA_BOOTSTRAP_SERVERS", data("kafka.topic=shared"))
        render("doris.dsn=synthetic", "kafka.topic=bad/topic", chart=common, invalid=True)
        docs = render("observer.config.output_mode=kafka")
        pod = next(d["spec"]["template"]["spec"] for d in docs if d["kind"] == "StatefulSet")
        observer = next(c for c in pod["containers"] if c["name"] == "observer")
        env = {e["name"]: e for e in observer["env"]}
        for key in ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC"):
            self.assertEqual(env[key]["valueFrom"]["configMapKeyRef"], {
                "name": "llm-token-stats-common", "key": key, "optional": True})

    def test_reject_pool_kafka(self):
        render("observer.config.output_mode=kafka", "observer.kafka.topic=local", invalid=True)

    def test_gateway_access_log(self):
        for settings in ((), ("access_log.enabled=true",)):
            docs = render(*settings)
            data = next(d["data"] for d in docs if d["metadata"]["name"] == "deepseek"
                        and d["kind"] == "ConfigMap")
            listeners = yaml.safe_load(data["envoy.yaml"])["static_resources"]["listeners"]
            logs = {listener["name"]: listener["filter_chains"][0]["filters"][0]["typed_config"]["access_log"]
                    for listener in listeners
                    if "access_log" in listener["filter_chains"][0]["filters"][0]["typed_config"]}
            self.assertEqual(set(logs), {"gateway"} if settings else set())
            if settings:
                fields = logs["gateway"][0]["typed_config"]["log_format"]["json_format"]
                self.assertNotIn("x-sfe-request-id", fields)
                self.assertEqual(fields["logic-request-id"], "%DYNAMIC_METADATA(llm_gateway:logical_request_id)%")
                self.assertEqual(fields["x-request-id"], "%REQ(X-REQUEST-ID)%")

    def test_access_log_request_id_priority(self):
        docs = render("access_log.enabled=true", "observer.logical_request_id_headers={X-Trace,x-client-id}")
        config = next(d["data"]["envoy.yaml"] for d in docs if d["kind"] == "ConfigMap"
                      and "envoy.yaml" in d["data"])
        self.assertLess(config.index('"x-trace"'), config.index('"x-client-id"'))
        self.assertNotIn("x-sfe-request-id", config)
        render("access_log.enabled=true", "observer.logical_request_id_headers[0]=Authorization", invalid=True)

    def test_observer(self):
        for release, mode in (("qwen", "kafka"), ("deepseek", "doris")):
            docs = render("observer.config.output_mode=" + mode, release=release)
            cm = next(d for d in docs if d["metadata"]["name"] == release + "-observer")
            cfg = json.loads(cm["data"]["observer.json"])
            self.assertEqual(cfg["observer"]["listen"], "127.0.0.1:9090")
            self.assertEqual(cfg["doris"], {"dsn_env": "DORIS_DSN"})
            self.assertNotIn("kafka", cfg)

    def test_envoy_anti_affinity(self):
        for args, weight in [([], 100), (["envoy_anti_affinity.weight=1"], 1),
                             (["envoy_anti_affinity.enabled=false"], None)]:
            docs = render(*args, release="pool-a")
            pods = {d["kind"]: d["spec"]["template"]["spec"] for d in docs
                    if d["kind"] in ("StatefulSet", "Deployment")}
            self.assertNotIn("affinity", pods["Deployment"])
            if weight is None:
                self.assertNotIn("affinity", pods["StatefulSet"])
                continue
            term = {
                "topologyKey": "kubernetes.io/hostname",
                "labelSelector": {"matchLabels": {
                    "app.kubernetes.io/instance": "pool-a",
                    "app.kubernetes.io/component": "envoy",
                }},
            }
            self.assertEqual(pods["StatefulSet"]["affinity"], {
                "podAntiAffinity": {"preferredDuringSchedulingIgnoredDuringExecution": [
                    {"weight": weight, "podAffinityTerm": term}
                ]}
            })
        for weight in (0, 101):
            render(f"envoy_anti_affinity.weight={weight}", invalid=True)

    def test_container_resources(self):
        paths = {
            "envoy": "resources",
            "auth-service": "auth.resources",
            "observer": "observer.resources",
            "counter-service": "counter_service.resources",
            "epp": "epp.resources",
            "discovery": "discovery.resources",
        }
        settings = ["auth.enabled=true"]
        expected = {}
        for index, (name, path) in enumerate(paths.items(), start=1):
            expected[name] = {
                "requests": {"cpu": f"{index * 50}m", "memory": f"{index * 64}Mi"},
                "limits": {"cpu": f"{index * 100}m", "memory": f"{index * 128}Mi"},
            }
            for group, quantities in expected[name].items():
                for key, value in quantities.items():
                    settings.append(f"{path}.{group}.{key}={value}")

        seen = set()
        for doc in render(*settings):
            if doc["kind"] in ("StatefulSet", "Deployment"):
                for container in doc["spec"]["template"]["spec"]["containers"]:
                    name = container["name"]
                    self.assertEqual(container["resources"], expected[name], name)
                    seen.add(name)
        self.assertEqual(seen, set(paths))

    def test_discovery_resources(self):
        defaults = {"requests": {"cpu": "50m", "memory": "64Mi"},
                    "limits": {"cpu": "500m", "memory": "256Mi"}}
        custom = {"requests": {"cpu": "100m", "memory": "128Mi"},
                  "limits": {"cpu": "750m", "memory": "512Mi"}}
        overrides = [f"discovery.resources.{group}.{key}={value}"
                     for group, resources in custom.items() for key, value in resources.items()]
        for settings, expected in [([], defaults), (overrides, custom)]:
            pods = [doc["spec"]["template"]["spec"] for doc in render(*settings)
                    if doc["kind"] in ("StatefulSet", "Deployment")]
            self.assertEqual(len(pods), 2)
            for pod in pods:
                for group, name in [("initContainers", "init-eds"), ("containers", "discovery")]:
                    container = next(c for c in pod[group] if c["name"] == name)
                    self.assertEqual(container["resources"], expected)

    def test_discovery(self):
        pod = "upstream.members.pods[0]."
        external = "upstream.members.external[0]."
        docs = render(pod + "name=model-0", pod + "port=8000",
                      pod + "health_check.type=http", pod + "health_check.port=8080",
                      pod + "health_check.path=/health", pod + "health_check.interval=5s",
                      external + "host=model.example.com", external + "port=9000",
                      external + "health_check.type=tcp")
        data = {d["metadata"]["name"]: d["data"] for d in docs if d["kind"] == "ConfigMap"}
        members = yaml.safe_load(data["deepseek-upstreams"]["upstreams.yaml"])
        self.assertEqual(members["pods"][0]["health_check"],
                         {"port": 8080, "type": "http", "interval": "5s", "path": "/health"})
        self.assertEqual(members["external"][0]["health_check"], {"type": "tcp"})
        models = yaml.safe_load(data["deepseek"]["envoy.yaml"])["static_resources"]["clusters"][0]
        self.assertEqual(models["type"], "EDS")
        self.assertNotIn("health_checks", models)
        for invalid in ("type=http", "type=unknown", "port=0", "healthy_threshold=0"):
            render(pod + "name=model-0", pod + "port=8000", pod + "health_check." + invalid, invalid=True)

    def test_member_changes_do_not_roll_pods(self):
        def workloads(port):
            docs = render("routing.strategy=weighted", "upstream.members.external[0].host=example.org",
                          "upstream.members.external[0].port=8000", "upstream.members.external[0].health_check.type=tcp",
                          f"upstream.members.external[0].health_check.port={port}")
            return [doc["spec"]["template"] for doc in docs if doc["kind"] in ("StatefulSet", "Deployment")]

        before = workloads(8000)
        self.assertEqual(len(before), 2)
        self.assertEqual(before, workloads(8100))
        for template in before:
            spec = template["spec"]
            self.assertFalse(spec["automountServiceAccountToken"])
            mounted = [c["name"] for c in spec["containers"]
                       if any(v["name"] == "discovery-api" for v in c.get("volumeMounts", []))]
            self.assertEqual(mounted, ["discovery"])

    def test_invalid(self):
        for bad in ("redis.host=old", "observer.config_map=old", "observer.doris_secret=old",
                    "upstream.probe=http", "upstream.port=8000", "upstream.selector.app=vllm",
                    "routing.strategy=unknown", "routing.weights.context_length=0",
                    "routing.weights.waiting_requests=0", "routing.weights.kv_cache=0", "routing.weights.kv_cache=-1",
                    "routing.weights.kv_cache=1.5", "routing.weights.kv_cache=101",
                    "routing.priority_queue.priorities.high=0",
                    "routing.priority_queue.priorities.other=10",
                    r"upstream.members.pods[0].selector.app\.kubernetes\.io/instance=deepseek,upstream.members.pods[0].port=8000"):
            with self.subTest(bad=bad):
                render("routing.strategy=weighted", bad, invalid=True)


if __name__ == "__main__":
    unittest.main()
