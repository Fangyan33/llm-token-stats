#!/usr/bin/env python3
"""在本地 Kubernetes/Istio 中运行隔离的真实 WASM E2E；只使用 Python 标准库。"""

import argparse
import base64
import concurrent.futures
import hashlib
import http.client
import json
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode


ROOT = Path(__file__).resolve().parents[1]
COUNTER = "deployment/llm-token-stats-rate-limiter-e2e-counter-service"
CLOCK = "/run/rate-limiter-e2e/epoch"
MANAGEMENT_CASES = {
    "CS-服务配置CRUD", "CS-槽位占用查询", "CS-服务规则导入脚本", "CS-分页列表",
    "CS-新契约输入校验", "CS-无法识别目标放行", "CS-分时规则校验与共享前置",
    "CS-共享删除与独立写入竞态", "CS-最大整数额度往返",
}


def check(condition, detail):
    if not condition:
        raise AssertionError(detail)


def eventually(fn, timeout=12):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = fn()
            if last:
                return last
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(0.1)
    raise AssertionError(f"等待条件超时 ({timeout}s): {last!r}")


def request(port, path, method="GET", data=None, headers=None):
    hdr = dict(headers or {})
    if data is not None and not isinstance(data, bytes):
        data = json.dumps(data).encode()
        hdr.setdefault("Content-Type", "application/json")
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
    try:
        conn.request(method, path, data, hdr)
        response = conn.getresponse()
        body = response.read().decode()
        try:
            parsed = json.loads(body)
        except ValueError:
            parsed = body
        return {"status": response.status, "headers": dict(response.getheaders()),
                "body": parsed, "raw": body}
    finally:
        conn.close()


def jwt(uid):
    def enc(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
    return enc({"alg": "HS256"}) + "." + enc({"uid": uid}) + ".e2esignature"


class Suite:
    def __init__(self, args):
        self.args = args
        self.ns = args.namespace
        self.out = Path(args.output).resolve()
        self.out.mkdir(parents=True, exist_ok=True)
        self.forwards = []
        self.created = False
        self.peer_created = False
        self.cleaned = False
        self.results = []
        self.key = jwt("basic_001")
        self.key2 = jwt("premium_001")
        self.host = "api.e2e.test"
        self.domains = ["*"]
        self.api_key_headers = ["Authorization"]
        self.service = self.ns + "/llm-token-stats-rate-limiter-e2e-fixture"
        self.peer_ns = self.ns + "-peer"
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)

    def k(self, *args, data=None, timeout=60):
        result = subprocess.run(["kubectl", "--context", self.args.context, *args],
                                input=json.dumps(data) if data is not None else None,
                                text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"kubectl {' '.join(args)}: {result.stderr or result.stdout}")
        return result.stdout

    def save(self, name, value):
        (self.out / name).write_text(value if isinstance(value, str) else
                                     json.dumps(value, indent=2, ensure_ascii=False))

    def run_case(self, name, fn):
        if getattr(self.args, "management_only", False) and name not in MANAGEMENT_CASES and not name.startswith("ENV-"):
            return
        started = time.monotonic()
        try:
            detail = fn()
            result = {"name": name, "status": "PASS", "detail": detail}
        except Exception as exc:
            result = {"name": name, "status": "FAIL", "detail": str(exc),
                      "traceback": traceback.format_exc()}
        result["seconds"] = round(time.monotonic() - started, 3)
        self.results.append(result)
        print(f"{result['status']} {name}: {result['detail']}", flush=True)
        self.save("results.json", self.results)

    def manifest(self):
        ns = self.ns
        docs = []

        def obj(kind, name, spec=None, **extra):
            api = ("apps/v1" if kind == "Deployment" else
                   "networking.istio.io/v1alpha3" if kind in
                   ("EnvoyFilter", "Gateway", "VirtualService", "DestinationRule") else "v1")
            result = {"apiVersion": api, "kind": kind,
                      "metadata": {"name": name, "namespace": ns}, **extra}
            if spec is not None:
                result["spec"] = spec
            docs.append(result)
            return result

        def service(name, port=8080):
            obj("Service", name, {"selector": {"app": name},
                                  "ports": [{"name": "http" if port == 8080 else "tcp-redis",
                                             "port": port, "targetPort": port}]})

        def deployment(name, container, **pod_extra):
            return obj("Deployment", name, {"replicas": 1,
                       "selector": {"matchLabels": {"app": name}},
                       "template": {"metadata": {"labels": {"app": name},
                                    "annotations": {"sidecar.istio.io/inject": "false"}},
                                    "spec": {"containers": [container], **pod_extra}}})

        deployment("llm-token-stats-rate-limiter-e2e-redis", {"name": "llm-token-stats-rate-limiter-e2e-redis", "image": "redis:8.6.1",
                    "imagePullPolicy": "Never", "args": ["--save", "", "--appendonly", "no"],
                    "readinessProbe": {"exec": {"command": ["redis-cli", "ping"]},
                                       "periodSeconds": 2}})
        service("llm-token-stats-rate-limiter-e2e-redis", 6379)
        deployment("llm-token-stats-rate-limiter-e2e-counter-service", {"name": "llm-token-stats-rate-limiter-e2e-counter-service", "image": self.args.image,
                    "imagePullPolicy": "Never", "env": [{"name": "REDIS_ADDR", "value": "llm-token-stats-rate-limiter-e2e-redis:6379"}],
                    "volumeMounts": [{"name": "policy-clock", "mountPath": "/run/rate-limiter-e2e"}],
                    "readinessProbe": {"httpGet": {"path": "/health", "port": 8080},
                                       "periodSeconds": 2}},
                    volumes=[{"name": "policy-clock", "emptyDir": {}}])
        service("llm-token-stats-rate-limiter-e2e-counter-service")
        fixture_config = obj("ConfigMap", "llm-token-stats-rate-limiter-e2e-fixture", data={"server.py": (ROOT / "tests/rate-limiter/e2e_fixture.py").read_text()})
        if self.args.fault_wasm:
            fixture_config["binaryData"] = {"fault.wasm": base64.b64encode(Path(self.args.fault_wasm).read_bytes()).decode()}
        deployment("llm-token-stats-rate-limiter-e2e-fixture", {"name": "llm-token-stats-rate-limiter-e2e-fixture", "image": "python:3.10-slim",
                    "imagePullPolicy": "Never", "command": ["python", "/app/server.py"],
                    "env": [{"name": "COUNTER_ADDR", "value": "llm-token-stats-rate-limiter-e2e-counter-service:8080"}],
                    "volumeMounts": [{"name": "code", "mountPath": "/app"}],
                    "readinessProbe": {"httpGet": {"path": "/health", "port": 8080},
                                       "periodSeconds": 2}},
                    volumes=[{"name": "code", "configMap": {"name": "llm-token-stats-rate-limiter-e2e-fixture"}}])
        obj("Service", "llm-token-stats-rate-limiter-e2e-fixture", {"selector": {"app": "llm-token-stats-rate-limiter-e2e-fixture"}, "ports": [
            {"name": "http-main", "port": 8080, "targetPort": 8080},
            {"name": "http-alternate", "port": 8081, "targetPort": 8080}]})
        obj("Service", "llm-token-stats-rate-limiter-e2e-fixture-alt", {"selector": {"app": "llm-token-stats-rate-limiter-e2e-fixture"}, "ports": [
            {"name": "http", "port": 8080, "targetPort": 8080}]})
        obj("DestinationRule", "llm-token-stats-rate-limiter-e2e-fixture", {"host": f"llm-token-stats-rate-limiter-e2e-fixture.{ns}.svc.cluster.local", "subsets": [
            {"name": "v1", "labels": {"app": "llm-token-stats-rate-limiter-e2e-fixture"}},
            {"name": "v2", "labels": {"app": "llm-token-stats-rate-limiter-e2e-fixture"}}]})
        gateway = deployment("llm-token-stats-rate-limiter-e2e-gateway", {"name": "istio-proxy", "image": "auto",
                    "imagePullPolicy": "IfNotPresent", "env": [
                        {"name": "ISTIO_META_UNPRIVILEGED_POD", "value": "true"}],
                    "ports": [{"containerPort": 8080}],
                    "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}}})
        # Resolve service.ns.svc.cluster.local before appending search suffixes.
        gateway["spec"]["template"]["spec"]["dnsConfig"] = {"options": [{"name": "ndots", "value": "4"}]}
        gateway["spec"]["replicas"] = 2
        meta = gateway["spec"]["template"]["metadata"]
        meta["labels"]["istio"] = "llm-token-stats-rate-limiter-e2e"
        meta["annotations"] = {"sidecar.istio.io/inject": "true",
                               "inject.istio.io/templates": "gateway",
                               "proxy.istio.io/config": '{"concurrency":2}'}
        obj("Gateway", "llm-token-stats-rate-limiter-e2e", {"selector": {"app": "llm-token-stats-rate-limiter-e2e-gateway", "istio": "llm-token-stats-rate-limiter-e2e"},
            "servers": [{"port": {"number": 8080, "name": "http-e2e", "protocol": "HTTP"},
                         "hosts": ["*.e2e.test", "unmatched.test", "no-route.test"]}]})
        def route(prefix, host, port=8080, subset=None):
            destination = {"host": host, "port": {"number": port}}
            if subset:
                destination["subset"] = subset
            return {"match": [{"uri": {"prefix": prefix}}], "route": [{"destination": destination}], "timeout": "20s"}
        routes = [route("/short", "llm-token-stats-rate-limiter-e2e-fixture"), route("/port", "llm-token-stats-rate-limiter-e2e-fixture", 8081),
                  route("/other", "llm-token-stats-rate-limiter-e2e-fixture-alt"), route("/peer", f"llm-token-stats-rate-limiter-e2e-fixture.{self.peer_ns}.svc.cluster.local")]
        routes.append({"match": [{"uri": {"prefix": "/subset"}}], "route": [
            {"destination": {"host": "llm-token-stats-rate-limiter-e2e-fixture", "subset": subset, "port": {"number": 8080}}, "weight": 50}
            for subset in ("v1", "v2")], "timeout": "20s"})
        routes.append({"match": [{"uri": {"prefix": "/weighted"}}], "route": [
            {"destination": {"host": host, "port": {"number": 8080}}, "weight": 50}
            for host in ("llm-token-stats-rate-limiter-e2e-fixture", "llm-token-stats-rate-limiter-e2e-fixture-alt")], "timeout": "20s"})
        routes.append(route("/", f"llm-token-stats-rate-limiter-e2e-fixture.{ns}.svc.cluster.local"))
        obj("VirtualService", "llm-token-stats-rate-limiter-e2e", {"hosts": ["*.e2e.test", "unmatched.test"], "gateways": ["llm-token-stats-rate-limiter-e2e"], "http": routes})
        wasm = "rate-limiter-plugin.wasm"
        plugin_name = "llm-token-stats-rate-limiter-e2e-plugin"
        digest = hashlib.sha256((Path(self.args.artifacts) / wasm).read_bytes()).hexdigest()
        config = ""
        if self.api_key_headers != "__missing__":
            config += "api_key_header: " + json.dumps(self.api_key_headers) + "\n"
        if self.domains is not None:
            config += "accepted_request_hosts: " + json.dumps(self.domains) + "\n"
        config += ("distributed_limit:\n  enabled: true\n  backend: counter_service\n"
                   "  counter_service:\n    cluster: llm-token-stats-rate-limiter-e2e-counter\n    acquire_path: /acquire\n"
                   "    release_path: /release\n    renew_path: /renew\n"
                   "    timeout_ms: 800\n    lease_ttl_ms: 1500\n"
                   "error_response:\n  status_code: 429\n  message: Rate limit exceeded\n")
        patches = []
        for name, target in (("llm-token-stats-rate-limiter-e2e-counter", "llm-token-stats-rate-limiter-e2e-fixture"), ("llm-token-stats-rate-limiter-e2e-wasm", "llm-token-stats-rate-limiter-e2e-counter-service")):
            patches.append({"applyTo": "CLUSTER", "match": {"context": "GATEWAY"},
                "patch": {"operation": "ADD", "value": {"name": name, "type": "STRICT_DNS",
                    "connect_timeout": "1s", "load_assignment": {"cluster_name": name,
                        "endpoints": [{"lb_endpoints": [{"endpoint": {"address": {"socket_address": {
                            "address": f"{target}.{ns}.svc.cluster.local", "port_value": 8080}}}}]}]}}}})
        patches.append({"applyTo": "HTTP_FILTER", "match": {"context": "GATEWAY",
            "listener": {"filterChain": {"filter": {"name": "envoy.filters.network.http_connection_manager",
                "subFilter": {"name": "envoy.filters.http.router"}}}}},
            "patch": {"operation": "INSERT_BEFORE", "value": {"name": "envoy.filters.http.wasm",
                "typed_config": {"@type": "type.googleapis.com/envoy.extensions.filters.http.wasm.v3.Wasm",
                    "config": {"name": plugin_name, "root_id": plugin_name + "-root", "vm_config": {
                        "vm_id": plugin_name + "-vm", "runtime": "envoy.wasm.runtime.v8", "code": {"remote": {
                            "http_uri": {"uri": f"http://llm-token-stats-rate-limiter-e2e-counter-service.{ns}.svc.cluster.local:8080/wasm/{wasm}",
                                         "cluster": "llm-token-stats-rate-limiter-e2e-wasm", "timeout": "10s"}, "sha256": digest}}},
                        "configuration": {"@type": "type.googleapis.com/google.protobuf.StringValue",
                                          "value": config}}}}}})
        http_filter = patches.pop()
        value = http_filter["patch"]["value"]
        wasm_config = value.pop("typed_config")
        wasm_config["config"]["fail_open"] = True
        wasm_config["config"]["vm_config"]["nack_on_code_cache_miss"] = True
        name = plugin_name + "-wasm"
        value["name"] = name
        value["config_discovery"] = {
            "config_source": {"ads": {}}, "apply_default_config_without_warming": True,
            "default_config": {"@type": "type.googleapis.com/envoy.extensions.filters.http.lua.v3.Lua",
                               "inline_code": "function envoy_on_request(handle) end"},
            "type_urls": ["type.googleapis.com/envoy.extensions.filters.http.wasm.v3.Wasm",
                          "type.googleapis.com/envoy.extensions.filters.http.lua.v3.Lua"]}
        patches.append({"applyTo": "EXTENSION_CONFIG", "match": {"context": "GATEWAY"},
                        "patch": {"operation": "ADD", "value": {"name": name,
                                                                  "typed_config": wasm_config}}})
        patches.append(http_filter)
        obj("EnvoyFilter", plugin_name, {"workloadSelector": {"labels": {
            "app": "llm-token-stats-rate-limiter-e2e-gateway", "istio": "llm-token-stats-rate-limiter-e2e"}}, "configPatches": patches})
        return {"apiVersion": "v1", "kind": "List", "items": docs}

    def forward(self, target, *remote):
        ports = []
        for _ in remote:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                ports.append(sock.getsockname()[1])
        log = open(self.out / (target.replace("/", "-") + "-forward.log"), "w")
        process = subprocess.Popen(["kubectl", "--context", self.args.context, "-n", self.ns,
            "port-forward", target, *[f"{local}:{dest}" for local, dest in zip(ports, remote)],
            "--address", "127.0.0.1"], stdout=log, stderr=subprocess.STDOUT)
        self.forwards.append((process, log))

        def ready():
            check(process.poll() is None, f"port-forward 已退出: {target}")
            with socket.create_connection(("127.0.0.1", ports[0]), timeout=0.5):
                return True

        eventually(ready, 60)
        return ports

    def setup(self):
        if not self.args.loading_only and not self.args.management_only:
            check(shutil.which("nghttp"), "完整 E2E 需要 nghttp 验证 HTTP/2 串流")
        self.api_server = self.k("config", "view", "--minify", "-o",
                                 "jsonpath={.clusters[0].cluster.server}").strip()
        print(f"E2E 本地集群：{self.args.context} ({self.api_server})", flush=True)
        self.baseline = self.inventory()
        self.save("cluster-before.json", self.baseline)
        self.k("create", "-f", "-", data={"apiVersion": "v1", "kind": "Namespace",
            "metadata": {"name": self.ns, "labels": {"purpose": "llm-token-stats-rate-limiter-e2e", "istio-injection": "enabled"}}})
        self.created = True
        manifest = self.manifest()
        self.save("manifest.json", manifest)
        # Envoy 1.21 下载 remote WASM 失败后不会因业务端点就绪而自动重试。
        # 先确保下载源可用，再创建带 WASM 过滤器的网关监听器。
        base = [item for item in manifest["items"] if item["kind"] in ("Service", "ConfigMap") or
                item["kind"] == "Deployment" and item["metadata"]["name"] != "llm-token-stats-rate-limiter-e2e-gateway"]
        self.k("apply", "--server-side", "-f", "-", data={"apiVersion": "v1", "kind": "List", "items": base})
        for name in ("llm-token-stats-rate-limiter-e2e-redis", "llm-token-stats-rate-limiter-e2e-counter-service", "llm-token-stats-rate-limiter-e2e-fixture"):
            self.k("-n", self.ns, "rollout", "status", "deployment/" + name, "--timeout=180s", timeout=190)
        self.k("apply", "--server-side", "-f", "-", data=manifest)
        self.k("-n", self.ns, "rollout", "status", "deployment/llm-token-stats-rate-limiter-e2e-gateway", "--timeout=180s", timeout=190)
        self.cs = self.forward("service/llm-token-stats-rate-limiter-e2e-counter-service", 8080)[0]
        self.fixture = self.forward("service/llm-token-stats-rate-limiter-e2e-fixture", 8080)[0]
        pods = json.loads(self.k("-n", self.ns, "get", "pods", "-l", "app=llm-token-stats-rate-limiter-e2e-gateway", "-o", "json"))["items"]
        self.pods = sorted(p["metadata"]["name"] for p in pods)
        check(len(self.pods) == 2, "需要两个就绪的网关副本")
        self.gw = [self.forward("pod/" + p, 8080, 15090, 15000) for p in self.pods]
        self.save("environment.json", {"context": self.args.context, "api_server": self.api_server,
            "namespace": self.ns,
            "image": self.args.image, "pods": self.pods, "ttl_ms": 1500,
            "scope": "management-only" if self.args.management_only else "headers-only" if self.args.headers_only else "loading-only" if self.args.loading_only else "full",
            "git": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()})
        eventually(lambda: self.gateway(host="unmatched.test")["status"] == 200, 40)
        # ECDS starts with a pass-through default. Confirm rate limiting is active
        # before testing policy behavior, rather than mistaking fallback for success.
        fixture = json.loads(self.k("-n", self.ns, "get", "pods", "-l", "app=llm-token-stats-rate-limiter-e2e-fixture", "-o", "json"))["items"][0]
        self.k("create", "-f", "-", data={"apiVersion": "v1", "kind": "Namespace",
            "metadata": {"name": self.peer_ns}})
        self.peer_created = True
        peer = {"apiVersion": "v1", "kind": "List", "items": [
            {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "llm-token-stats-rate-limiter-e2e-fixture", "namespace": self.peer_ns},
             "spec": {"ports": [{"name": "http", "port": 8080, "targetPort": 8080}]}},
            {"apiVersion": "v1", "kind": "Endpoints", "metadata": {"name": "llm-token-stats-rate-limiter-e2e-fixture", "namespace": self.peer_ns},
             "subsets": [{"addresses": [{"ip": fixture["status"]["podIP"]}], "ports": [{"name": "http", "port": 8080}]}]}]}
        self.k("apply", "-f", "-", data=peer)
        self.assert_limiter_active()

    def assert_limiter_active(self):
        # A real occupied lease distinguishes an active limiter from the ECDS Lua default.
        self.config(self.service, self.key, 1)
        lease = None
        try:
            acquired = self.acquire(self.service, self.key, ttl=120000)
            check(acquired["status"] == 200 and acquired["body"].get("lease_id"), acquired)
            lease = acquired["body"]["lease_id"]
            eventually(lambda: all(self.gateway(pod=i, key=self.key)["status"] == 429 for i in range(2)), 60)
        finally:
            if lease:
                self.release(lease)
            self.delete(self.service, self.key)
            self.delete(self.service)

    def inventory(self):
        data = json.loads(self.k("get", "deployments,envoyfilters,configmaps", "-A", "-o", "json"))
        return [{"kind": item["kind"], "namespace": item["metadata"]["namespace"],
                 "name": item["metadata"]["name"], "spec": item.get("spec"),
                 "data": item.get("data")} for item in data["items"]
                if item["metadata"]["namespace"] != self.ns]

    def api(self, path, data=None, method=None):
        return request(self.cs, path, method or ("POST" if data is not None else "GET"), data)

    def config(self, service, key="", limit=1, enabled=True, port=8080, periods=None):
        if key:
            query = "/conn-quota?" + urlencode({"service": service, "port": port, "api_key_hash": hashlib.sha256(b"").hexdigest()})
            if self.api(query)["status"] == 404:
                self.config(service, enabled=False, port=port)
        payload = {"service": service, "port": port, "api_key_hash": hashlib.sha256(key.encode()).hexdigest(), "enabled": enabled}
        if periods is None:
            payload["max_concurrent"] = limit
        else:
            payload["periods"] = periods
        response = self.api("/conn-quota", payload, "PUT")
        check(response["status"] == 200, response)

    def delete(self, service, key="", port=8080):
        return self.api("/conn-quota?" + urlencode({"service": service, "port": port, "api_key_hash": hashlib.sha256(key.encode()).hexdigest()}), method="DELETE")

    def cluster(self, service=None, port=8080, subset=""):
        namespace, name = (service or self.service).split("/")
        return f"outbound|{port}|{subset}|{name}.{namespace}.svc.cluster.local"

    def acquire(self, service, key="", ttl=1500, port=8080, subset=""):
        return self.api("/acquire", {"upstream_cluster": self.cluster(service, port, subset), "api_key": key, "ttl_ms": ttl})

    def release(self, lease):
        return self.api("/release", {"lease_id": lease})

    def gateway(self, pod=0, host=None, key=None, data=None, authorization=None, path="/v1/chat/completions"):
        headers = {"Host": host or self.host}
        if authorization is not None:
            headers["Authorization"] = authorization
        elif key is not None:
            headers["Authorization"] = "Bearer " + key
        return request(self.gw[pod][0], path, "POST",
                       data if data is not None else {"messages": [{"role": "user", "content": "hello"}]}, headers)

    def control(self, **state):
        check(request(self.fixture, "/control", "PUT", state)["status"] == 200, state)

    def events(self, endpoint, **fields):
        events = request(self.fixture, "/control")["body"]["events"]
        return [e for e in events if e["path"] == "/" + endpoint and
                all(e["request"].get(k) == v for k, v in fields.items())]

    def redis(self, *args):
        return self.k("-n", self.ns, "exec", "deployment/llm-token-stats-rate-limiter-e2e-redis", "--", "redis-cli", "--raw", *args).strip()

    def set_policy_time(self, when):
        if when is None:
            self.k("-n", self.ns, "exec", COUNTER, "--", "rm", "-f", CLOCK)
        else:
            epoch = str(int(datetime.fromisoformat(when).timestamp()))
            self.k("-n", self.ns, "exec", COUNTER, "--", "sh", "-c",
                   'printf "%s\n" "$1" > "$2.tmp" && mv "$2.tmp" "$2"', "sh", epoch, CLOCK)

    def restart_counter(self):
        self.k("-n", self.ns, "rollout", "restart", COUNTER)
        self.k("-n", self.ns, "rollout", "status", COUNTER, "--timeout=60s", timeout=70)
        # Service port-forward can still pick a terminating Pod after a rollout.
        pods = json.loads(self.k("-n", self.ns, "get", "pods", "-l",
                                 "app=" + COUNTER.split("/")[1], "-o", "json"))["items"]
        live = [pod["metadata"]["name"] for pod in pods if not pod["metadata"].get("deletionTimestamp")]
        check(len(live) == 1, "Counter Service 滚动更新后应有一个存活副本")
        self.cs = self.forward("pod/" + live[0], 8080)[0]
        # A ready Pod does not imply that the fixture's Service route has converged.
        eventually(lambda: request(self.fixture, "/counter-health")["status"] == 200, 30)

    def leases(self, service=None, key=None, port=8080):
        service = service or self.service
        key = self.key if key is None else key
        name = f"rl:conn:v2:service:leases:{service}:{port}:" + hashlib.sha256(key.encode()).hexdigest()
        return int(self.redis("ZCARD", name))

    def idle(self, service=None, key=None, port=8080):
        eventually(lambda: self.leases(service, key, port) == 0)

    def metrics(self):
        return "\n".join(request(p[1], "/stats/prometheus")["raw"] for p in self.gw)

    def counter_cases(self):
        def crud():
            service = self.ns + "/crud"
            self.config(service, "opaque", 2)
            query = "/conn-quota?" + urlencode({"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"opaque").hexdigest()})
            item = self.api(query)["body"]
            check(item["service"] == service and item["port"] == 8080 and "domain" not in item and "api_key" not in item, item)
            check(item["api_key_hash"] == hashlib.sha256(b"opaque").hexdigest(), item)
            self.config(service, "opaque", 3)
            check(self.api(query)["body"]["periods"] == [{"max_concurrent": 3}], "更新失败")
            self.delete(service, "opaque")
            self.delete(service)
            check(self.api(query)["status"] == 404, "删除失败")
            return "service/port CRUD、SHA256 和无 domain 响应契约正确"
        self.run_case("CS-服务配置CRUD", crud)

        def pool_usage():
            service = self.ns + "/pool-usage"
            leases = []

            def usage(key):
                response = self.api("/conn-quota/usage", {
                    "service": service, "port": 8080,
                    "api_key_hash": hashlib.sha256(key.encode()).hexdigest()}, "POST")
                check(response["status"] == 200, response)
                return response["body"]

            try:
                self.config(service, limit=1)
                self.config(service, "known", limit=1)
                for _ in range(2):
                    acquired = self.acquire(service, "known", ttl=120000)
                    check(acquired["status"] == 200 and acquired["body"].get("lease_id"), acquired)
                    leases.append(acquired["body"]["lease_id"])
                for key in ("known", ""):
                    snapshot = usage(key)
                    check(snapshot == {"active": True, "max_concurrent": 1,
                                         "current_count": 1, "remaining": 0}, snapshot)
                self.config(service, "known", enabled=False)
                snapshot = usage("known")
                check(snapshot == {"active": False, "max_concurrent": None,
                                          "current_count": 1, "remaining": None}, snapshot)
                for lease in leases:
                    self.release(lease)
                # Deliberately retain an expired ZSET member; usage must exclude it.
                pool = f"rl:conn:v2:service:leases:{service}:8080:" + hashlib.sha256(b"known").hexdigest()
                self.redis("ZADD", pool, "1", "expired-usage-member")
                check(usage("known")["current_count"] == 0, "查询将过期残留算入占用")
                snapshot = usage("missing")
                check(snapshot == {"active": False, "max_concurrent": None,
                                            "current_count": 0, "remaining": None}, snapshot)
                check(self.api("/config")["status"] == self.api("/configs")["status"] == 404,
                      "旧管理接口仍可访问")
            finally:
                for lease in leases:
                    self.release(lease)
                self.delete(service, "known")
                self.delete(service)
            return "独立池与共享池分别计数，禁用保留真实占用，过期残留排除，旧路由404"
        self.run_case("CS-槽位占用查询", pool_usage)

        def import_cli():
            service = self.ns + "/imported"
            key = "import-test-key"
            rule = {"service": service, "port": 8080, "api_key_hash": hashlib.sha256(key.encode()).hexdigest(), "max_concurrent": 2, "enabled": True}
            source = self.out / "import-rules.json"
            source.write_text(json.dumps([rule, {**rule, "api_key_hash": hashlib.sha256(b"").hexdigest(), "enabled": False}]))
            command = ["bash", str(ROOT / "scripts/import-service-configs.sh"), "-f", str(source), "-u", f"http://127.0.0.1:{self.cs}"]
            result = subprocess.run(command, text=True, capture_output=True, timeout=20)
            check(result.returncode == 0 and key not in result.stdout + result.stderr, result.stdout + result.stderr)
            query = "/conn-quota?" + urlencode({"service": service, "port": 8080, "api_key_hash": hashlib.sha256(key.encode()).hexdigest()})
            check(self.api(query)["body"]["periods"] == [{"max_concurrent": 2}], "导入未生效")
            source.write_text(json.dumps([{**rule, "enabled": "bad"}]))
            result = subprocess.run(command, text=True, capture_output=True, timeout=20)
            check(result.returncode != 0 and key not in result.stdout + result.stderr, result.stdout + result.stderr)
            check(self.api(query)["body"]["periods"] == [{"max_concurrent": 2}], "错误导入修改了已有规则")
            self.delete(service, key)
            self.delete(service)
            return "JSON规则导入成功，非法规则失败退出且不修改原值，输出无明文Key"
        self.run_case("CS-服务规则导入脚本", import_cli)

        def pagination():
            check(self.api("/conn-quotas?cursor=0&limit=2")["body"]["configs"] == [], "空页不是空数组")
            for n in range(15):
                self.config(self.ns + f"/page{n}")
            cursor, seen = "0", set()
            for _ in range(100):
                response = self.api("/conn-quotas?" + urlencode({"cursor": cursor, "limit": 2}))
                check(response["status"] == 200, response)
                for item in response["body"]["configs"]:
                    check("api_key" not in item and "domain" not in item, item)
                    seen.add((item["service"], item["port"]))
                cursor = response["body"]["cursor"]
                if cursor == "0":
                    break
            check(all((self.ns + f"/page{n}", 8080) in seen for n in range(15)), seen)
            return "完整翻页收齐15条服务规则，空页与摘要字段正确"
        self.run_case("CS-分页列表", pagination)

        def validation():
            payload = {"service": self.service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest(), "enabled": True, "max_concurrent": 1}
            invalid = [{**payload, "service": v} for v in ("llm-token-stats-rate-limiter-e2e-fixture", f"llm-token-stats-rate-limiter-e2e-fixture.{self.ns}.svc.cluster.local", "*", self.ns + "/*")]
            invalid += [{**payload, "port": v} for v in (None, 0, 65536, 1.5, "8080")]
            invalid += [{**payload, "domain": self.host}, {**payload, "enabled": None}]
            for data in invalid:
                check(self.api("/conn-quota", data, "PUT")["status"] == 400, data)
            for path in ("/conn-quota?domain=example.com", "/conn-quotas?domain=example.com", "/conn-quota?service=" + self.service):
                check(self.api(path)["status"] == 400, path)
            for data in ({"domain": self.host, "ttl_ms": 1000}, {"upstream_cluster": self.cluster(), "service": self.service, "ttl_ms": 1000}):
                check(self.api("/acquire", data)["status"] == 400, data)
            for path in ("/acquire", "/renew", "/release"):
                check(self.api(path + "?domain=x", {}, "POST")["status"] == 400, path)
            return "仅namespace/name有效；端口必填；domain和身份覆盖字段拒绝"
        self.run_case("CS-新契约输入校验", validation)

        def policies():
            service = self.ns + "/policy"
            self.config(service, "", 1)
            self.config(service, "known", 1)
            key_lease = self.acquire(service, "known")["body"]
            default_lease = self.acquire(service, "known")["body"]
            check(default_lease.get("lease_id"), default_lease)
            check(self.acquire(service, "unknown")["body"].get("reason") == "limit_exceeded", "未知 Key 未共享剩余额度")
            check(self.acquire(service)["body"].get("reason") == "limit_exceeded", "空 Key 未共享剩余额度")
            self.config(service, "known", 1, enabled=False)
            check(self.acquire(service, "known")["body"].get("reason") == "limit_exceeded", "禁用key未匹配默认额度")
            self.release(key_lease["lease_id"])
            check(self.acquire(service, "known")["body"].get("reason") == "limit_exceeded", "释放key影响了默认池")
            self.release(default_lease["lease_id"])
            self.config(service, "", 1, enabled=False)
            check(self.acquire(service, "known")["body"] == {"allowed": True}, "全部禁用未放行")
            check(self.acquire(self.ns + "/missing")["body"] == {"allowed": True}, "无规则产生租约")
            check(self.api("/release", {"lease_id": default_lease["lease_id"]})["body"]["released"] is False, "重复释放不幂等")
            return "独立槽优先，满额借用共享，空 Key 和未知 Key 共享，全部规则禁用时放行"
        self.run_case("CS-规则优先级与独立额度池", policies)

        def ttl():
            service = self.ns + "/ttl"
            self.config(service, "ttl")
            first = self.acquire(service, "ttl", 600)["body"]
            time.sleep(0.3)
            check(self.api("/renew", {"lease_id": first["lease_id"], "ttl_ms": 1600})["body"]["renewed"], "续约失败")
            time.sleep(0.5)
            check(self.acquire(service, "ttl")["body"].get("reason") == "limit_exceeded", "续约无效")
            self.release(first["lease_id"])
            check(not self.api("/renew", {"lease_id": first["lease_id"], "ttl_ms": 1600})["body"]["renewed"], "租约复活")
            self.acquire(service, "ttl", 100)
            time.sleep(0.2)
            next_lease = self.acquire(service, "ttl")["body"]
            check(next_lease["current_count"] == 1, next_lease)
            self.release(next_lease["lease_id"])
            return "续约保持额度、释放不复活、TTL到期回收通过"
        self.run_case("CS-TTL续约释放", ttl)

        def unsupported():
            for cluster in ("PassthroughCluster", "BlackHoleCluster", "outbound|8080||external.example.com", "outbound|8080||fixture.ai.svc.other"):
                result = self.api("/acquire", {"upstream_cluster": cluster, "ttl_ms": 1000})
                check(result["status"] == 200 and result["body"] == {"allowed": True}, result)
            return "非Kubernetes目标不创建租约并正常放行"
        self.run_case("CS-无法识别目标放行", unsupported)

        def period_validation():
            service = self.ns + "/period-validation"
            shared = {"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest(), "enabled": False}
            independent = {**shared, "enabled": True, "api_key_hash": hashlib.sha256(b"known").hexdigest(), "max_concurrent": 0}
            query = "/conn-quota?" + urlencode({"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest()})
            missing = self.api("/conn-quota", independent, "PUT")
            check(missing["status"] == 400 and missing["body"] ==
                  {"error": "配置错误，需要先设置无API Key的共享配置"}, missing)
            for periods, limit in (([], 10), (None, 11)):
                response = self.api("/conn-quota", {**shared, "periods": periods, "max_concurrent": limit}, "PUT")
                check(response["status"] == 200, response)
                check(self.api(query)["body"]["periods"] == [{"max_concurrent": limit}], "空时段未按全天上限写入")
            valid = [{"start": "22:00", "end": "02:00", "max_concurrent": 0},
                     {"start": "02:00", "end": "05:00", "max_concurrent": 3}]
            check(self.api("/conn-quota", {**shared, "periods": valid}, "PUT")["status"] == 200, valid)
            check(self.api("/conn-quota", independent, "PUT")["status"] == 200, "禁用的共享配置仍应满足前置条件")
            before = self.api(query)
            check(before["status"] == 200 and before["body"]["periods"] == valid, before)
            check(self.api(query.replace(hashlib.sha256(b"").hexdigest(), hashlib.sha256(b"known").hexdigest()))["body"]["periods"] == [{"max_concurrent": 0}],
                  "查询未将全天零额度转换为 periods")
            invalid = [
                {"periods": periods} for periods in (
                    [], None, [{}], [{"max_concurrent": None}], [{"max_concurrent": -1}],
                    [{"start": "09:00", "max_concurrent": 2}],
                    [{"start": "", "end": "", "max_concurrent": 2}],
                    [{"start": "09:00", "end": "09:00", "max_concurrent": 2}],
                    [{"start": "9:00", "end": "12:00", "max_concurrent": 2}],
                    [valid[0], {"start": "01:00", "end": "03:00", "max_concurrent": 3}],
                    [{"max_concurrent": 1}, valid[0]],
                )
            ] + [{"periods": valid, "max_concurrent": 1}]
            for fields in invalid:
                response = self.api("/conn-quota", {**shared, **fields}, "PUT")
                check(response["status"] == 400, {"fields": fields, "response": response})
                check(self.api(query)["body"] == before["body"], "非法时段修改了原配置")
            check(self.delete(service)["status"] == 409, "独立规则存在时删除了共享配置")
            check(self.delete(service, "known")["status"] == 200, "删除独立规则失败")
            check(self.delete(service)["status"] == 200, "删除共享规则失败")
            return "前置错误与删除冲突准确，查询规范化，12 种非法更新保留原规则"
        self.run_case("CS-分时规则校验与共享前置", period_validation)

        def config_race():
            for n in range(20):
                service = self.ns + f"/race-{n}"
                self.config(service, enabled=False)
                payload = {"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"a").hexdigest(),
                           "enabled": False, "max_concurrent": 0}
                start = threading.Barrier(2)

                def put():
                    start.wait(timeout=5)
                    return self.api("/conn-quota", payload, "PUT")

                def delete():
                    start.wait(timeout=5)
                    return self.delete(service)

                put_future, delete_future = self.pool.submit(put), self.pool.submit(delete)
                written, deleted = put_future.result(), delete_future.result()
                query = "/conn-quota?" + urlencode({"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest()})
                status = (written["status"], deleted["status"])
                check(status in ((200, 409), (400, 200)), (written, deleted))
                if status == (400, 200):
                    check(written["body"] == {"error": "配置错误，需要先设置无API Key的共享配置"}, written)
                expected = 200 if status == (200, 409) else 404
                check(self.api(query)["status"] == self.api(query.replace(hashlib.sha256(b"").hexdigest(), hashlib.sha256(b"a").hexdigest()))["status"] == expected,
                      "共享规则与独立规则的最终状态不一致")
                self.delete(service, "a")
                self.delete(service)
            return "真实 Redis 上并发创建独立规则和删除共享规则，20 轮均保持引用一致"
        self.run_case("CS-共享删除与独立写入竞态", config_race)

        def concurrent_pools():
            service = self.ns + "/concurrent-pools"
            self.config(service, limit=5)
            for key in ("a", "b"):
                self.config(service, key, limit=1)
            start = threading.Barrier(40)

            def acquire(key):
                start.wait(timeout=5)
                return self.acquire(service, key, ttl=30000)

            leases = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=40) as workers:
                responses = list(workers.map(acquire, [("", "a", "b")[i % 3] for i in range(40)]))
            try:
                for response in responses:
                    check(response["status"] == 200, response)
                    result = response["body"]
                    if result.get("allowed") is True:
                        leases.append(result["lease_id"])
                    else:
                        check(result.get("reason") == "limit_exceeded", result)
                check(len(set(leases)) == len(leases) == 7, leases)
                for key, expected in (("", 5), ("a", 1), ("b", 1)):
                    check(self.leases(service, key) == expected, {"key": key, "expected": expected})
            finally:
                for lease in leases:
                    check(self.release(lease)["body"]["released"], "并发租约释放失败")
            return "40 次请求共获得 7 个租约，两个独立池各 1 个，共享池 5 个"
        self.run_case("CS-并发申请独立与共享槽", concurrent_pools)

        def large_limit():
            service = self.ns + "/large-limit"
            limit = 2**63 - 1
            self.config(service, limit=limit)
            query = "/conn-quota?" + urlencode({"service": service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest()})
            check(self.api(query)["body"]["periods"] == [{"max_concurrent": limit}], "配置查询丢失精度")
            response = self.acquire(service)
            check(response["status"] == 200 and response["body"].get("max_concurrent") == limit, response)
            check(self.release(response["body"]["lease_id"])["body"]["released"], "释放租约失败")
            return "64 位最大上限在 HTTP、Redis Lua 和查询中精确往返"
        self.run_case("CS-最大整数额度往返", large_limit)

        def renew_release():
            service = self.ns + "/renew-release"
            self.config(service)
            lease = self.acquire(service, ttl=3000)["body"]["lease_id"]
            try:
                for ttl in (9000, 1000, 3000):
                    result = self.api("/renew", {"lease_id": lease, "ttl_ms": ttl})
                    check(result["status"] == 200 and result["body"].get("renewed") is True, result)
                    check(int(self.redis("PTTL", "rl:conn:v2:lease:" + lease)) > 6000, "重复续约缩短了 TTL")
            finally:
                self.release(lease)

            for _ in range(10):
                lease = self.acquire(service, ttl=30000)["body"]["lease_id"]
                start = threading.Barrier(2)

                def renew():
                    start.wait(timeout=5)
                    return self.api("/renew", {"lease_id": lease, "ttl_ms": 30000})

                def release():
                    start.wait(timeout=5)
                    return self.release(lease)

                renewing, releasing = self.pool.submit(renew), self.pool.submit(release)
                renewed, released = renewing.result(), releasing.result()
                check(renewed["status"] == 200 and (renewed["body"].get("renewed") is True
                      or renewed["body"].get("reason") == "lease_not_found"), renewed)
                check(released["status"] == 200 and released["body"].get("released") is True, released)
                check(self.redis("EXISTS", "rl:conn:v2:lease:" + lease) == "0" and self.leases(service, "") == 0,
                      "并发续约恢复了已释放的租约")
                result = self.api("/renew", {"lease_id": lease, "ttl_ms": 30000})
                check(result["status"] == 200 and result["body"].get("reason") == "lease_not_found", result)
            return "短 TTL 续约保留已延长的租约，10 轮续约与释放并发均清除租约"
        self.run_case("CS-重复续约与释放竞态", renew_release)

    def api_key_header_cases(self):
        def send(headers, pod=0):
            conn = http.client.HTTPConnection("127.0.0.1", self.gw[pod][0], timeout=10)
            body = json.dumps({"messages": [{"role": "user", "content": "hello"}]}).encode()
            try:
                conn.putrequest("POST", "/v1/chat/completions", skip_host=True)
                conn.putheader("Host", self.host)
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Content-Length", str(len(body)))
                for name, value in headers:
                    conn.putheader(name, value)
                conn.endheaders(body)
                response = conn.getresponse()
                content = response.read().decode()
                return {"status": response.status, "raw": content}
            finally:
                conn.close()

        def apply(headers):
            self.api_key_headers = headers
            self.apply_domains(["*"])

        def selected(headers, expected, pod=0):
            self.control(clear=True)
            response = send(headers, pod)
            events = self.events("acquire")
            return (response["status"] == 200 and len(events) == 1
                    and events[0]["request"].get("api_key") == expected)

        auth = [("Authorization", "bEaReR   " + self.key2)]
        ordered = ["X-API-Key", "Authorization"]
        try:
            def ordered_case():
                apply(ordered)
                for pod in range(2):
                    eventually(lambda: selected([("x-api-key", self.key)] + auth, self.key, pod), 30)
                    for headers, expected in (
                        (auth, self.key2),
                        ([("x-api-key", "Bearer " + self.key)] + auth, self.key2),
                        ([("x-api-key", "one,two")] + auth, self.key2),
                        ([("x-api-key", "a" * 4097)] + auth, self.key2),
                        ([("x-api-key", self.key), ("x-api-key", self.key2)] + auth, self.key2),
                        ([("x-api-key", "one,two"), ("Authorization", "Basic invalid")], ""),
                    ):
                        check(selected(headers, expected, pod), "候选回退或重复头处理不符")
                return "双副本实测自定义头优先、Bearer去前缀、缺失/重复/空白/逗号/超长回退和全部无效"
            self.run_case("GW-APIKey有序候选", ordered_case)

            def disabled_case():
                for setting in ("__missing__", None, []):
                    apply(setting)
                    for pod in range(2):
                        eventually(lambda: selected([("x-api-key", self.key)] + auth, "", pod), 30)
                return "字段缺失、null和空数组均向acquire传空Key，原业务200"
            self.run_case("GW-APIKey空配置", disabled_case)

            def authorization_case():
                apply(["Authorization"])
                for pod in range(2):
                    eventually(lambda: selected([("x-api-key", self.key)] + auth, self.key2, pod), 30)
                    check(selected(auth + [("Authorization", "Bearer " + self.key)], "", pod), "重复Authorization被错误接收")
                return "仅指定Authorization时忽略自定义头，Bearer大小写及多空格有效，重复头无效"
            self.run_case("GW-APIKeyAuthorization", authorization_case)

            def policy_and_failure():
                apply(ordered)
                self.config(self.service, self.key, 1)
                self.config(self.service, self.key2, 1)
                self.config(self.service, enabled=False)
                for pod in range(2):
                    eventually(lambda: selected([("x-api-key", self.key)] + auth, self.key, pod), 30)
                    self.idle(key=self.key)
                lease = self.acquire(self.service, self.key, ttl=120000)["body"]["lease_id"]
                headers = [("x-api-key", self.key)] + auth
                try:
                    for pod in range(2):
                        check(send(headers, pod)["status"] == 429, "自定义头Key应命中已满策略")
                        check(send(auth, pod)["status"] == 200, "其他Key应独立放行")
                    self.control(acquire="503", clear=True)
                    try:
                        for pod in range(2):
                            check(send(headers, pod)["status"] == 200, "自定义头acquire故障未放行")
                        check(len(self.events("acquire", api_key=self.key)) == 2, "故障探针没有到达依赖")
                    finally:
                        self.control(acquire="normal")
                    apply(["Authorization", "authorization"])
                    def disabled():
                        self.control(clear=True)
                        return all(send(headers, pod)["status"] == 200 for pod in range(2)) and not self.events("acquire")
                    eventually(disabled, 30)
                finally:
                    self.release(lease)
                return "真实自定义Key策略429、其他Key200、依赖503故障放行、非法配置禁用且不发送acquire"
            self.run_case("GW-APIKey策略与故障放行", policy_and_failure)
        finally:
            apply(["Authorization"])
            self.config(self.service, self.key, 1)
            self.config(self.service, self.key2, 1)
            self.config(self.service, enabled=False)
            for pod in range(2):
                eventually(lambda: selected(auth, self.key2, pod), 30)
            self.save("api-key-header-events.json", request(self.fixture, "/control")["body"])

    def gateway_cases(self):
        self.config(self.service, self.key)
        self.config(self.service, self.key2, 2)

        def route_identity():
            self.control(clear=True)
            for host, path in ((self.host, "/v1/chat/completions"), ("second.e2e.test", "/short")):
                response = self.gateway(host=host, key=self.key, path=path)
                check(response["status"] == 200, response)
                self.idle()
            events = self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key)
            check(len(events) == 2, events)
            check(all("domain" not in e["request"] and "service" not in e["request"] for e in events), events)
            check(all(json.loads(e["body"]).get("lease_id") for e in events), events)
            self.save("route-identity.json", events)
            return "短名和FQDN路由均取得真实cluster；Wasm发送原值，CounterService成功创建租约"
        self.run_case("GW-真实路由目标与短名FQDN", route_identity)

        def shared_domains():
            self.idle(); self.control(clear=True)
            held = self.pool.submit(self.gateway, 0, self.host, self.key, {"stream": True, "hold_seconds": 5})
            event = eventually(lambda: self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key))[-1]
            lease = json.loads(event["body"])["lease_id"]
            time.sleep(2.3)
            renewals = self.events("renew", lease_id=lease)
            check(len(renewals) >= 2 and int(self.redis("PTTL", "rl:conn:v2:lease:" + lease)) > 0, renewals)
            check(self.gateway(pod=1, host="second.e2e.test", key=self.key)["status"] == 429, "不同域名未共享额度")
            check(held.result()["status"] == 200, "原SSE异常")
            self.idle()
            check(self.gateway(pod=1, host="second.e2e.test", key=self.key)["status"] == 200, "释放后未恢复")
            self.idle(); self.save("long-stream-renewals.json", request(self.fixture, "/control")["body"])
            return "跨域名、跨双副本共享额度，超过初始TTL继续续约，释放后恢复"
        self.run_case("GW-跨域名共享及长请求续约", shared_domains)

        def default_pool():
            self.config(self.service, "", 1)
            try:
                held = self.pool.submit(self.gateway, 0, None, None, {"stream": True, "hold_seconds": 2})
                eventually(lambda: self.leases(key="") == 1)
                for auth in ("Basic malformed", "Bearer unknown"):
                    check(self.gateway(pod=1, authorization=auth)["status"] == 429, auth)
                check(self.gateway(pod=1, key=self.key)["status"] == 200, "具体key不应占用默认池")
                check(held.result()["status"] == 200, "无头请求异常")
                self.idle(key="")
            finally:
                self.config(self.service, enabled=False)
            return "缺少凭据、非法头和未知key共用默认池，具体key独立"
        self.run_case("GW-服务端口默认额度", default_pool)

        def shared_overflow():
            self.config(self.service, periods=[{"max_concurrent": 1}])
            holder = self.acquire(self.service, self.key, ttl=120000)["body"]["lease_id"]
            try:
                self.control(clear=True)
                overflow = self.pool.submit(self.gateway, 0, None, self.key, {"stream": True, "hold_seconds": 4})
                try:
                    eventually(lambda: self.leases(key="") == 1)
                    check(self.leases() == 1, "借用共享槽的请求重复占用了独立槽")
                    check(self.gateway(pod=1, key=self.key)["status"] == 429, "两池均满时未拒绝")
                    check(self.gateway(pod=1)["status"] == 429, "空 Key 未与借用请求争用共享池")
                    check(overflow.result()["status"] == 200, "借用共享槽的 SSE 异常")
                    self.idle(key="")
                    check(self.gateway(pod=1, key=self.key)["status"] == 200, "共享槽释放后未恢复")
                finally:
                    overflow.result(timeout=10)
                    self.idle(key="")
            finally:
                self.release(holder)
                self.config(self.service, enabled=False)
            return "两个副本网关验证独立槽优先、借用共享槽、两池满时 429 及释放后恢复"
        self.run_case("GW-独立槽满后借用共享槽", shared_overflow)

        self.timed_pool_cases()
        self.orphan_rule_case()
        self.http2_pool_case()

        def isolation():
            identities = [(self.service, 8081, "/port"), (self.ns + "/llm-token-stats-rate-limiter-e2e-fixture-alt", 8080, "/other"), (self.peer_ns + "/llm-token-stats-rate-limiter-e2e-fixture", 8080, "/peer")]
            for service, port, path in identities:
                self.config(service, self.key, port=port)
            try:
                held = self.pool.submit(self.gateway, 0, None, self.key, {"stream": True, "hold_seconds": 3})
                eventually(lambda: self.leases() == 1)
                for service, port, path in identities:
                    response = self.gateway(pod=1, key=self.key, path=path)
                    check(response["status"] == 200, response)
                    events = self.events("acquire", upstream_cluster=self.cluster(service, port), api_key=self.key)
                    check(events and json.loads(events[-1]["body"]).get("lease_id"), events)
                    self.idle(service, self.key, port)
                check(self.gateway(pod=1, key=self.key)["status"] == 429, "主服务未保持占用")
                check(held.result()["status"] == 200, "主流失败");self.idle()
            finally:
                for service, port, path in identities:
                    self.delete(service, self.key, port)
            return "不同Service、namespace和Service端口额度隔离；8081→targetPort8080按8081计数"
        self.run_case("GW-服务命名空间端口隔离", isolation)

        def weighted():
            self.control(clear=True)
            self.config(self.service, self.key, 1)
            self.config(self.ns + "/llm-token-stats-rate-limiter-e2e-fixture-alt", self.key, 1)
            try:
                for path in ("/subset", "/weighted"):
                    for _ in range(30):
                        check(self.gateway(key=self.key, path=path)["status"] == 200, "加权路由失败")
                        self.idle();self.idle(self.ns + "/llm-token-stats-rate-limiter-e2e-fixture-alt")
                events = self.events("acquire", api_key=self.key)
                seen = {e["request"]["upstream_cluster"] for e in events}
                expected = {self.cluster(subset="v1"), self.cluster(subset="v2"), self.cluster(), self.cluster(self.ns + "/llm-token-stats-rate-limiter-e2e-fixture-alt")}
                check(expected <= seen, seen)
                for event in events:
                    result = json.loads(event["body"])
                    check(result.get("lease_id") and result.get("max_concurrent") == 1, event)
                # Occupy the common service pool, then both weighted subsets must deny.
                occupied = self.acquire(self.service, self.key, ttl=10000)["body"]["lease_id"]
                try:
                    for _ in range(8):
                        check(self.gateway(key=self.key, path="/subset")["status"] == 429, "subset意外拆分额度")
                finally:
                    self.release(occupied)
                self.save("weighted-route-targets.json", events)
                return "读取加权路由实际选中cluster；v1/v2共享服务端口池，跨服务分别计数"
            finally:
                self.delete(self.ns + "/llm-token-stats-rate-limiter-e2e-fixture-alt", self.key)
        self.run_case("GW-subset及加权路由", weighted)

        def hot_update():
            held = self.pool.submit(self.gateway, 0, None, self.key, {"stream": True, "hold_seconds": 2.5})
            eventually(lambda: self.leases() == 1)
            check(self.gateway(pod=1, key=self.key)["status"] == 429, "更新前未拒绝")
            self.config(self.service, self.key, 2)
            check(self.gateway(pod=1, key=self.key)["status"] == 200, "更新未生效")
            check(held.result()["status"] == 200, "原流异常");self.idle()
            self.delete(self.service, self.key)
            check(self.gateway(key=self.key)["status"] == 200, "删除规则未放行")
            self.config(self.service, self.key)
            return "阈值即时更新，删除规则放行"
        self.run_case("GW-服务规则热更新", hot_update)

        def corrupt():
            key = "corrupt"
            redis_key = f"rl:conn:v2:service:config:{self.service}:8080:" + hashlib.sha256(key.encode()).hexdigest()
            self.config(self.service, "", 100)
            try:
                for field in ("enabled", "periods"):
                    for value in (None, "garbage", "TRUE", "0", "1.5"):
                        self.config(self.service, key)
                        if value is None:
                            self.redis("HDEL", redis_key, field)
                        else:
                            self.redis("HSET", redis_key, field, value)
                        self.control(clear=True)
                        check(self.gateway(key=key)["status"] == 200, "内部故障阻断业务")
                        event = eventually(lambda: self.events("acquire", upstream_cluster=self.cluster(), api_key=key))[-1]
                        check(event["status"] == 500 and json.loads(event["body"]).get("reason") == "invalid_config", event)
                        check(self.leases(key=key) == 0 and self.leases(key="") == 0, "损坏配置产生计数")
                return "10种损坏配置内部500，网关业务200，不回退或创建租约"
            finally:
                self.delete(self.service, key)
                self.config(self.service, enabled=False)
        self.run_case("GW-损坏规则fail-open", corrupt)

        def direct_response():
            self.control(clear=True)
            response = self.gateway(host="no-route.test")
            check(response["status"] == 404, response)
            check(not self.events("acquire"), "无转发目标仍调用了acquire")
            return "无匹配路由时保留网关404，不发送acquire"
        self.run_case("GW-无上游路由目标放行", direct_response)

        def upstream_errors():
            for status in (429, 500, 503):
                self.control(clear=True)
                response = self.gateway(key=self.key, data={"response_status": status})
                check(response["status"] == status and response["body"] == {"error": "upstream fixture error"}, response)
                events = self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key)
                check(events and json.loads(events[-1]["body"]).get("allowed") is True, events)
                self.idle()
            return "上游自身429/500/503及响应体原样透传，acquire明确允许"
        self.run_case("GW-上游错误原样透传", upstream_errors)

    def timed_pool_cases(self):
        shared_periods = [
            {"start": "22:00", "end": "02:00", "max_concurrent": 2},
            {"start": "02:00", "end": "05:00", "max_concurrent": 0},
        ]
        independent_periods = [{"start": "01:00", "end": "03:00", "max_concurrent": 1}]

        def config_periods():
            self.config(self.service, periods=shared_periods)
            self.config(self.service, self.key, periods=independent_periods)

        def reset():
            self.set_policy_time(None)
            self.config(self.service, enabled=False)
            self.config(self.service, self.key, 1)

        def midnight():
            config_periods()
            evidence = []
            try:
                samples = [
                    ("2026-12-07T13:59:59+00:00", self.key, 200, None),
                    ("2026-12-07T14:00:00+00:00", self.key, 200, 2),
                    ("2026-12-07T15:59:59+00:00", self.key, 200, 2),
                    ("2026-12-07T16:00:00+00:00", self.key, 200, 2),
                    ("2026-12-07T16:59:59+00:00", self.key, 200, 2),
                    ("2026-12-07T17:00:00+00:00", self.key, 200, 1),
                    ("2026-12-07T18:00:00+00:00", self.key, 200, 1),
                    ("2026-12-07T18:00:00+00:00", None, 429, None),
                    ("2026-12-07T19:00:00+00:00", self.key, 429, None),
                    ("2026-12-07T21:00:00+00:00", self.key, 200, None),
                ]
                for when, key, status, limit in samples:
                    self.idle()
                    self.idle(key="")
                    self.set_policy_time(when)
                    self.control(clear=True)
                    response = self.gateway(pod=1, key=key)
                    events = self.events("acquire", upstream_cluster=self.cluster())
                    check(len(events) == 1, events)
                    policy = json.loads(events[0]["body"])
                    evidence.append({"utc": when, "status": response["status"], "policy": policy})
                    check(response["status"] == status and events[0]["status"] == 200, evidence[-1])
                    if status == 429:
                        check(policy.get("allowed") is False and policy.get("reason") == "limit_exceeded", policy)
                    elif limit is None:
                        check(policy == {"allowed": True}, policy)
                    else:
                        check(policy.get("lease_id") and policy.get("max_concurrent") == limit, policy)
            finally:
                self.save("policy-midnight.json", evidence)
                reset()
            return "东八区跨日窗口、起止秒、独立排班、零额度及窗口外放行通过"
        self.run_case("GW-东八区跨午夜分时边界", midnight)

        def downgrade():
            config_periods()
            streams = []
            try:
                self.set_policy_time("2026-12-07T17:59:59+00:00")
                self.control(clear=True)
                for pod, limit in ((0, 1), (1, 2)):
                    streams.append(self.pool.submit(self.gateway, pod, None, self.key,
                                                    {"stream": True, "hold_seconds": 8}))
                    events = eventually(lambda: len(found := self.events("acquire", api_key=self.key)) > pod and found)
                    lease = json.loads(events[-1]["body"])
                    check(lease.get("max_concurrent") == limit and lease.get("lease_id"), lease)
                    check(self.leases(key="" if pod else self.key) == 1, "SSE 未占用预期池")
                lease_ids = [json.loads(event["body"])["lease_id"] for event in events]
                pointers = [self.redis("GET", "rl:conn:v2:lease:" + lease) for lease in lease_ids]
                expected = [
                    f"rl:conn:v2:service:leases:{self.service}:8080:" + hashlib.sha256(key.encode()).hexdigest()
                    for key in (self.key, "")
                ]
                check(pointers == expected, pointers)
                self.set_policy_time("2026-12-07T18:00:00+00:00")
                self.control(clear=True)
                for key in (self.key, None):
                    check(self.gateway(key=key)["status"] == 429, "降为 0 后仍接收新请求")
                for lease, pointer in zip(lease_ids, expected):
                    renews = eventually(lambda: len(found := self.events("renew", lease_id=lease)) >= 4 and found)
                    check(all(event["status"] == 200 and json.loads(event["body"]).get("renewed")
                              for event in renews), renews)
                    check(self.redis("GET", "rl:conn:v2:lease:" + lease) == pointer, "变更时段后租约脱离原池")
                for stream in streams:
                    response = stream.result()
                    check(response["status"] == 200 and "[DONE]" in response["raw"], response)
                self.idle()
                self.idle(key="")
                check(self.gateway(key=self.key)["status"] == 200, "独立槽释放后未恢复")
                check(self.gateway()["status"] == 429, "共享额度仍应为零")
                self.save("policy-downgrade.json", {"leases": lease_ids, "pointers": pointers,
                          "events": request(self.fixture, "/control")["body"]["events"]})
            finally:
                for stream in streams:
                    stream.result(timeout=15)
                reset()
            return "共享额度 2→0，两个既有 SSE 超过原 TTL 仍在原池续约并结束，新请求按新时段准入"
        self.run_case("GW-时段降额后原槽续约", downgrade)

    def orphan_rule_case(self):
        def orphan():
            port = 8081
            key = "orphan-e2e-key"
            bad_enabled = "malformed-e2e-key"
            bad_period = "bad-window-e2e-key"
            hashes = {key: hashlib.sha256(key.encode()).hexdigest() for key in (key, bad_enabled, bad_period)}
            redis_key = {key: f"rl:conn:v2:service:config:{self.service}:{port}:{digest}" for key, digest in hashes.items()}
            self.redis("HSET", redis_key[key], "enabled", "true", "max_concurrent", "1")
            self.redis("HSET", redis_key[bad_enabled], "enabled", "bad")
            self.redis("HSET", redis_key[bad_period], "enabled", "true",
                       "periods", '[{"start":null,"end":null,"max_concurrent":"1"}]')
            streams = []
            try:
                self.restart_counter()

                def warnings():
                    logs = self.k("-n", self.ns, "logs", COUNTER)
                    reasons = {key: "配置错误，需要先设置无API Key的共享配置",
                               bad_enabled: "enabled must be true or false", bad_period: "invalid period times"}
                    found = []
                    for name, reason in reasons.items():
                        entry = next((line for line in logs.splitlines() if hashes[name] in line and reason in line
                                      and self.service in line and "port=8081" in line and "当前规则不生效" in line), None)
                        if entry is None:
                            return None
                        found.append(entry)
                    check(all(name not in "\n".join(found) for name in hashes), found)
                    return found

                self.save("orphan-rule-startup.log", "\n".join(eventually(warnings, 15)) + "\n")
                self.control(clear=True)
                check(self.gateway(key=key, path="/port")["status"] == 200, "孤立规则阻断业务")
                before = self.events("acquire", upstream_cluster=self.cluster(port=port), api_key=key)
                check(len(before) == 1 and json.loads(before[0]["body"]) == {"allowed": True}, before)
                self.config(self.service, enabled=False, port=port)
                check(self.delete(self.service, port=port)["status"] == 409, "共享规则仍被引用时删除成功")
                streams.append(self.pool.submit(self.gateway, 0, None, key,
                                                {"stream": True, "hold_seconds": 4}, None, "/port"))
                eventually(lambda: self.leases(key=key, port=port) == 1)
                check(self.gateway(pod=1, key=key, path="/port")["status"] == 429, "补齐共享配置后未激活")
                response = streams[0].result()
                check(response["status"] == 200 and "[DONE]" in response["raw"], response)
                self.idle(key=key, port=port)
                self.save("orphan-rule-traffic.json", self.events("acquire", upstream_cluster=self.cluster(port=port)))
            finally:
                for stream in streams:
                    stream.result(timeout=15)
                for name in hashes:
                    self.delete(self.service, name, port)
                self.delete(self.service, port=port)
            return "重启实测三条无效规则的告警；孤立规则先放行，补齐共享配置后即时限流"
        self.run_case("GW-启动孤立规则告警与补齐恢复", orphan)

    def http2_pool_case(self):
        def http2():
            self.config(self.service, limit=1)
            self.config(self.service, self.key, limit=2)
            body = self.out / "http2-request.json"
            body.write_text(json.dumps({"stream": True, "hold_seconds": 5}))
            command = ["nghttp", "-nv", "-m", "4", "-d", str(body),
                       "-H", ":authority: " + self.host, "-H", "authorization: Bearer " + self.key,
                       "-H", "content-type: application/json",
                       f"http://127.0.0.1:{self.gw[0][0]}/v1/chat/completions"]
            frames_path = self.out / "http2-frames.log"
            try:
                with frames_path.open("w") as log:
                    client = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
                    try:
                        eventually(lambda: self.leases() == 2 and self.leases(key="") == 1, 4)
                    finally:
                        try:
                            client.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            client.kill()
                            client.wait()
                            raise
                frames = frames_path.read_text()
                statuses = re.findall(r"recv \(stream_id=(\d+)\) :status: (\d+)", frames)
                check(client.returncode == 0 and frames.count("Connected") == 1, frames)
                check(len({stream for stream, _ in statuses}) == 4
                      and sorted(status for _, status in statuses) == ["200", "200", "200", "429"], statuses)
                self.idle()
                self.idle(key="")
            finally:
                self.config(self.service, enabled=False)
                self.config(self.service, self.key, limit=1)
            return "同一连接的四个 HTTP/2 流占两个独立槽和一个共享槽，第四个返回 429"
        self.run_case("GW-单连接HTTP2并发流", http2)

    def apply_domains(self, domains):
        self.domains = domains
        resource = next(item for item in self.manifest()["items"]
                        if item["kind"] == "EnvoyFilter" and item["metadata"]["name"] == "llm-token-stats-rate-limiter-e2e-plugin")
        self.k("apply", "-f", "-", data=resource)
        self.save("host-filter-resource-" + str(len(self.results)) + ".json",
                  json.loads(self.k("-n", self.ns, "get", "envoyfilter", "llm-token-stats-rate-limiter-e2e-plugin", "-o", "json")))
        # Envoy 1.21 does not expose ECDS configurations in /config_dump.
        # Callers wait for positive policy probes and zero-call bypass probes
        # on both replicas, which also rules out the ECDS Lua fallback.

    def domain_filter_cases(self):
        # All tested hosts already have a valid VirtualService route. A missing
        # acquire must be caused by the Wasm filter, never by a route miss.
        patterns = ["API.E2E.TEST.", "*.included.e2e.test"]

        def occupied(fn):
            self.config(self.service, self.key, 1)
            self.idle()
            lease = self.acquire(self.service, self.key, ttl=120000)["body"]["lease_id"]
            try:
                return fn()
            finally:
                self.release(lease)
                self.idle()

        def bypass_all_hosts():
            self.control(clear=True)
            for pod in range(2):
                if self.gateway(pod=pod, host="unmatched.test", key=self.key)["status"] != 200:
                    return False
            return not self.events("acquire")

        try:
            for domains, label in ((None, "省略列表"), ([], "空列表")):
                def baseline(domains=domains):
                    self.apply_domains(domains)
                    occupied(lambda: eventually(bypass_all_hosts, 30))
                    return "两个副本均转发请求且未调用 acquire"
                self.run_case("FILTER-" + label + "跳过限流", baseline)

            self.apply_domains(patterns)
            self.assert_limiter_active()

            def selected_hosts():
                self.control(clear=True)
                for pod in range(2):
                    for host in (self.host, "API.E2E.TEST:8080", "a.included.e2e.test", "a.b.included.e2e.test"):
                        check(self.gateway(pod=pod, host=host, key=self.key)["status"] == 429, host)
                events = self.events("acquire", api_key=self.key)
                check(len(events) == 8, events)
                for event in events:
                    check(set(event["request"]) == {"upstream_cluster", "api_key", "ttl_ms"}, event)
                    check(event["request"]["upstream_cluster"] == self.cluster(), event)
                self.save("host-filter-matched.json", events)
                return "精确Host、大小写和端口、单级和多级子域匹配，载荷不变，超限429"
            self.run_case("FILTER-匹配Host进入服务限流", lambda: occupied(selected_hosts))

            def bypass_hosts():
                self.control(clear=True)
                responses = []
                for pod in range(2):
                    for host in ("unmatched.test", "included.e2e.test", "badincluded.e2e.test"):
                        response = self.gateway(pod=pod, host=host, key=self.key)
                        check(response["status"] == 200 and response["body"].get("id") == "e2e-upstream", response)
                        responses.append({"pod": pod, "host": host, "status": response["status"]})
                control = request(self.fixture, "/control")["body"]
                check(not control["events"], control)
                self.save("host-filter-bypass.json", {"responses": responses, "proxy": control})
                return "额度占满时，未匹配Host和通配根域仍到达上游，acquire/renew/release均为0"
            self.run_case("FILTER-未命中零限流调用", lambda: occupied(lambda: eventually(bypass_hosts, 30)))

            def shared_pool():
                self.config(self.service, self.key, 1)
                self.control(clear=True)
                held = self.pool.submit(self.gateway, 0, self.host, self.key, {"stream": True, "hold_seconds": 3})
                try:
                    eventually(lambda: self.events("acquire", api_key=self.key))
                    check(self.gateway(pod=1, host="a.included.e2e.test", key=self.key)["status"] == 429,
                          "匹配域名没有共享Service端口额度")
                    check(held.result()["status"] == 200, "原流被中断")
                finally:
                    held.result(timeout=10)
                    self.idle()
                check(self.gateway(pod=1, host="a.included.e2e.test", key=self.key)["status"] == 200, "释放后未恢复")
                self.idle()
                self.save("host-filter-shared-quota.json", request(self.fixture, "/control")["body"])
                return "精确和通配Host跨副本共享额度，长请求续约并释放"
            self.run_case("FILTER-匹配域名共享额度", shared_pool)

            def invalid_patterns():
                self.apply_domains(["*."])
                def disabled():
                    self.control(clear=True)
                    for pod in range(2):
                        check(self.gateway(pod=pod, key=self.key)["status"] == 200, "非法 accepted_request_hosts阻断业务")
                    return not self.events("acquire")
                occupied(lambda: eventually(disabled, 30))
                self.save("host-filter-invalid.json", request(self.fixture, "/control")["body"])
                return "非法 accepted_request_hosts配置下额度已满仍放行，未发送acquire"
            self.run_case("FILTER-非法配置故障放行", invalid_patterns)
        finally:
            # Keep a nonempty filter enabled for the complete runtime/Redis/load
            # fault suite; normal traffic must traverse the matched-host branch.
            self.apply_domains(patterns)
            self.assert_limiter_active()
            self.config(self.service, self.key, 1)
            for i, pod in enumerate(self.pods):
                self.save("host-filter-" + pod + "-config.json", request(self.gw[i][2], "/config_dump")["body"])

    def failure_cases(self):
        for mode in ("503", "500", "invalid", "timeout", "empty", "null", "missing_allowed",
                     "unknown_denial", "internal_error", "invalid_config", "api_key_disabled", "config_not_found", "oversize"):
            def fault(mode=mode):
                self.idle()
                self.control(acquire=mode, clear=True)
                try:
                    response = self.gateway(key=self.key)
                    check(response["status"] == 200 and response["body"].get("id") == "e2e-upstream", response)
                    check(self.leases() == 0, "故障 acquire 不应创建租约")
                    self.save("fault-acquire-" + mode + ".json", {"response": response,
                              "proxy": request(self.fixture, "/control")["body"]})
                    return f"/acquire {mode} 时真实 WASM 放行，业务 HTTP 200"
                finally:
                    self.control(acquire="normal")
            self.run_case("FAULT-acquire-" + mode, fault)

        for mode in ("503", "invalid", "timeout"):
            def release_fault(mode=mode):
                self.idle()
                self.control(release=mode, clear=True)
                try:
                    response = self.gateway(key=self.key)
                    check(response["status"] == 200, response)
                    event = eventually(lambda: self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key))[-1]
                    lease = json.loads(event["body"])["lease_id"]
                    eventually(lambda: self.redis("EXISTS", "rl:conn:v2:lease:" + lease) == "0")
                    # Expired ZSET members are removed by the next acquire, not
                    # by Redis key expiry alone. Verify that production path.
                    recovered = self.acquire(self.service, self.key)["body"]
                    check(recovered.get("allowed") is True and recovered.get("current_count") == 1, recovered)
                    self.release(recovered["lease_id"])
                    self.idle()
                    return f"/release {mode} 时业务响应完整，TTL 到期后新 acquire 可回收旧槽位"
                finally:
                    self.control(release="normal")
            self.run_case("FAULT-release-" + mode, release_fault)

        for mode in ("503", "invalid", "missing"):
            def renew_fault(mode=mode):
                self.idle()
                self.control(renew=mode, clear=True)
                try:
                    future = self.pool.submit(self.gateway, 0, None, self.key, {"stream": True, "hold_seconds": 3})
                    event = eventually(lambda: self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key))[-1]
                    lease = json.loads(event["body"])["lease_id"]
                    eventually(lambda: self.events("renew", lease_id=lease))
                    response = future.result(timeout=10)
                    check(response["status"] == 200 and "[DONE]" in response["raw"], response)
                    check(self.redis("EXISTS", "rl:conn:v2:lease:" + lease) == "0", "失败续约的租约未过期")
                    recovered = self.acquire(self.service, self.key)["body"]
                    check(recovered.get("allowed") is True and recovered.get("current_count") == 1,
                          {"expired_lease": lease, "next_acquire": recovered})
                    self.release(recovered["lease_id"])
                    self.idle()
                    self.save("fault-renew-" + mode + ".json", {
                        "expired_lease": lease, "next_acquire": recovered,
                        "stream_status": response["status"], "stream_done": "[DONE]" in response["raw"],
                        "proxy": request(self.fixture, "/control")["body"]})
                    return f"/renew {mode} 持续失败，原 SSE 保持到 [DONE]；过期后新 acquire 清理旧成员并恢复"
                finally:
                    self.control(renew="normal")
            self.run_case("FAULT-renew-" + mode, renew_fault)

        self.redis_cases()

    def redis_cases(self):
        def counter_response():
            started = time.monotonic()
            try:
                direct = self.acquire(self.service, self.key)
            except (OSError, http.client.HTTPException) as exc:
                detail = {"error": type(exc).__name__, "message": str(exc),
                          "seconds": round(time.monotonic() - started, 3)}
                self.save("redis-outage-counter-service.json", detail)
                raise AssertionError(f"Redis 停机时 /acquire 未返回约定的 HTTP 503：{detail}") from exc
            elapsed = time.monotonic() - started
            self.save("redis-outage-counter-service.json", {"response": direct, "seconds": round(elapsed, 3)})
            check(direct["status"] == 503 and direct["body"].get("allowed") is False and
                  direct["body"].get("reason") == "redis_unavailable", direct)
            check(elapsed < 0.8, f"/acquire 耗时 {elapsed:.3f}s，必须小于 800ms")
            return {"status": 503, "reason": "redis_unavailable", "seconds": round(elapsed, 3)}

        def gateway_response():
            started = time.monotonic()
            response = self.gateway(key=self.key)
            elapsed = time.monotonic() - started
            events = self.events("acquire", upstream_cluster=self.cluster(), api_key=self.key)
            self.save("redis-outage-gateway.json", {"response": response,
                      "seconds": round(elapsed, 3), "acquire_events": events})
            check(response["status"] == 200 and response["body"].get("id") == "e2e-upstream", response)
            check(events and events[-1]["status"] == 503 and
                  json.loads(events[-1]["body"]).get("reason") == "redis_unavailable", events)
            return {"business_status": 200, "acquire_status": 503, "seconds": round(elapsed, 3)}

        try:
            self.idle()
            self.control(clear=True)
            self.k("-n", self.ns, "scale", "deployment/llm-token-stats-rate-limiter-e2e-redis", "--replicas=0")
            eventually(lambda: not json.loads(self.k("-n", self.ns, "get", "endpoints", "llm-token-stats-rate-limiter-e2e-redis", "-o", "json")).get("subsets"), 20)
            # Endpoint 会先于进程退出被摘除；已有 Redis 连接仍可能继续工作。
            eventually(lambda: not json.loads(self.k("-n", self.ns, "get", "pods", "-l", "app=llm-token-stats-rate-limiter-e2e-redis", "-o", "json"))["items"], 45)
            self.run_case("FAULT-Redis停机CounterService响应", counter_response)
            self.run_case("FAULT-Redis停机网关放行", gateway_response)

            def startup_without_redis():
                self.restart_counter()
                conn = http.client.HTTPConnection("127.0.0.1", self.cs, timeout=10)
                try:
                    conn.request("GET", "/wasm/rate-limiter-plugin.wasm")
                    response = conn.getresponse()
                    content = response.read()
                    expected = (Path(self.args.artifacts) / "rate-limiter-plugin.wasm").read_bytes()
                    check(response.status == 200 and content == expected, "Redis 停机时 Wasm 下载失败或内容不一致")
                finally:
                    conn.close()
                check(self.gateway(key=self.key)["status"] == 200, "重启 Counter Service 后业务未放行")
                return "Redis 停机时 Counter Service 可启动、Wasm 下载摘要一致，业务继续通过"
            self.run_case("FAULT-Redis不可用时冷启动下载服务", startup_without_redis)
        finally:
            self.k("-n", self.ns, "scale", "deployment/llm-token-stats-rate-limiter-e2e-redis", "--replicas=1")
            self.k("-n", self.ns, "rollout", "status", "deployment/llm-token-stats-rate-limiter-e2e-redis", "--timeout=90s", timeout=100)
            # 测试 Redis 使用临时数据，恢复后重新初始化以验证恢复路径。
            eventually(lambda: self.api("/conn-quota", {"service": self.service, "port": 8080, "api_key_hash": hashlib.sha256(b"").hexdigest(),
                "max_concurrent": 1, "enabled": False}, "PUT")["status"] == 200, 30)
            self.config(self.service, self.key)

        def recovery():
            check(self.gateway(key=self.key)["status"] == 200, "Redis 恢复后请求失败")
            self.idle()
            return "Redis 恢复后 acquire/release 正常，无遗留租约"
        self.run_case("FAULT-故障恢复", recovery)

    def loading_failure_cases(self):
        original = [item for item in self.manifest()["items"] if item["kind"] == "EnvoyFilter"]
        sequence = 0
        # During LDS/ECDS convergence the preceding healthy plugin can still
        # enforce its policy. Start from an explicit allow rule, not a missing rule.
        self.config(self.service, self.key, 100)
        check(self.gateway(key=self.key)["status"] == 200, "加载故障测试前的业务基线失败")
        self.idle()

        def apply_failure(mode):
            nonlocal sequence
            sequence += 1
            resources = json.loads(json.dumps(original))
            for resource in resources:
                plugin = resource["metadata"]["name"]
                for patch in resource["spec"]["configPatches"]:
                    value = patch["patch"]["value"]
                    name = f"{plugin}-fault-{sequence}"
                    if patch["applyTo"] == "HTTP_FILTER":
                        value["name"] = name
                    if patch["applyTo"] != "EXTENSION_CONFIG":
                        continue
                    value["name"] = name
                    cfg = value["typed_config"]["config"]
                    cfg["vm_config"]["vm_id"] = name
                    remote = cfg["vm_config"]["code"]["remote"]
                    if mode == "missing_cluster":
                        remote["http_uri"]["cluster"] = "llm-token-stats-rate-limiter-e2e-missing-wasm-cluster"
                        remote["sha256"] = hashlib.sha256(name.encode()).hexdigest()
                    elif mode in ("connection_refused", "dns_failure"):
                        cluster = name + "-download"
                        remote["http_uri"]["cluster"] = cluster
                        remote["sha256"] = hashlib.sha256(name.encode()).hexdigest()
                        address = "127.0.0.1" if mode == "connection_refused" else f"missing.{self.ns}.svc.cluster.local"
                        resource["spec"]["configPatches"].append({"applyTo": "CLUSTER", "match": {"context": "GATEWAY"},
                            "patch": {"operation": "ADD", "value": {"name": cluster, "type": "STRICT_DNS",
                                "connect_timeout": "0.1s", "load_assignment": {"cluster_name": cluster,
                                    "endpoints": [{"lb_endpoints": [{"endpoint": {"address": {"socket_address": {
                                        "address": address, "port_value": 1}}}}]}]}}}})
                    elif mode == "bad_sha":
                        remote["sha256"] = hashlib.sha256(name.encode()).hexdigest()
                    elif mode == "http_404":
                        remote["http_uri"]["uri"] += ".missing"
                        remote["sha256"] = hashlib.sha256(name.encode()).hexdigest()
                    elif mode in ("invalid_module", "http_timeout"):
                        path = "slow" if mode == "http_timeout" else "invalid"
                        remote["http_uri"].update({"uri": f"http://llm-token-stats-rate-limiter-e2e-fixture.{self.ns}.svc.cluster.local:8080/wasm/{path}.wasm",
                                                   "cluster": "llm-token-stats-rate-limiter-e2e-counter"})
                        remote["sha256"] = hashlib.sha256(b"not a wasm module").hexdigest()
                        if mode == "http_timeout":
                            remote["http_uri"]["timeout"] = "0.1s"
                    elif mode == "invalid_config":
                        cfg["configuration"]["value"] = "{"
                    elif mode == "missing_runtime":
                        cfg["vm_config"]["runtime"] = "envoy.wasm.runtime.missing"
                    else:
                        remote["http_uri"].update({"uri": f"http://llm-token-stats-rate-limiter-e2e-fixture.{self.ns}.svc.cluster.local:8080/wasm/fault.wasm",
                                                   "cluster": "llm-token-stats-rate-limiter-e2e-counter"})
                        remote["sha256"] = hashlib.sha256(Path(self.args.fault_wasm).read_bytes()).hexdigest()
                        cfg["configuration"]["value"] = mode
            self.k("apply", "-f", "-", data={"apiVersion": "v1", "kind": "List", "items": resources})
            return resources

        def assert_pass_through():
            for i in range(2):
                response = self.gateway(pod=i, key=self.key)
                check(response["status"] == 200 and response["body"].get("id") == "e2e-upstream", response)
            return True

        def logs():
            return "\n".join(self.k("-n", self.ns, "logs", pod, "--tail=300") for pod in self.pods)

        try:
            for mode in ("missing_cluster", "connection_refused", "dns_failure", "bad_sha", "http_404", "http_timeout",
                         "invalid_module", "invalid_config", "missing_runtime",
                         *(("fail_config", "trap_request", "trap_response") if self.args.fault_wasm else ())):
                def fault(mode=mode):
                    stop = threading.Event()
                    failures = []
                    def monitor():
                        while not stop.is_set():
                            for i in range(2):
                                try:
                                    status = self.gateway(pod=i, host="unmatched.test")["status"]
                                    if status != 200:
                                        failures.append({"pod": i, "status": status})
                                except Exception as exc:
                                    failures.append({"pod": i, "error": str(exc)})
                            stop.wait(0.05)
                    observing = self.pool.submit(monitor)
                    try:
                        resources = apply_failure(mode)
                        eventually(assert_pass_through, 30)
                        # Verify the trap was reached, not just the initial Lua fallback.
                        if mode in ("fail_config", "trap_request", "trap_response"):
                            marker = "failure fixture started: " + mode if mode == "fail_config" else "injecting " + mode
                            def injected():
                                assert_pass_through()
                                return marker in logs()
                            eventually(injected, 30)
                        else:
                            time.sleep(2)
                        assert_pass_through()
                        self.save("fault-load-" + mode + "-manifest.json", resources)
                        self.save("fault-load-" + mode + ".log", logs())
                        self.save("fault-load-" + mode + "-config.json", request(self.gw[0][2], "/config_dump")["body"])
                    finally:
                        stop.set()
                        observing.result(timeout=30)
                        self.save("fault-load-" + mode + "-traffic.json", failures)
                    check(not failures, failures[:10])
                    return "两个网关副本均透传到业务上游并返回 HTTP 200"
                self.run_case("FAULT-load-" + mode, fault)

            def cold_start():
                apply_failure("missing_cluster")
                self.k("-n", self.ns, "rollout", "restart", "deployment/llm-token-stats-rate-limiter-e2e-gateway")
                self.k("-n", self.ns, "rollout", "status", "deployment/llm-token-stats-rate-limiter-e2e-gateway", "--timeout=90s", timeout=100)
                pods = json.loads(self.k("-n", self.ns, "get", "pods", "-l", "app=llm-token-stats-rate-limiter-e2e-gateway", "-o", "json"))["items"]
                self.pods = sorted(p["metadata"]["name"] for p in pods if not p["metadata"].get("deletionTimestamp"))
                self.gw = [self.forward("pod/" + p, 8080, 15090, 15000) for p in self.pods]
                eventually(assert_pass_through, 30)
                return "冷启动时 Wasm 下载 Cluster 不存在，网关仍就绪并透传业务"
            self.run_case("FAULT-load-冷启动无下载源", cold_start)
        finally:
            self.k("apply", "-f", "-", data={"apiVersion": "v1", "kind": "List", "items": original})
            self.assert_limiter_active()
            self.config(self.service, self.key, 1)

    def evidence(self):
        self.save("resources.json", json.loads(self.k("-n", self.ns, "get",
                  "pods,deployments,services,envoyfilters,gateways,virtualservices", "-o", "json")))
        self.save("events.txt", self.k("-n", self.ns, "get", "events", "--sort-by=.lastTimestamp"))
        self.save("proxy-events.json", request(self.fixture, "/control")["body"])
        self.save("metrics.prom", self.metrics())
        for i, pod in enumerate(self.pods):
            self.save(pod + ".log", self.k("-n", self.ns, "logs", pod, "--tail=1000"))
            self.save(pod + "-config.json", request(self.gw[i][2], "/config_dump")["raw"])
            self.save(pod + "-stats.txt", request(self.gw[i][2], "/stats?filter=wasm|llm-token-stats-rate-limiter-e2e-counter")["raw"])
        self.save("counter-service.log", self.k("-n", self.ns, "logs", "deployment/llm-token-stats-rate-limiter-e2e-counter-service", "--tail=1000"))

    def finish(self):
        self.pool.shutdown(wait=True)
        for process, log in self.forwards:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            log.close()
        if self.created and not self.args.keep:
            namespaces = [self.ns, self.peer_ns] if self.peer_created else [self.ns]
            self.k("delete", "namespace", *namespaces, "--ignore-not-found=true", "--wait=true", "--timeout=180s", timeout=190)
            self.cleaned = True
        after = self.inventory()
        self.save("cluster-after.json", after)
        before_by_key = {(i["kind"], i["namespace"], i["name"]): i for i in self.baseline}
        after_by_key = {(i["kind"], i["namespace"], i["name"]): i for i in after}
        self.run_case("ENV-原有资源配置保持", lambda: check(before_by_key == after_by_key,
                       "原有 Deployment/EnvoyFilter/ConfigMap 与测试前不同") or
                       "原有 Deployment/EnvoyFilter/ConfigMap 配置与副本数一致")

    def report(self):
        passed = sum(item["status"] == "PASS" for item in self.results)
        failed = len(self.results) - passed
        lines = ["# 现有 Kubernetes 集群端到端测试报告", "",
                 f"- 集群：`{self.args.context}`",
                 f"- API Server：`{getattr(self, 'api_server', '未获取')}`",
                 f"- 测试命名空间：`{self.ns}`",
                 f"- 当前代码镜像：`{self.args.image}`",
                 f"- 结果：{passed} 通过，{failed} 失败", "",
                 "使用现有 Istio 控制面、两个隔离网关副本、真实 WASM、Counter Service 和 Redis。",
                 "业务上游为可控 HTTP/SSE fixture；Counter Service 前置透明故障代理用于注入异常。",
                 "测试 TTL=1500ms；测试环境不代表生产容量或长期稳定性验收。",
                 "", "| 用例 | 结果 | 证据 |", "| --- | --- | --- |"]
        for item in self.results:
            detail = str(item["detail"]).replace("|", "\\|").replace("\n", " ")
            lines.append(f"| {item['name']} | {item['status']} | {detail} |")
        lines += ["", "原始断言和异常见 `results.json`；清单见 `manifest.json`；",
                  "指标见 `metrics.prom`；两个网关配置转储和日志、Counter Service 日志一并保留。",
                  "测试命名空间" + ("已删除。" if self.cleaned else "保留。" if self.args.keep else "未确认清理完成，请检查集群。")]
        failures = [item for item in self.results if item["status"] == "FAIL"]
        if failures:
            lines += ["", "## 未通过项", ""]
            for item in failures:
                lines.append(f"- {item['name']}：{item['detail']}")
        if any(item["name"] == "FAULT-Redis停机CounterService响应" and item["status"] == "FAIL" for item in failures):
            lines += ["", "Redis 停机时 Counter Service 的实际响应或连接异常见 `redis-outage-counter-service.json`，",
                      "同一故障下网关放行的独立证据见 `redis-outage-gateway.json`。",
                      "入口 HTTP 服务的 WriteTimeout 为 5s，Redis 客户端使用默认网络超时和重试参数；",
                      "两者的时限配合值得检查，当前证据只能确认 HTTP 503 契约未达成。"]
        self.save("report.md", "\n".join(lines) + "\n")
        print(f"REPORT {self.out / 'report.md'}: {passed} PASS, {failed} FAIL", flush=True)
        return bool(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="kind-kind",
                        help="本地 Kubernetes context（默认 kind-kind，不读取 current-context）")
    parser.add_argument("--namespace", default="llm-token-stats-rate-limiter-e2e-" + time.strftime("%Y%m%d-%H%M%S"))
    parser.add_argument("--image", required=True)
    parser.add_argument("--artifacts", required=True, help="本次镜像对应的 WASM 目录")
    parser.add_argument("--output", default="dist/e2e/" + time.strftime("%Y%m%d-%H%M%S"))
    parser.add_argument("--keep", action="store_true", help="保留隔离测试资源供调试")
    parser.add_argument("--fault-wasm", help="可选：故意初始化失败或 trap 的测试 WASM，仅用于隔离测试")
    parser.add_argument("--management-only", action="store_true", help="仅运行管理API相关用例，保留实际Istio策略激活检查")
    parser.add_argument("--headers-only", action="store_true", help="仅验证API key头配置、策略拒绝及故障放行")
    parser.add_argument("--loading-only", action="store_true", help="仅运行插件加载故障与冷启动测试")
    args = parser.parse_args()
    if args.context != "kind-kind":
        parser.error("仅支持本地 kind-kind 集群")
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,55}[a-z0-9])?", args.namespace):
        parser.error("测试命名空间须为不超过 57 字符的 DNS 标签")
    if args.management_only and (args.headers_only or args.loading_only):
        parser.error("--management-only 不能组合其他筛选模式")
    suite = Suite(args)
    try:
        suite.setup()
        if args.management_only:
            suite.counter_cases()
        elif args.headers_only:
            suite.api_key_header_cases()
        elif not args.loading_only:
            suite.counter_cases()
            suite.gateway_cases()
            suite.api_key_header_cases()
            suite.domain_filter_cases()
            suite.failure_cases()
        if not args.headers_only and not args.management_only:
            suite.loading_failure_cases()
        suite.evidence()
    except Exception as exc:
        suite.run_case("ENV-执行异常", lambda: (_ for _ in ()).throw(exc))
        if suite.created:
            for resource in ("pods", "events"):
                try:
                    suite.save("failure-" + resource + ".txt", suite.k("-n", suite.ns, "get", resource, "-o", "wide"))
                except Exception:
                    pass
            for deployment in ("llm-token-stats-rate-limiter-e2e-gateway", "llm-token-stats-rate-limiter-e2e-counter-service", "llm-token-stats-rate-limiter-e2e-fixture"):
                try:
                    suite.save("failure-" + deployment + ".log", suite.k("-n", suite.ns, "logs",
                               "deployment/" + deployment, "--all-pods=true", "--tail=200"))
                except Exception:
                    pass
    finally:
        if hasattr(suite, "baseline"):
            try:
                suite.finish()
            except Exception as exc:
                suite.run_case("ENV-清理异常", lambda: (_ for _ in ()).throw(exc))
    return suite.report()


if __name__ == "__main__":
    sys.exit(main())
