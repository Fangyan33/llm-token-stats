"""真实独立 Envoy 和三个 Wasm，回环 mock 认证、限流、picker 与模型。"""
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest

import standalone_discovery

import yaml

ROOT = Path(__file__).resolve().parents[1]
TIER = "x-inference-tier"
IDENTITY = "x-llm-d-inference-fairness-id"
KEY = "synthetic-key"
DIGEST = hashlib.sha256(KEY.encode()).hexdigest()
PATH = "/v1/chat/completions"
LIMITER_CLUSTER = "outbound|8080||deepseek.ai.svc.cluster.local"


class Mock(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.headers.get("transfer-encoding", "").lower() == "chunked":
            parts = []
            while size := int(self.rfile.readline().split(b";", 1)[0], 16):
                parts.append(self.rfile.read(size))
                self.rfile.readline()
            self.rfile.readline()
            body = b"".join(parts)
        else:
            body = self.rfile.read(int(self.headers.get("content-length", "0")))
        name = self.server.role
        self.server.events.append((name, self.path, self.headers, body))
        status, data = 200, b'{"allowed":true}'
        if name == "auth-service":
            status, data, delay = self.server.answer
            time.sleep(delay)
        elif name == "counter-service":
            data = getattr(self.server, "answers", {}).get(self.path, data)
        elif name == "models":
            data = body
        elif name == "epp-pick":
            status, data = 204, b""
        self.send_response(status)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class StandaloneAuth(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as stage:
            for name in ("auth-plugin.wasm", "gateway-observer-v1.wasm", "rate-limiter-plugin.wasm"):
                shutil.copyfile(ROOT / "dist" / name, Path(stage) / name)
            standalone_discovery.build(stage)
            cls.image = subprocess.check_output([
                "docker", "build", "-q", "-f", ROOT / "deploy/standalone/Dockerfile", stage
            ], text=True).strip()

    def start(self, broken=False, queue=True, invalid_pool=False, simulator=False, inject=False, observer_port=None, istio=False):
        self.events = []
        servers = {}
        for role in ("auth-service", "epp-pick", "models", "counter-service"):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
            server.events, server.role = self.events, role
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            servers[role] = server
        self.counter = servers["counter-service"]
        self.auth = servers["auth-service"]
        self.picker = servers["epp-pick"]
        auth_settings = f"auth.host=127.0.0.1,auth.port={self.auth.server_port}"
        if simulator:
            port = free_port()
            auth_settings = f"auth.port={port}"
            self.simulator = subprocess.Popen([ROOT / "dist/auth-simulator"], env=dict(os.environ, PORT=str(port)))
            self.addCleanup(self.simulator.wait, timeout=5)
            self.addCleanup(self.simulator.terminate)
        raw = subprocess.check_output([
            "helm", "template", "deepseek", ROOT / "helm/standalone-envoy", "-n", "ai",
            "--set", "auth.enabled=true,service_id=svc,provider_id=provider,provider_name=platform,"
            f"observer.inject_stream_usage_enabled={str(inject).lower()},"
            f"{auth_settings},routing.priority_queue.enabled={str(queue).lower()}"])
        files = next(d["data"] for d in yaml.safe_load_all(raw)
                     if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "deepseek")
        config = yaml.safe_load(files["envoy.yaml"])
        config.pop("admin")
        config["node"] = {"id": "fixture", "cluster": "deepseek"}
        resources = config["static_resources"]
        resources["listeners"] = resources["listeners"][:1]
        self.port = free_port()
        resources["listeners"][0]["address"]["socket_address"].update(
            address="127.0.0.1", port_value=self.port)
        resources["clusters"] = [c for c in resources["clusters"] if c["name"] != "epp"]
        for cluster in resources["clusters"]:
            role = cluster["name"]
            if role in ("models", "models-rr"):
                cluster["eds_cluster_config"]["eds_config"]["path_config_source"]["path"] = "/etc/llm-gateway/models.yaml"
                address = {"socket_address": {"address": "127.0.0.1", "port_value": servers["models"].server_port}}
                files["models.yaml"] = yaml.safe_dump({"version_info": "1", "resources": [{
                    "@type": "type.googleapis.com/envoy.config.endpoint.v3.ClusterLoadAssignment",
                    "cluster_name": "models", "endpoints": [{"lb_endpoints": [{"endpoint": {"address": address}}]}]}]})
                continue
            addr = cluster["load_assignment"]["endpoints"][0]["lb_endpoints"][0]
            if role != "auth-service":
                addr["endpoint"]["address"]["socket_address"].update(
                    address="127.0.0.1", port_value=servers[role].server_port if role in servers else free_port())
            if role == "observer" and observer_port:
                addr["endpoint"]["address"]["socket_address"]["port_value"] = observer_port
        image_args = [self.image]
        self.istio = istio
        if istio:
            # Use the Istio test proxy, which exposes cluster_name during request headers.
            image_args = ["--entrypoint", "/usr/local/bin/envoy", "istio/proxyv2:1.13.5"]
            for wasm in ("auth-plugin.wasm", "gateway-observer-v1.wasm", "rate-limiter-plugin.wasm"):
                image_args[:0] = ["-v", str(ROOT / "dist" / wasm) + ":/opt/wasm/" + wasm + ":ro"]
            hcm = resources["listeners"][0]["filter_chains"][0]["filters"][0]["typed_config"]
            hcm.pop("rds")
            hcm["route_config"] = {"name": "pool", "virtual_hosts": [{"name": "inference", "domains": ["*"],
                "routes": [{"name": "inference", "match": {"prefix": "/"}, "route": {"cluster": LIMITER_CLUSTER}}]}]}
            resources["clusters"] = [c for c in resources["clusters"] if c["name"] in ("auth-service", "observer", "counter-service")]
            resources["clusters"].append({"name": LIMITER_CLUSTER, "type": "STATIC", "connect_timeout": "1s",
                "load_assignment": {"cluster_name": LIMITER_CLUSTER, "endpoints": [{"lb_endpoints": [{"endpoint": {
                    "address": {"socket_address": {"address": "127.0.0.1", "port_value": servers["models"].server_port}}}}]}]}})
            filters = []
            for name in ("auth-wasm.yaml", "rate-limiter-wasm.yaml", "gateway-observer.yaml"):
                extension = yaml.safe_load(files[name])["resources"][0]
                plugin = extension["typed_config"]["config"]
                del plugin["vm_config"]["configuration"]
                if name == "auth-wasm.yaml":
                    plugin["configuration"]["value"].update(istio=True, priority_queue_enabled=False)
                filters.append({"name": extension["name"], "typed_config": extension["typed_config"]})
            hcm["http_filters"] = filters + [hcm["http_filters"][-1]]
        files["envoy.yaml"] = yaml.safe_dump(config)
        if invalid_pool:
            files["auth-wasm.yaml"] = files["auth-wasm.yaml"].replace("service_port: 8080", "service_port: 0")
        if broken:
            files["auth-wasm.yaml"] = files["auth-wasm.yaml"].replace("auth-plugin.wasm", "missing.wasm")
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        Path(temp.name).chmod(0o755)
        for name, data in files.items():
            (Path(temp.name) / name).write_text(data)
        cid = subprocess.check_output([
            "docker", "run", "-d", "-e", "GATEWAY_POD_NAME=deepseek-0",
            "-e", "GATEWAY_POD_NAMESPACE=ai", "--network=host",
            "-v", temp.name + ":/etc/llm-gateway:ro", *image_args,
            "-c", "/etc/llm-gateway/envoy.yaml", "--concurrency", "1", "-l", "warning"
        ], text=True).strip()
        self.addCleanup(subprocess.run, ["docker", "rm", "-f", cid], stdout=subprocess.DEVNULL)
        self.addCleanup(self.save_logs, cid)
        for attempt in range(900):
            if attempt == 15 and subprocess.check_output(["docker", "inspect", "-f", "{{.State.Running}}", cid]).strip() == b"false":
                self.fail("Envoy exited before listening")
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=.1).close()
                break
            except OSError:
                time.sleep(.1)
        else:
            self.fail("Envoy did not listen")
        time.sleep(.5)

    def save_logs(self, cid):
        logs = subprocess.check_output(["docker", "logs", cid], stderr=subprocess.STDOUT)
        (ROOT / "dist" / (self._testMethodName + ".log")).write_bytes(logs)
        self.assertNotIn(KEY.encode(), logs)

    def send(self, answer, expected, tier="middle", identity="anonymous", broken=False):
        self.events.clear()
        self.auth.answer = answer
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
        payload = b'{"model":"fixture"}'
        conn.request("POST", PATH + "?secret=hidden", payload, {
            "Host": "deepseek.ai.test", "authorization": "Bearer " + KEY, "x-sfe-user-id": "UserA",
            TIER: "low", IDENTITY: "spoofed"})
        res = conn.getresponse()
        body = res.read()
        conn.close()
        names = [e[0] for e in self.events]
        self.assertEqual(res.status, expected, names)
        if not broken:
            self.assertEqual(names.count("auth-service"), 1)
            role, path, headers, raw = self.events[0]
            self.assertEqual((role, path), ("auth-service", "/authorize"))
            self.assertNotIn("authorization", headers)
            self.assertEqual(json.loads(raw), dict(service="ai/deepseek",
                             api_key_hash=DIGEST, user_id="UserA", method="POST", path=PATH))
        else:
            self.assertNotIn("auth-service", names)
        if expected != 200:
            self.assertEqual(names, ["auth-service"])
            self.assertEqual(json.loads(body)["error"]["code"], json.loads(answer[1])["reason"])
            return
        self.assertEqual(body, payload)
        self.assertEqual(names.count("models"), 1)
        self.assertIn("counter-service", names)
        self.assertEqual(json.loads(self.events[names.index("counter-service")][3])["upstream_cluster"], LIMITER_CLUSTER)
        if self.istio:
            return
        picker = self.events[names.index("epp-pick")][2]
        self.assertEqual((picker.get_all(TIER), picker.get_all(IDENTITY)), ([tier], [identity]))
        self.assertNotIn("authorization", picker)
        model = self.events[names.index("models")][2]
        self.assertNotIn(TIER, model)
        self.assertNotIn(IDENTITY, model)
        self.assertEqual(model.get("authorization"), "Bearer " + KEY)

    def test_stream_usage_injection(self):
        self.start(inject=True)
        self.auth.answer = (200, b'{"allowed":true,"reason":"authorized","inference_tier":"high"}', 0)
        original = b'{"stream":true}'
        rewritten = b'{"stream":true,"stream_options":{"include_usage":true}}'
        padding = b" " * (512 * 1024 - len(original))
        for delay, body, expected in (
            (0, original, rewritten),
            (.1, original, rewritten),
            (.8, original, original),
            (0, original + padding, rewritten + padding),
            (0, original + padding + b" ", original + padding + b" "),
        ):
            with self.subTest(delay=delay, size=len(body)):
                self.events.clear()
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
                self.addCleanup(conn.close)
                conn.putrequest("POST", PATH, skip_host=True)
                conn.putheader("Host", "deepseek.ai.test")
                conn.putheader("Content-Type", "application/json")
                conn.putheader("Content-Length", str(len(body)))
                conn.endheaders()
                conn.send(body[:5])
                time.sleep(delay)
                conn.send(body[5:])
                res = conn.getresponse()
                self.assertEqual(res.status, 200)
                self.assertTrue(res.read() == expected, "unexpected upstream body")
                conn.close()
                picks = [e[3] for e in self.events if e[0] == "epp-pick"]
                self.assertTrue(picks == [expected], "EPP did not receive the forwarded body exactly once")

        # An originally chunked request must not trigger unbounded picker buffering.
        self.events.clear()
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        self.addCleanup(conn.close)
        conn.request("POST", PATH, iter([original]), {"Host": "deepseek.ai.test", "Content-Type": "application/json"},
                     encode_chunked=True)
        with conn.getresponse() as res:
            self.assertEqual(res.status, 200)
            self.assertTrue(res.read() == rewritten, "unexpected chunked upstream body")
        self.assertFalse(any(e[0] == "epp-pick" for e in self.events))

    def test_injection_picker_unavailable(self):
        self.start(inject=True)
        self.auth.answer = (200, b'{"allowed":true,"reason":"authorized"}', 0)
        self.picker.shutdown()
        self.picker.server_close()
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        self.addCleanup(conn.close)
        conn.request("POST", PATH, b'{"stream":true}',
                     {"Host": "deepseek.ai.test", "Content-Type": "application/json"})
        with conn.getresponse() as res:
            self.assertEqual(res.status, 200)
            self.assertTrue(json.loads(res.read())["stream_options"]["include_usage"])
        self.assertEqual(sum(e[0] == "models" for e in self.events), 1)

    def test_auth_simulator(self):
        self.start(simulator=True)
        for key, expected, tier in [(None, 401, None), ("unknown", 403, None),
                                    ("key-high", 200, "high"), ("key-high-b", 200, "high"), ("key-middle", 200, "middle"),
                                    ("key-low", 200, "low"), (None, 200, "middle")]:
            if not key and expected == 200:
                self.simulator.terminate()
                self.simulator.wait(timeout=5)
            self.events.clear()
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
            conn.request("POST", PATH, b"{}", {"x-sfe-api-key": key} if key else {})
            response = conn.getresponse()
            response.read()
            conn.close()
            self.assertEqual(response.status, expected)
            if expected != 200:
                self.assertFalse(self.events)
                continue
            picker, = [event[2] for event in self.events if event[0] == "epp-pick"]
            self.assertEqual(picker.get(TIER), tier)
            self.assertTrue(any(event[0] == "models" for event in self.events))

    def test_observed_identity(self):
        self.check_observed_identity(False)

    def test_observed_istio_cluster_identity(self):
        self.check_observed_identity(True)

    def check_observed_identity(self, istio):
        import grpc
        import importlib.util
        import queue
        import sys
        from concurrent.futures import ThreadPoolExecutor

        with tempfile.TemporaryDirectory() as out:
            subprocess.run([sys.executable, "-m", "grpc_tools.protoc", "-I", ROOT / "api/observation/v1",
                            "--python_out=" + out, "observation.proto"], check=True)
            spec = importlib.util.spec_from_file_location("observation_pb2", Path(out) / "observation_pb2.py")
            pb = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(pb)
        received = queue.Queue()

        def observe(stream, context):
            for batch in stream:
                for frame in batch.frames:
                    if frame.frame.HasField("start"):
                        start = frame.frame.start
                        received.put((start.upstream_cluster, start.pool_service_id, start.pool_provider_id,
                                      start.pool_provider_name, start.auth_customer_id, start.auth_customer_name))
                yield pb.ObservationAckBatch(accepted_batch_seq=batch.batch_seq)

        server = grpc.server(ThreadPoolExecutor(max_workers=8))
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("metering.v1.ObservationService", {
            "ReportRejection": grpc.unary_unary_rpc_method_handler(
                lambda event, ctx: received.put(event) or pb.RejectionAck(),
                request_deserializer=pb.Rejection.FromString, response_serializer=pb.RejectionAck.SerializeToString),
            "Observe": grpc.stream_stream_rpc_method_handler(observe, request_deserializer=pb.ObservationBatch.FromString,
                                                              response_serializer=pb.ObservationAckBatch.SerializeToString)
        }),))
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        self.addCleanup(server.stop, 0)
        self.start(observer_port=port, istio=istio)
        pool = ("", "", "") if istio else ("svc", "provider", "platform")
        for customer in ({"customer_id": "c1", "customer_name": "客户"}, {}):
            answer = dict(allowed=True, reason="authorized", inference_tier="high", **customer)
            self.send((200, json.dumps(answer).encode(), 0), 200, "high", DIGEST)
            self.assertEqual(received.get(timeout=5), (LIMITER_CLUSTER, *pool,
                             customer.get("customer_id", ""), customer.get("customer_name", "")))

        for stage, reason, code in (("auth", "missing_api_key", 401), ("auth", "service_not_allowed", 403),
                                    ("token_quota", "missing_user_id", 400), ("token_quota", "quota_exhausted", 429),
                                    ("concurrency", "limit_exceeded", 429)):
            with self.subTest(stage=stage, reason=reason):
                self.events.clear()
                self.auth.answer = (200, json.dumps(dict(allowed=stage != "auth",
                    reason=reason if stage == "auth" else "authorized")).encode(), 0)
                self.counter.answers = {}
                if stage == "token_quota":
                    self.counter.answers["/token-quotas/check"] = json.dumps(dict(
                        decision=reason, retry_after_seconds=3 if code == 429 else 0)).encode()
                if stage == "concurrency":
                    self.counter.answers["/acquire"] = b'{"allowed":false,"reason":"limit_exceeded"}'
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
                conn.request("POST", PATH + "?secret=hidden", b"private-body", {
                    "Host": "deepseek.ai.test", "authorization": "Bearer " + KEY, "x-sfe-user-id": "UserA"})
                with conn.getresponse() as res:
                    self.assertEqual(res.status, code)
                    if reason == "quota_exhausted":
                        self.assertEqual(res.getheader("retry-after"), "3")
                    res.read()
                conn.close()
                self.assertFalse(any(e[0] == "models" for e in self.events))
                event = received.get(timeout=3)
                self.assertEqual(event.http_status, code)
                self.assertEqual(event.authority, "deepseek.ai.test")
                self.assertEqual(event.upstream_cluster, LIMITER_CLUSTER)
                self.assertFalse(any(x in event.SerializeToString() for x in
                                     (KEY.encode(), b"UserA", b"hidden", b"private-body", PATH.encode(), b"POST", reason.encode())))
        # Calls outlive the local reply. Exercise more than one worker budget.
        for _ in range(35):
            self.send((200, b'{"allowed":false,"reason":"invalid_api_key"}', 0), 401)
            self.assertEqual(received.get(timeout=3).http_status, 401)
        with self.assertRaises(queue.Empty):
            received.get(timeout=.3)

    def test_auth_contract(self):
        self.start()
        for reason in ("missing_api_key", "invalid_api_key", "missing_user_id",
                       "user_not_allowed", "service_not_allowed"):
            deny = json.dumps(dict(allowed=False, reason=reason)).encode()
            self.send((200, deny, 0), 401 if reason.endswith("api_key") else 403)
        for tier in ("high", "middle", "low", "HIGH", "unknown", None):
            decision = dict(allowed=True, reason="authorized")
            if tier:
                decision["inference_tier"] = tier
            self.send((200, json.dumps(decision).encode(), 0), 200,
                      tier if tier in ("high", "low") else "middle", DIGEST)
        for reply in [(403, deny, 0), (200, b'{"allowed":true,"reason":"excluded_path"}', 0),
                      (200, b'{"allowed":false,"allowed":false,"reason":"invalid_api_key"}', 0),
                      (200, b'{"allowed":false,"reason":"internal_error"}', 0), (200, deny, .4)]:
            self.send(reply, 200)
        self.auth.shutdown()
        self.auth.server_close()
        self.send(None, 200, broken=True)

    def test_auth_invalid_pool(self):
        self.start(invalid_pool=True)
        self.send(None, 200, broken=True)

    def test_auth_without_queue(self):
        self.start(queue=False)
        deny = b'{"allowed":false,"reason":"missing_api_key"}'
        allow = b'{"allowed":true,"reason":"authorized","inference_tier":"high"}'
        for key, status, answer in [(None, 401, deny), ("bad,key", 401, deny),
                                    (None, 200, b'{"allowed":true,"reason":"excluded_path"}'),
                                    (KEY, 200, allow)]:
            self.events.clear()
            self.auth.answer = (200, answer, .05)
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
            conn.putrequest("POST", "/Any//Path?query", skip_host=True)
            conn.putheader("Host", "deepseek.ai.test")
            conn.putheader("Content-Length", "6")
            if key is not None:
                conn.putheader("x-sfe-api-key", key)
            conn.endheaders(b"abc")
            time.sleep(.02)
            conn.send(b"def")
            res = conn.getresponse()
            body = res.read()
            conn.close()
            self.assertEqual(res.status, status)
            names = [e[0] for e in self.events]
            self.assertEqual(names[0], "auth-service")
            request = json.loads(self.events[0][3])
            expected = dict(service="ai/deepseek", method="POST", path="/Any//Path")
            if key == KEY:
                expected["api_key_hash"] = DIGEST
            self.assertEqual(request, expected)
            if status == 401:
                self.assertEqual(names, ["auth-service"])
            else:
                self.assertEqual(body, b"abcdef")
                self.assertNotIn("epp-pick", names)
                model = self.events[names.index("models")][2]
                self.assertNotIn(TIER, model)
                self.assertNotIn(IDENTITY, model)

    def test_auth_missing_wasm(self):
        self.start(broken=True)
        self.send(None, 200, broken=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
