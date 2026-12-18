from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
from pathlib import Path
import socket
import threading
import time


class Model(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/ready' and self.server.server_port == 8181:
            import os
            self.send_response(503 if os.path.exists('/tmp/unhealthy') else 200)
            self.end_headers()
            return
        if self.path != '/metrics':
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('content-type', 'text/plain; version=0.0.4')
        self.end_headers()
        load = 20 if socket.gethostname().endswith('-busy') else 0
        metrics = Path('/tmp/metrics.json')
        running, waiting, kv = json.loads(metrics.read_text()) if metrics.exists() else (load, 0, .1)
        for metric, value in [('num_requests_running', running), ('num_requests_waiting', waiting),
                              ('kv_cache_usage_perc', kv)]:
            name = 'vllm:' + metric
            self.wfile.write(f'# TYPE {name} gauge\n{name} {value}\n'.encode())

    def do_POST(self):
        received = self.rfile.read(int(self.headers.get('content-length', 0)))
        if self.path == '/authorize':
            who = json.loads(received).get('user_id')
            if who == 'slow':
                time.sleep(.5)
            decision = dict(allowed=True, reason='authorized', inference_tier=who or 'middle')
            if who == 'deny':
                decision = dict(allowed=False, reason='invalid_api_key')
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(decision).encode())
            return
        stream = self.headers.get('x-stream')
        if not stream and self.path.startswith('/v1/'):
            try:
                if json.loads(received).get('stream'):
                    stream = '4'
            except ValueError:
                pass
        self.send_response(int(self.headers.get('x-status', '200')))
        self.send_header('content-type', 'text/event-stream' if stream else 'application/json')
        self.send_header('x-model', socket.gethostname())
        self.send_header('x-sha', hashlib.sha256(received).hexdigest())
        if any(key.lower().startswith(('x-llm-d-', 'x-gateway-', 'x-inference-tier')) for key in self.headers):
            self.send_header('x-leaked', 'true')
        self.end_headers()
        payload = b'{"model":"test","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}'
        if stream:
            self.wfile.write(b'data: {"choices":[]}\n\n')
            self.wfile.flush()
            time.sleep(int(stream))
            payload = b'data: ' + payload + b'\n\ndata: [DONE]\n\n'
        self.wfile.write(payload)
probe = ThreadingHTTPServer(('0.0.0.0', 8181), Model)
threading.Thread(target=probe.serve_forever, daemon=True).start()
ThreadingHTTPServer(('0.0.0.0', 8000), Model).serve_forever()
