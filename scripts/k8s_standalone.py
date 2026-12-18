"""Exercise a packaged standalone gateway in a fresh namespace on kind-kind."""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import re
import subprocess
import time
import uuid

import k8s_integration
import package_distribution as bundle
import standalone_envoy

FIXTURE = '''
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib, json, socket, time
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
        for metric, value in [('num_requests_running', load), ('num_requests_waiting', 0),
                              ('kv_cache_usage_perc', 0.1)]:
            name = 'vllm:' + metric
            self.wfile.write(f'# TYPE {name} gauge\\n{name} {value}\\n'.encode())

    def do_POST(self):
        received = self.rfile.read(int(self.headers.get('content-length', 0)))
        stream = self.headers.get('x-stream')
        self.send_response(int(self.headers.get('x-status', '200')))
        self.send_header('content-type', 'text/event-stream' if stream else 'application/json')
        self.send_header('x-model', socket.gethostname())
        self.send_header('x-sha', hashlib.sha256(received).hexdigest())
        if any(key.lower().startswith(('x-llm-d-', 'x-gateway-', 'x-inference-tier')) for key in self.headers):
            self.send_header('x-leaked', 'true')
        self.end_headers()
        payload = b'{"model":"test","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}'
        if stream:
            self.wfile.write(b'data: {"choices":[]}\\n\\n')
            self.wfile.flush()
            time.sleep(int(stream))
            payload = b'data: ' + payload + b'\\n\\ndata: [DONE]\\n\\n'
        self.wfile.write(payload)
import threading
probe = ThreadingHTTPServer(('0.0.0.0', 8181), Model)
threading.Thread(target=probe.serve_forever, daemon=True).start()
ThreadingHTTPServer(('0.0.0.0', 8000), Model).serve_forever()
'''


def check(value, message):
    if not value:
        raise RuntimeError(message)


def wait(probe, seconds=90):
    deadline = time.monotonic() + seconds
    while not probe():
        if time.monotonic() >= deadline:
            raise RuntimeError('等待超时 ' + str(probe))
        time.sleep(1)


class Suite:
    def __init__(self, package, helm_observer=None):
        self.package = package
        manifest = json.loads((package / 'manifest.json').read_text())
        check(manifest.get('deploy_mode') == 'envoy', '需要独立 Envoy 包')
        self.images = manifest['images']
        self.helm_observer = helm_observer
        if helm_observer:
            self.images['observer'] = helm_observer
        self.epp = not helm_observer and 'epp' in self.images
        self.ns = 'metering-wasm-envoy-' + uuid.uuid4().hex[:8]
        self.out = bundle.ROOT / 'dist/e2e' / self.ns
        self.out.mkdir(parents=True)
        self.forwards = []
        self.pool_prefix = 'llm-token-stats-pool-'
        self.app = self.pool_prefix + 'a'
        self.model = 'llm-token-stats-model'

    def k(self, *args, data=None):
        return subprocess.run(['kubectl', '--context', 'kind-kind', '-n', self.ns, *args],
                              input=data, stdout=subprocess.PIPE, check=True, text=True, timeout=240).stdout

    def apply(self, resources):
        self.k('apply', '-f', '-', data=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': resources}))

    def forward(self, pod, port):
        p = subprocess.Popen(['kubectl', '--context', 'kind-kind', '-n', self.ns,
                              'port-forward', 'pod/' + pod, '--address=127.0.0.1', ':' + str(port)],
                             stdout=subprocess.PIPE, text=True)
        self.forwards.append(p)
        line = p.stdout.readline()
        match = re.search(r'127.0.0.1:(\d+)', line)
        check(match, 'port-forward ' + line)
        return int(match[1])

    def helm(self, *args, values=None):
        subprocess.run(['helm', '--kube-context', 'kind-kind', '-n', self.ns, *args,
                        *(['-f', '-'] if values else [])], check=True, timeout=180,
                       text=True, input=json.dumps(values) if values else None)

    def install_pool(self, suffix, environment='dev'):
        def image(key):
            repository, tag = self.images[key].rsplit(':', 1)
            return {'repository': repository, 'tag': tag}

        self.helm('upgrade', '--install', self.pool_prefix + suffix, 'helm/standalone-envoy',
                  values={'image': image('gateway'), 'counter_service': {'image': image('counter-service')},
                          'observer': {'image': image('observer'), 'config': {
                              'deployment_environment': environment, 'doris_batch': {'flush_interval_ms': 1000}}},
                          'upstream': {'members': {'pods': [
                              {'selector': {'inference-pool': suffix}, 'port': 8000}]}}})

    def deploy(self):
        args = bundle.parser().parse_args(['--mode', 'envoy', '--namespace', self.ns])
        args.enable_epp = self.epp
        configs = bundle.configurations(args)
        observer = configs[0]['data']
        cfg = json.loads(observer['observer.json'])
        cfg['observer']['doris_batch']['flush_interval_ms'] = 1000
        observer['observer.json'] = json.dumps(cfg)
        if self.helm_observer:
            configs = [x for x in configs if x['metadata']['name'] == 'llm-token-stats-doris-migrations']
            self.helm('install', 'common', 'helm/standalone-common', values={
                'redis': {'password': 'isolated-test'},
                'doris': {'dsn': 'root@tcp(llm-token-stats-doris:9030)/metering?interpolateParams=true'}})
        self.apply(configs + [x for x in k8s_integration.infrastructure(self.ns)['items']
                              if x['metadata']['name'] == 'llm-token-stats-doris'])
        # The first BE heartbeat can precede disk registration by a minute.
        init = bundle.initialization(args, self.images)
        redis = (self.package / '00_nstruction/11-redis.yaml').read_text()
        self.k('create', 'secret', 'generic', 'rate-limiter-redis-secret',
               '--from-literal=redis-password=isolated-test')
        self.k('apply', '-f', '-', data=re.sub(r'(?m)^  namespace: .*$', '  namespace: ' + self.ns, redis))
        for suffix in ('a', 'b'):
            if self.helm_observer:
                self.install_pool(suffix)
                self.add_model(suffix, {'inference-pool': suffix})
                continue
            args.pool_name = suffix
            _, labels = standalone_envoy.pool_settings(args)
            self.apply(standalone_envoy.resources(args, self.images, bundle.applications(args, self.images)[0],
                                                 dict(bundle.gateway_configuration(args), enabled=True), labels))
            self.add_model(suffix, labels)
        for suffix in ('a', 'b'):
            self.k('rollout', 'status', 'sts/' + self.pool_prefix + suffix, '--timeout=200s')
            if self.epp:
                self.k('rollout', 'status', 'deployment/' + self.pool_prefix + suffix + '-epp', '--timeout=120s')
        self.k('rollout', 'status', 'deployment/llm-token-stats-doris', '--timeout=180s')

        def disks_ready():
            rows = self.sql('SHOW BACKENDS').splitlines()
            # Until the first disk report Doris can expose a 1-byte placeholder.
            for row in rows:
                cols = row.split('\t')
                if len(cols) <= 15 or cols[9] != 'true':
                    continue
                capacity = cols[14].split()
                if (len(capacity) == 2 and capacity[1] in ('MB', 'GB', 'TB', 'PB')
                        and float(capacity[0]) > 0):
                    return True
            return False

        wait(disks_ready, 180)
        self.apply(init)
        self.k('wait', '--for=condition=complete', 'job/llm-token-stats-doris-init', '--timeout=210s')

    def add_model(self, suffix, labels, port=8000):
        model = bundle.resource('Pod', self.model + '-' + suffix, self.ns, spec={'containers': [{
            'name': 'model', 'image': 'python:3.10-slim', 'imagePullPolicy': 'Never',
            'command': ['python3', '-c', FIXTURE.replace('8000', str(port))]}]})
        if suffix == 'busy':
            model['spec']['containers'][0]['readinessProbe'] = {
                'exec': {'command': ['sh', '-c', 'test ! -e /tmp/unready']},
                'periodSeconds': 2, 'failureThreshold': 1}
        model['metadata']['labels'] = labels
        self.apply([model])

    def sql(self, sql):
        return self.k('exec', 'deployment/llm-token-stats-doris', '--',
                      'mysql', '-uroot', '-P9030', '-h127.0.0.1', '-N', '-e', sql).strip()

    def cases(self):
        a, other, b = [self.forward(self.pool_prefix + pod, 8080) for pod in ('a-0', 'a-1', 'b-0')]
        cs = self.forward(self.app + '-0', 8081)

        def call(port, path='/v1/chat/completions', payload=None, **headers):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=60)
            body = payload if isinstance(payload, str) else json.dumps(payload or {'model': 'test', 'messages': [{'role': 'user', 'content': 'hi'}]})
            method = 'PUT' if port == cs and path in ('/conn-quota', '/token-quota') else 'POST'
            conn.request(method, path, body,
                         {'Host': 'test.local', 'content-type': 'application/json',
                          'x-sfe-api-key': 'synthetic', 'x-sfe-user-id': 'test', **headers})
            resp = conn.getresponse()
            if self.epp and resp.getheader('x-model'):
                check(not resp.getheader('x-leaked'), '模型收到了内部调度头')
                check(resp.getheader('x-sha') == hashlib.sha256(body.encode()).hexdigest(), '正文发生变化')
            if 'x-stream' in headers:
                return resp
            result = resp.status, resp.getheader('x-model'), resp.read()
            conn.close()
            return result

        def hits(port, suffix):
            return call(port)[:2] == (200, self.model + '-' + suffix)

        for port, suffix in [(a, 'a'), (other, 'a'), (b, 'b')]:
            wait(lambda: hits(port, suffix))
        check(call(a, **{'x-status': '503'})[:2] == (503, self.model + '-a'), '上游错误未透传')
        print('--- PASS: TestStandaloneForward')
        if not self.helm_observer:
            self.discovery_cases(b, call)

        if self.epp:
            self.epp_cases(a, other, call)
        service = self.ns + '/' + self.app
        identity = {'service': service, 'api_key_hash': hashlib.sha256(b'pool-charge').hexdigest()}
        rule = dict(identity, enabled=True, periods=[{'max_tokens': 5}])
        check(call(cs, '/token-quota', rule)[0] == 200, '入口扣费规则写入失败')
        headers = {'x-sfe-api-key': 'pool-charge'}
        check(call(a, **headers)[0] == 200, '首个请求未放行')

        def charged():
            status, _, data = call(cs, '/token-quota/usage', dict(identity, user_id='test'))
            return status == 200 and json.loads(data).get('used_tokens') == 5

        wait(charged)
        check(call(other, **headers)[0] == 429 and call(b, **headers)[0] == 200,
              '入口扣费未跨副本生效或影响了其他池')
        print('--- PASS: TestStandalonePoolCharge')
        quota = {'service': service, 'port': 8080, 'enabled': True, 'max_concurrent': 1,
                 'api_key_hash': hashlib.sha256(b'').hexdigest()}
        check(call(cs, '/conn-quota', quota)[0] == 200, '并发规则写入失败')
        stream = call(a, **{'x-stream': '12'})
        check(stream.status == 200 and stream.readline().startswith(b'data:'), 'SSE 未开始')
        check(call(other)[0] == 429 and hits(b, 'b'), '共享并发或跨池隔离失败')
        self.k('label', 'pod', self.model + '-a', 'inference-pool-')
        check(stream.read().endswith(b'[DONE]\n\n'), '摘除中 SSE 被截断')
        wait(lambda: call(other)[0] == 503)
        self.k('label', 'pod', self.model + '-a', 'inference-pool=a')
        wait(lambda: hits(other, 'a'))
        print('--- PASS: TestStandaloneQuotaAndDrain')
        tokens = {'service': service, 'enabled': True, 'periods': [{'max_tokens': 0}],
                  'api_key_hash': hashlib.sha256(b'synthetic').hexdigest()}
        check(call(cs, '/token-quota', tokens)[0] == 200, 'Token 规则写入失败')
        check(call(a)[0] == 429 and hits(b, 'b'), 'Token 限流失败')
        print('--- PASS: TestStandaloneTokenQuota')
        query = ("SELECT COUNT(DISTINCT gateway_instance_id) FROM metering.events_raw "
                 "WHERE event_type='usage_observed' AND input_tokens=2 AND output_tokens=3")
        wait(lambda: self.sql(query) == '3')
        print('--- PASS: TestStandaloneDoris')
        if self.helm_observer:
            self.helm_cases(a, hits)
            return
        for fault in ('missing', 'invalid'):
            args = bundle.parser().parse_args(['--mode', 'envoy', '--namespace', self.ns,
                                               '--pool-name', fault, '--replicas', '1',
                                               '--model-label', 'inference-pool=b'])
            name, labels = standalone_envoy.pool_settings(args)
            items = standalone_envoy.resources(args, self.images, bundle.applications(args, self.images)[0],
                                               dict(bundle.gateway_configuration(args), enabled=True), labels)
            files = items[1]['data']
            for key in ('gateway-observer.yaml', 'rate-limiter-wasm.yaml'):
                target = '/opt/wasm/missing.wasm' if fault == 'missing' else '/etc/llm-gateway/envoy.yaml'
                files[key] = re.sub(r'/opt/wasm/[a-z0-9-]+[.]wasm', target, files[key])
            self.apply(items)
            self.k('rollout', 'status', 'sts/' + name, '--timeout=120s')
            faulty = self.forward(name + '-0', 8080)
            wait(lambda: hits(faulty, 'b'))
            log = self.k('logs', name + '-0', '-c', 'envoy')
            (self.out / (fault + '.log')).write_text(log)
            check(log.count('Filesystem config update rejected') >= 2, '未验证两个 ECDS 加载故障')
            print('--- PASS: TestStandaloneWasm' + fault.title())
        self.k('scale', 'deployment/rate-limiter-redis', '--replicas=0')
        self.k('wait', '--for=delete', 'pod', '-l', 'app=rate-limiter-redis', '--timeout=60s')
        wait(lambda: hits(a, 'a'))
        print('--- PASS: TestStandaloneRedisFailure')

    def helm_cases(self, a, hits):
        def uid(suffix):
            return self.k('get', 'pod', self.pool_prefix + suffix + '-0', '-o', 'jsonpath={.metadata.uid}')

        before = uid('a'), uid('b')
        self.install_pool('b', 'stg')
        self.k('rollout', 'status', 'sts/' + self.pool_prefix + 'b', '--timeout=160s')
        check(uid('a') == before[0] and uid('b') != before[1], 'Observer 配置滚动范围错误')
        b = self.forward(self.pool_prefix + 'b-0', 8080)
        wait(lambda: hits(b, 'b'))
        print('--- PASS: TestHelmObserverIsolation')
        for service in ('rate-limiter-redis', 'llm-token-stats-doris'):
            self.k('scale', 'deployment/' + service, '--replicas=0')
            self.k('wait', '--for=delete', 'pod', '-l', 'app=' + service, '--timeout=90s')
            wait(lambda: not self.k('get', 'endpoints', service, '-o', 'jsonpath={.subsets[*].addresses[*].ip}'))
            check(hits(a, 'a') and hits(b, 'b'), service + ' 故障未放行')
        self.helm('uninstall', self.app, '--wait')
        self.k('get', 'sa/llm-token-stats-discovery', 'secret/llm-token-stats-common-credentials',
               'configmap/llm-token-stats-common')
        check(hits(b, 'b'), '卸载 A 影响 B')
        print('--- PASS: TestHelmSharedDependencies')

    def discovery_cases(self, port, call):
        pool = self.pool_prefix + 'b'
        cm = pool + '-upstreams'
        original = json.loads(self.k('get', 'cm', cm, '-o', 'json'))['data']['upstreams.yaml']
        pod = self.model + '-alternate'
        self.add_model('alternate', {'fixture': 'alternate'}, 8123)
        self.apply([bundle.resource('Service', pod, self.ns, spec={
            'selector': {'fixture': 'alternate'}, 'ports': [{'port': 9123, 'targetPort': 8123}]})])
        self.k('wait', '--for=condition=Ready', 'pod/' + pod, '--timeout=60s')
        ip = self.k('get', 'pod', pod, '-o', 'jsonpath={.status.podIP}')

        def update(raw):
            self.k('patch', 'cm', cm, '--type=merge', '-p', json.dumps({'data': {'upstreams.yaml': raw}}))

        def hit():
            return call(port)[:2] == (200, pod)

        def state():
            obj = json.loads(self.k('get', 'pod', pool + '-0', '-o', 'json'))
            return obj['metadata']['uid'], [c['restartCount'] for c in obj['status']['containerStatuses']]

        before = state()
        dns = f'{pod}.{self.ns}.svc.cluster.local.:9123'
        update(f'pods: [{{name: {self.model}-b, port: 8000}}]\nexternal: [{dns}]')
        seen = set()

        def mixed():
            status, model, _ = call(port, '/native')
            if status == 200:
                seen.add(model)
            return seen == {pod, self.model + '-b'}

        wait(mixed)
        update(f'external: [{dns}]')
        wait(lambda: all(hit() for _ in range(4)))
        print('--- PASS: TestStandaloneMixedUpstreams')
        update('external: []')
        wait(lambda: call(port)[0] == 503)
        update(f'pods: [{{name: {pod}, port: 8123}}]')
        wait(hit)
        checked = f"""external:
  - host: {ip}
    port: 8123
    health_check:
      enabled: true
      type: http
      port: 8181
      path: /ready
      interval: 1s
      timeout: 500ms
      healthy_threshold: 2
      unhealthy_threshold: 3
"""
        # The TCP member has a listening business port but a closed probe port.
        other = f"""pods:
  - name: {self.model}-b
    port: 8000
    health_check:
      type: tcp
      port: 8182
      interval: 500ms
      healthy_threshold: 1
"""
        update(other + checked)
        wait(lambda: all(hit() for _ in range(4)))
        self.k('exec', pod, '--', 'touch', '/tmp/unhealthy')
        wait(lambda: call(port)[0] == 503)
        update(other.replace('8182', '8181') + checked)
        wait(lambda: call(port)[:2] == (200, self.model + '-b'))
        update(checked.replace('enabled: true', 'enabled: false'))
        wait(hit)
        update(checked)
        wait(lambda: call(port)[0] == 503)
        self.k('exec', pod, '--', 'rm', '/tmp/unhealthy')
        wait(hit)
        print('--- PASS: TestStandalonePerEndpointProbes')
        update('pods: [')
        wait(lambda: 'invalid upstreams.yaml' in self.k('logs', pool + '-0', '-c', 'discovery'))
        check(hit(), '非法配置丢失已有成员')
        self.k('exec', pod, '--', 'touch', '/tmp/unhealthy')
        wait(lambda: call(port)[0] == 503)
        self.k('exec', pod, '--', 'rm', '/tmp/unhealthy')
        wait(hit)
        print('--- PASS: TestStandaloneHealthRecovery')
        stream = call(port, **{'x-stream': '10'})
        check(stream.readline().startswith(b'data:'), 'EDS SSE 未开始')
        update('pods: []\nexternal: []')
        wait(lambda: call(port)[0] == 503, 7)
        check(stream.read().endswith(b'[DONE]\n\n'), 'EDS 摘除中断 SSE')
        update(f'external: [{ip}:8123]')
        wait(hit)
        self.k('delete', 'cm', cm)
        wait(lambda: self.k('logs', pool + '-0', '-c', 'discovery').count('invalid upstreams.yaml') >= 2)
        check(hit(), 'ConfigMap 误删导致已有成员丢失')
        self.apply([bundle.resource('ConfigMap', cm, self.ns, data={'upstreams.yaml': original})])
        wait(lambda: call(port)[:2] == (200, self.model + '-b'))
        check(state() == before, 'EDS 更新导致网关重启')
        print('--- PASS: TestStandaloneEDSHotUpdate')

    def epp_cases(self, a, other, call):
        deploy = 'deployment/' + self.app + '-epp'
        check(self.k('get', deploy, '-o', 'jsonpath={.status.readyReplicas}') == '1', '池内应有一个 EPP')
        busy = self.model + '-busy'
        normal = self.model + '-a'
        label = 'llm-d.ai/context-length-range'
        self.add_model('busy', {'inference-pool': 'a', label: '0-128'})
        self.k('label', 'pod', normal, label + '=129-65536')
        self.k('wait', '--for=condition=Ready', 'pod/' + busy, '--timeout=60s')
        busy_ip = self.k('get', 'pod', busy, '-o', 'jsonpath={.status.podIP}')
        fake = {'x-gateway-destination-endpoint': busy_ip + ':8000',
                'x-llm-d-pin-host-port': busy_ip + ':8000', 'x-inference-tier': 'high'}
        long = {'model': 'test', 'messages': [{'role': 'user', 'content': 'word ' * 1024}]}

        def request(port, payload=None):
            # Schedule only POST requests, never the management API PUTs.
            return call(port, payload=payload, **fake)[:2]

        def correct():
            return all(request(port) == (200, busy) and request(port, long) == (200, normal)
                       for port in (a, other))

        wait(lambda: all(correct() for _ in range(3)))
        print('--- PASS: TestEPPContextAcrossGateways')
        self.k('exec', busy, '--', 'touch', '/tmp/unready')
        self.k('wait', '--for=condition=Ready=false', 'pod/' + busy, '--timeout=30s')
        wait(lambda: all(request(port) == (200, normal) for port in (a, other) * 4))
        self.k('exec', busy, '--', 'rm', '/tmp/unready')
        wait(lambda: all(correct() for _ in range(3)))
        print('--- PASS: TestEPPReadiness')
        self.k('label', 'pod', normal, label + '=0-128', '--overwrite')

        def unloaded():
            return all(request(port) == (200, normal) for port in (a, other) * 8)

        wait(unloaded)
        print('--- PASS: TestEPPRunningRequests')
        for port in (a, other):
            check(request(port, '{broken') in ((200, normal), (200, busy)), '调度解析失败未原样转发')
        print('--- PASS: TestEPPInvalidPayload')
        check(call(a, **{'x-sfe-request-id': 'pick-once'})[:2] == (200, normal), '选址验证失败')
        stream = call(a, **{'x-stream': '5'})
        check(stream.readline().startswith(b'data:'), 'EPP 模式流式请求未开始')
        self.k('scale', deploy, '--replicas=0')
        check(stream.read().endswith(b'[DONE]\n\n'), 'EPP 停机中断了流式请求')
        self.k('wait', '--for=delete', 'pod', '-l', 'app=' + self.app + '-epp', '--timeout=90s')
        wait(lambda: {request(a), request(other)} == {(200, normal), (200, busy)})
        check(call(a, **{'x-sfe-request-id': 'fallback-once'})[0] == 200, '回退验证失败')
        print('--- PASS: TestEPPFallback')
        self.k('scale', deploy, '--replicas=1')
        self.k('rollout', 'status', deploy, '--timeout=120s')
        wait(unloaded)
        self.k('label', 'pod', busy, 'inference-pool-')
        self.k('label', 'pod', normal, label + '-')
        print('--- PASS: TestEPPRecovery')
        sql = ("SELECT logical_request_id, COUNT(*), COUNT(DISTINCT event_type), "
               "COUNT(DISTINCT observation_id) FROM metering.events_raw "
               "WHERE logical_request_id IN ('pick-once','fallback-once') "
               "GROUP BY logical_request_id ORDER BY logical_request_id")
        wait(lambda: self.sql(sql).splitlines() == ['fallback-once\t2\t2\t1', 'pick-once\t2\t2\t1'])
        print('--- PASS: TestEPPSingleObservation')

    def run(self):
        nodes = json.loads(self.k('get', 'nodes', '-o', 'json'))['items']
        check(nodes and all(n['status']['nodeInfo']['kubeletVersion'] == 'v1.22.17' for n in nodes),
              '需要 kind-kind Kubernetes 1.22.17')
        names = ['gateway', 'observer', 'counter-service', 'redis', 'doris']
        if self.epp:
            names.append('epp')
        for image in [self.images[k] for k in names] + ['python:3.10-slim']:
            subprocess.run(['kind', 'load', 'docker-image', '--name', 'kind', image], check=True)
        print(self.out)
        self.k('create', 'namespace', self.ns)
        try:
            self.k('label', 'namespace', self.ns, 'istio-injection=disabled')
            self.deploy()
            self.cases()
        finally:
            for proc in self.forwards:
                proc.terminate()
                proc.wait()
            try:
                (self.out / 'pods.txt').write_text(self.k('get', 'pods', '-o', 'wide'))
                (self.out / 'events.txt').write_text(self.k('get', 'events'))
                for suffix in ('a', 'b'):
                    if self.epp:
                        with (self.out / (suffix + '-epp.log')).open('w') as log:
                            subprocess.run(['kubectl', '--context', 'kind-kind', '-n', self.ns, 'logs',
                                            'deployment/' + self.pool_prefix + suffix + '-epp', '-c', 'epp', '--tail=100'],
                                           stdout=log, stderr=log, timeout=30)
                    for container in ('envoy', 'observer', 'counter-service', 'discovery'):
                        with (self.out / (suffix + '-' + container + '.log')).open('w') as log:
                            subprocess.run(['kubectl', '--context', 'kind-kind', '-n', self.ns, 'logs',
                                            '-l', ('app.kubernetes.io/instance=' + self.pool_prefix + suffix
                                                   if self.helm_observer else 'app=' + self.pool_prefix + suffix + '-spool'),
                                            '-c', container, '--tail=100'], stdout=log, stderr=log)
            finally:
                self.k('delete', 'namespaces', self.ns)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--package', type=Path, default=Path('dist/package'))
    parser.add_argument('--helm-observer', help='使用两个 Helm Chart 和指定的新 Observer 镜像运行双池验证')
    options = parser.parse_args()
    Suite(options.package, options.helm_observer).run()
