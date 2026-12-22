"""Exercise a packaged standalone gateway in a fresh namespace on kind-kind."""
import argparse
import hashlib
import http.client
import json
from pathlib import Path
import re
import subprocess
import uuid

import k8s_integration
import package_distribution as bundle
import standalone_envoy

from standalone_testing.client import verify_forward
from standalone_testing.cluster import Sandbox, check, wait


class Suite(Sandbox):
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
        self.app = self.pool_prefix + 'a'

    def install_pool(self, suffix, environment='dev'):
        def image(key):
            repository, tag = self.images[key].rsplit(':', 1)
            return {'repository': repository, 'tag': tag}

        self.helm('upgrade', '--install', self.pool_prefix + suffix, 'helm/standalone-envoy',
                  values={'service_id': suffix, 'provider_id': 'test', 'provider_name': 'test',
                          'image': image('gateway'), 'counter_service': {'image': image('counter-service')},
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
            args.service_id, args.provider_id, args.provider_name = suffix, "test", "test"
            args.pool_name = suffix
            _, labels = standalone_envoy.pool_settings(args)
            self.apply(standalone_envoy.resources(args, self.images, bundle.applications(args, self.images)[0],
                                                 dict(bundle.gateway_configuration(args), enabled=True), labels))
            self.add_model(suffix, labels)
        for suffix in ('a', 'b'):
            self.k('rollout', 'status', 'sts/' + self.pool_prefix + suffix, '--timeout=200s')
            if self.epp:
                self.k('rollout', 'status', 'deployment/' + self.pool_prefix + suffix + '-epp', '--timeout=120s')
        self.initialize_doris(init)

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
                verify_forward(resp, body.encode())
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
        wait(lambda: self.sql(query + " AND mapping_status='local' AND provider_id='test' AND provider_name='test'"
                               + f" AND service_name=CONCAT('{self.ns}/{self.pool_prefix}',service_id)") == '3')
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
            self.await_namespace()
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
