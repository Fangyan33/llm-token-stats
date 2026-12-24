"""All mutating Kubernetes operations are scoped to an exclusively created namespace."""
import json
from pathlib import Path
import re
import uuid

import k8s_integration as infra
import package_distribution as bundle

from .client import Client
from .cluster import Sandbox, check, wait
from .probes import Probes
from .quota import Counter, digest
from .report import note, step
from .target import get


class Full(Sandbox):
    app = Sandbox.pool_prefix + 'a'
    peer = Sandbox.pool_prefix + 'b'

    def __init__(self, source):
        self.context = source.context
        self.ns = 'llm-token-stats-smoke-' + uuid.uuid4().hex[:12]
        self.forwards = []
        self.report, self.groups = source.report, source.options.groups
        self.client = Client('test', 'smoke', 'middle', True)
        self.port = source.port
        images = source.images.copy()
        if 'epp' not in images:
            image = source.values['epp']['image']
            images['epp'] = image['repository'] + ':' + image['tag']
        self.images = {}
        for name, image in images.items():
            repo, tag = image.rsplit(':', 1)
            check('@' not in repo, '当前 Chart 需要带 tag 的镜像')
            self.images[name] = dict(repository=repo, tag=tag)
        chart = Path('helm/standalone-envoy/Chart.yaml').read_text()
        self.report.meta.update(sandbox=self.ns, sandbox_images=images,
                                epp_source='workload' if 'epp' in source.images else 'values',
                                sandbox_chart=re.search(r'^version: (.+)', chart, re.M)[1])

    def install(self, name, strategy='least_request', queue=False, auth=False, weights=None):
        note(f'部署 {name}，策略 {strategy}，认证 {auth}，排队 {queue}，权重 {weights or "默认"}')
        suffix = name[-1]
        values = dict(image=self.images['envoy'], service_id=name, provider_id='test', provider_name='test', replica_count=2,
                      istio=dict(enabled=False), counter_service=dict(image=self.images['counter-service']),
                      observer=dict(image=self.images['observer'], config=dict(
                          output_mode='doris', doris_batch=dict(flush_interval_ms=1000))),
                      upstream=dict(members=dict(pods=[dict(selector={'fixture-pool': suffix}, port=8000)])),
                      auth=dict(enabled=auth, host=self.model + '-auth', port=8000),
                      epp=dict(image=self.images['epp']),
                      routing=dict(strategy=strategy, priority_queue=dict(
                          enabled=queue, max_requests=5, max_wait_seconds=12)))
        if weights:
            values['routing']['weights'] = weights
        self.helm('upgrade', '--install', name, 'helm/standalone-envoy', '--reset-values', values=values)
        self.roll('sts/' + name)
        self.roll('deployment/' + name + '-epp')
        # A Helm upgrade can finish before kubelet projects either ConfigMap.
        self.k('annotate', 'pod', '-l', 'app.kubernetes.io/instance=' + name,
               'smoke-refresh=' + uuid.uuid4().hex, '--overwrite')
        version = f'{strategy}-{str(queue).lower()}-{12 if queue else 0}'
        for index in range(values['replica_count']):
            admin = self.forward(f'{name}-{index}', 9901)
            # config_dump can retain the old version when only the EPP profile changed.
            wait(lambda: f'"{version}"' in get(admin, '/stats?filter=rds.pool.version_text').decode(), 150,
                 f'{name}-{index} 加载路由版本 {version}')

    def roll(self, obj):
        note(f'等待 {obj} 就绪，上限 180s')
        self.k('rollout', 'status', obj, '--timeout=180s')

    def deploy(self):
        step(f'已创建沙箱 {self.ns}，部署 Doris 和 Redis')
        self.await_namespace()
        args = bundle.parser().parse_args(['--mode', 'envoy', '--namespace', self.ns])
        self.helm('install', 'common', 'helm/standalone-common', values={
            'doris': {'dsn': 'root@tcp(llm-token-stats-doris:9030)/metering?interpolateParams=true'}})
        resources = [x for x in bundle.configurations(args)
                     if x['metadata']['name'] == 'llm-token-stats-doris-migrations']
        resources += [x for x in infra.infrastructure(self.ns)['items']
                      if x['metadata']['name'] == 'llm-token-stats-doris']
        resources += infra.workload('rate-limiter-redis', self.ns, bundle.RUNTIME_IMAGES['redis'], [6379])
        resources.append(bundle.resource('Service', self.model + '-auth', self.ns,
                         spec={'selector': {'fixture-pool': 'auth'}, 'ports': [{'port': 8000}]}))
        self.apply(resources)
        self.initialize_doris(bundle.initialization(args, bundle.RUNTIME_IMAGES))
        step('初始化完成，创建模型、认证模拟器和两个推理池')
        for name in ('a', 'b', 'auth'):
            self.add_model(name, {'fixture-pool': name})
        self.install(self.app)
        self.install(self.peer)
        self.ports = self.connect()
        self.a, self.b = self.ports
        self.other = self.forward(self.peer + '-0', 8080)
        wait(lambda: self.hit(self.other) == self.model + '-b', goal='第二个推理池命中模型 b')

    def connect(self):
        ports = [self.forward(self.app + '-' + i, 8080) for i in ('0', '1')]
        for port in ports:
            wait(lambda: self.hit(port) is not None, goal='网关可转发请求')
        return ports

    def hit(self, port, **kwargs):
        with self.client.send(port, **kwargs) as resp:
            resp.read()
            if resp.status != 200:
                note(f'模型探测 HTTP {resp.status}，预期 200')
                return None
            return resp.model

    def core(self):
        target = dict(service=self.ns + '/' + self.app, port=self.port, context=self.context)
        api = Counter(self.forward(self.app + '-0', 8081))
        ports = {p: target['service'] + '-' + str(i) for i, p in enumerate(self.ports)}

        def sql(query):
            output = self.sql(query.replace('FROM events_raw', 'FROM metering.events_raw'))
            return [line.split('\t') for line in output.splitlines()]

        tests = Probes(self.client, ports, api, target, self.report, self.groups, sql, 60)
        if 'basic' in self.groups:
            with self.report.case('Basic.Components'):
                step('检查两个副本的存活探针及 Counter Service')
                for i in ('0', '1'):
                    get(self.forward(self.app + '-' + i, 9091), '/livez')
                    note(f'{self.app}-{i} /livez HTTP 200')
                api.request('GET', 'conn-quota', tests.shared)
        tests.forward()
        if 'forward' in self.groups:
            with self.report.case('Forward.UpstreamError'):
                step('注入上游 503，验证错误透传及模型身份')
                check(self.client.request(self.a, 503, headers={'x-status': '503'}).model == self.model + '-a',
                      '上游错误未透传')
        tests.quotas(True, True, self.other)
        if 'discovery' in self.groups:
            def call(port, path='/v1/chat/completions', **headers):
                resp = self.client.send(port, path=path, headers=headers)
                if 'x-stream' in headers:
                    return resp
                with resp:
                    return resp.status, resp.model, resp.read()
            with self.report.case('Discovery.EDS.Health.Drain'):
                self.discovery_cases(self.other, call)

    def authenticate(self):
        step('验证正常放行、认证拒绝和超时放行')
        self.install(self.app, auth=True)
        port = self.connect()[0]
        self.client.request(port)
        step('模拟认证拒绝')
        self.client.request(port, 401, auth_code='invalid_api_key', user='deny')
        step('模拟认证慢响应，预期业务请求放行')
        self.client.request(port, user='slow')

    def recovered(self, port):
        api = Counter(self.forward(self.app + '-0', 8081))
        shared = dict(service=self.ns + '/' + self.app, port=self.port, api_key_hash=digest(''))
        step('依赖恢复后验证零并发上限拒绝、撤销规则后放行及 Doris 两条事件入库')
        api.request('PUT', 'conn-quota', dict(shared, enabled=True, max_concurrent=0))
        try:
            self.client.request(port, 429, 'Concurrent request limit exceeded')
        finally:
            api.request('DELETE', 'conn-quota', shared)
        response = self.client.request(port)
        wait(lambda: self.sql("SELECT COUNT(*) FROM metering.events_raw WHERE "
                              f"logical_request_id='{response.rid}'") == '2', 60, 'Doris 出现两条事件')

    def faults(self):
        self.install(self.app, 'running_requests')
        port = self.connect()[0]
        for name in (self.app + '-epp', 'rate-limiter-redis', 'llm-token-stats-doris'):
            with self.report.case('Fault.' + name, fatal=True):
                # Remove endpoints without destroying the isolated database or its schema.
                def available():
                    return bool(self.k('get', 'endpoints', name, '-o',
                                       'jsonpath={.subsets[*].addresses[*].ip}'))

                check(available(), '故障注入前服务无可用端点')
                step(f'{name} 端点可用，注入故障并等待端点清空')
                if name != 'llm-token-stats-doris':
                    self.k('scale', 'deployment/' + name, '--replicas=0')
                else:
                    self.k('patch', 'svc', name, '--type=merge', '-p',
                           json.dumps(dict(spec=dict(selector={'smoke-offline': 'true'}))))
                wait(lambda: not available(), 45, '端点清空')
                note('端点已清空，验证流式与普通请求')
                with self.client.stream(port):
                    self.client.request(port)
                if name != 'llm-token-stats-doris':
                    self.k('scale', 'deployment/' + name, '--replicas=1')
                    self.roll('deployment/' + name)
                else:
                    self.k('patch', 'svc', name, '--type=merge', '-p',
                           json.dumps(dict(spec=dict(selector={'smoke-offline': None}))))
                wait(available, 45, '服务端点恢复')
                self.recovered(port)
        for kind, name in [('Observer', 'observer'), ('Counter', 'counter-service'), ('Wasm', None)]:
            with self.report.case('Fault.' + kind, fatal=True):
                cm = json.loads(self.k('get', 'cm', self.app, '-o', 'json'))['data']
                patch = {}
                if kind == 'Wasm':
                    for key in ('rate-limiter-wasm.yaml', 'gateway-observer.yaml'):
                        patch[key] = re.sub(r'/opt/wasm/[\w-]+\.wasm', '/missing.wasm', cm[key])
                        check(patch[key] != cm[key], 'Wasm 故障注入失败')
                else:
                    text = cm['envoy.yaml']
                    start = text.index('name: ' + name + '\n      type: STATIC')
                    patch['envoy.yaml'] = text[:start] + text[start:].replace('127.0.0.1', '127.0.0.2', 1)
                    check(patch['envoy.yaml'] != text, '依赖故障注入失败')
                for data in (patch, cm):
                    step(f'注入 {kind} 故障并滚动重启' if data is patch else '恢复原配置并滚动重启')
                    self.k('patch', 'cm', self.app, '--type=merge', '-p', json.dumps(dict(data=data)))
                    self.k('rollout', 'restart', 'sts/' + self.app)
                    self.roll('sts/' + self.app)
                    port = self.connect()[0]
                    self.client.request(port)
                    if data is cm:
                        self.recovered(port)
                    elif name:
                        admin = self.forward(self.app + '-0', 9901)
                        wait(lambda: b'127.0.0.2' in get(admin, '/clusters'), 10, '故障地址生效')
                        note('已确认依赖地址切换到 127.0.0.2')
                    if data is patch and kind == 'Wasm':
                        rejected = self.k('logs', self.app + '-0', '-c', 'envoy').count(
                            'Filesystem config update rejected')
                        note(f'配置加载拒绝 {rejected} 次，预期至少 2 次')
                        check(rejected >= 2, '未确认加载故障')

    def run(self):
        self.report.line(f'创建临时命名空间 {self.ns}')
        self.k('create', 'namespace', self.ns)
        try:
            with self.report.case('Sandbox.Deploy', fatal=True):
                self.deploy()
            self.core()
            if 'auth' in self.groups:
                with self.report.case('Auth.Contract'):
                    self.authenticate()
            from .routing import routes, queue_cases
            if 'routing' in self.groups:
                routes(self)
            if 'queue' in self.groups:
                with self.report.case('Queue.PriorityFairness'):
                    queue_cases(self)
            if 'fault' in self.groups:
                self.faults()
        finally:
            try:
                self.close()
                with self.report.case('Sandbox.Diagnostics'):
                    step('保存沙箱 Pod 状态到 pods.txt')
                    (self.report.out / 'pods.txt').write_text(self.k('get', 'pods', '-o', 'wide'))
            finally:
                with self.report.case('Sandbox.Delete', fatal=True):
                    step(f'删除本次创建的命名空间 {self.ns}')
                    self.k('delete', 'namespaces', self.ns, '--timeout=210s')
