import http.client
import json
import os
import subprocess

from .cluster import Cluster, check
from .client import Client
from .probes import Probes
from .quota import Counter, Journal
from .report import Skip


def query(sql):
    proc = subprocess.run(['go', 'run', './scripts/standalone_testing/doris.go'], input=sql,
                          text=True, capture_output=True, timeout=90)
    check(proc.returncode == 0, 'Doris 查询失败，请检查 Go 环境和只读 DSN')
    return json.loads(proc.stdout)


def get(port, path):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        conn.request('GET', path)
        response = conn.getresponse()
        check(response.status == 200, f'组件探测 HTTP {response.status}')
        return response.read()
    finally:
        conn.close()


class Target(Cluster):
    def __init__(self, options, report):
        self.context, self.ns, self.app = options.context, options.namespace, options.release
        self.options, self.report = options, report
        self.forwards = []

    def resource(self, kind, name):
        return json.loads(self.k('get', kind, name, '-o', 'json'))

    def inspect(self):
        def helm(*args):
            return json.loads(subprocess.check_output(['helm', '--kube-context', self.context,
                              '-n', self.ns, *args, '-o', 'json'], timeout=40))

        matches = helm('list', '--all', '--filter', '^' + self.app + '$')
        check(len(matches) == 1 and matches[0]['chart'].startswith('standalone-envoy-')
              and matches[0]['status'] == 'deployed', 'Release 类型错误或未完成部署')
        chart = matches[0]
        self.values = helm('get', 'values', self.app, '--all')
        svc = self.resource('svc', self.app)
        sts = self.resource('sts', self.app)
        for obj in (svc, sts):
            labels = obj['metadata']['annotations']
            check(labels['meta.helm.sh/release-name'] == self.app and
                  labels['meta.helm.sh/release-namespace'] == self.ns, '资源归属错误')
        self.port = svc['spec']['ports'][0]['port']
        self.identity = dict(context=self.context, service=self.ns + '/' + self.app,
                             port=self.port, uid=svc['metadata']['uid'])
        self.pods = [self.app + '-' + str(i) for i in range(sts['spec']['replicas'])]
        if self.options.restore:
            check(self.pods, '目标没有可用副本')
            return
        status = sts['status']
        check(self.pods and status.get('readyReplicas') == len(self.pods) and
              status['currentRevision'] == status['updateRevision'] and
              self.port == self.values['service']['port'], '副本或 Service 未就绪')
        self.images = {c['name']: c['image'] for c in sts['spec']['template']['spec']['containers']}
        check({'envoy', 'observer', 'counter-service', 'discovery'} <= self.images.keys(), '组件缺失')
        for pod in self.pods:
            obj = self.resource('pod', pod)
            check(any(o['uid'] == sts['metadata']['uid'] for o in obj['metadata']['ownerReferences'])
                  and all(c['image'] == self.images[c['name']]
                          for c in obj['spec']['containers'] if c['name'] in self.images)
                  and all(c['ready'] for c in obj['status']['containerStatuses']), '副本异常')
        self.routing = self.values['routing']
        self.strategy = self.routing['strategy']
        self.queue = self.routing['priority_queue']['enabled']
        self.auth = self.values['auth']['enabled']
        cm = self.resource('cm', self.app)['data']
        dynamic = 'routes.yaml' in cm
        self.model_cluster = 'models-rr' if dynamic and self.strategy != 'least_request' else 'models'
        if dynamic or self.queue or self.strategy not in ('least_request', 'round_robin'):
            deploy = self.resource('deployment', self.app + '-epp')
            check(deploy['status'].get('readyReplicas') == 1, 'EPP 未就绪')
            self.images['epp'] = next(c['image'] for c in deploy['spec']['template']['spec']['containers']
                                      if c['name'] == 'epp')
        self.observer = json.loads(self.resource('cm', self.app + '-observer')['data']['observer.json'])['observer']
        check(('auth-wasm.yaml' in cm) == self.auth, '认证配置与 Release 不一致')
        if dynamic:
            check('cluster: ' + self.model_cluster + '\n' in cm['routes.yaml'], '路由目标与 Release 不一致')
        expected_lb = 'LEAST_REQUEST' if self.strategy == 'least_request' else 'ROUND_ROBIN'
        check('lb_policy: ' + expected_lb in cm['envoy.yaml'], 'Envoy 原生策略与 Release 不一致')
        check(self.observer['output_mode'] == self.values['observer']['config']['output_mode'],
              'Observer 输出模式与 Release 不一致')
        self.report.meta.update(chart=chart['chart'].removeprefix('standalone-envoy-'), revision=chart['revision'], images=self.images,
                                strategy=self.strategy, auth=self.auth, queue=self.queue,
                                replicas=len(self.pods), output=self.observer['output_mode'],
                                flush_ms=self.observer['doris_batch']['flush_interval_ms'])

    def existing(self, groups):
        opts, report = self.options, self.report
        if opts.restore:
            from .fault import restore_fault
            queue = report.out.parent / opts.restore / 'queue.json'
            if queue.exists():
                from .live_queue import restore_queue
                with report.case('Restore.queue', fatal=True):
                    restore_queue(self, queue)
            fault = report.out.parent / opts.restore / 'fault.json'
            if fault.exists():
                with report.case('Restore.fault', fatal=True):
                    restore_fault(self, fault)
            files = [report.out.parent / opts.restore / (g + '.json') for g in ('concurrency', 'token')]
            if (fault.exists() or queue.exists()) and not any(f.exists() for f in files):
                return
            check(any(f.exists() for f in files), '未找到恢复记录')
            api = Counter(self.forward(self.pods[0], 8081))
            for path in files:
                if path.exists():
                    with report.case('Restore.' + path.stem):
                        Journal(api, path, self.identity, True).restore()
            return
        key = os.getenv('SMOKE_API_KEY', '')
        user = os.getenv('SMOKE_USER_ID', 'smoke-test-user')
        check(not (opts.private or opts.shared) or (key.strip() and user.strip()), '限流测试需要专用 Key 和用户')
        client = Client(opts.model, key, user)
        ports = {self.forward(p, 8080): self.ns + '/' + p for p in self.pods}
        api = (Counter(self.forward(self.pods[0], 8081))
               if groups.intersection({'basic', 'token', 'concurrency'}) else None)
        probes = Probes(client, ports, api, self.identity, report, groups,
                        query if os.getenv('SMOKE_DORIS_DSN') else None,
                        max(90, report.meta['flush_ms'] / 1000 + 90))
        if 'basic' in groups:
            with report.case('Basic.Components'):
                for pod in self.pods:
                    get(self.forward(pod, 9091), '/livez')
                    data = json.loads(get(self.forward(pod, 9901), '/clusters?format=json'))
                    hosts = next(c for c in data['cluster_statuses'] if c['name'] == self.model_cluster)
                    check(hosts.get('host_statuses'), '未发现模型成员')
                    report.meta.setdefault('members', {})[pod] = len(hosts['host_statuses'])
                api.request('GET', 'conn-quota', probes.shared)
        probes.forward(opts.url)
        if 'auth' in groups:
            if self.auth:
                with report.case('Auth.AllowDeny'):
                    client.request(probes.a)
                    client.request(probes.a, 401, auth_code='missing_api_key', key='')
                    if not os.getenv('SMOKE_INVALID_KEY'):
                        raise Skip('缺少 SMOKE_INVALID_KEY')
                    auth = self.values['auth']
                    simulator = (not auth['host'] and
                                 auth['image']['repository'].split('/')[-1] == 'llm-token-stats-auth-simulator')
                    status, code = (403, 'service_not_allowed') if simulator else (401, 'invalid_api_key')
                    client.request(probes.a, status, auth_code=code, key=os.environ['SMOKE_INVALID_KEY'])
            else:
                report.add('Auth', 'N/A')
        probes.quotas(opts.private, opts.shared)
        if 'routing' in groups:
            with report.case('Routing.' + self.strategy):
                from .routing import existing_route
                existing_route(client, probes.a, self)
        if 'discovery' in groups:
            with report.case('Discovery.Members'):
                check(self.resource('cm', self.app + '-upstreams')['data']['upstreams.yaml'], '缺少成员配置')
                for port in ports:
                    client.request(port)
        if 'queue' in groups:
            if opts.queue:
                from .live_queue import existing_queue
                self.close()
                with report.case('Queue.Existing', fatal=True):
                    existing_queue(self, client)
            elif self.queue:
                report.add('Queue', 'SKIP', '未开启 ENABLE_QUEUE_TEST')
            else:
                report.add('Queue', 'N/A', '未启用 routing.priority_queue.enabled')
        if 'fault' in groups:
            if opts.fault:
                from .fault import existing_faults
                self.close()
                existing_faults(self, client)
            else:
                report.add('Fault', 'N/A', '未开启 ENABLE_FAULT_TEST')
