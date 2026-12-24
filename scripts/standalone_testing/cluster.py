import json
from pathlib import Path
import re
import select
import subprocess
import time

import package_distribution as bundle

from .report import note, step


def check(value, message):
    if not value:
        raise RuntimeError(message)


def wait(probe, seconds=90, goal=None):
    start = time.monotonic()
    waiting = False
    goal = goal or '探测条件满足'
    while not probe():
        now = time.monotonic()
        if now >= start + seconds:
            raise RuntimeError(f'等待超时 {goal} ({seconds}s) {probe.__qualname__}')
        if not waiting:
            note(f'等待{goal}，已用 {now-start:.1f}s，上限 {seconds}s')
            waiting = True
        time.sleep(1)
    if waiting or time.monotonic() - start >= 1:
        note(f'{goal}，等待完成，耗时 {time.monotonic()-start:.1f}s')


class Cluster:
    context = "kind-kind"
    model = "llm-token-stats-model"
    pool_prefix = "llm-token-stats-pool-"

    def k(self, *args, data=None):
        return subprocess.run(['kubectl', '--context', self.context, '-n', self.ns, *args],
                              input=data, stdout=subprocess.PIPE, check=True, text=True, timeout=240).stdout

    def close(self):
        while self.forwards:
            proc = self.forwards.pop()
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def forward(self, pod, port):
        p = subprocess.Popen(['kubectl', '--context', self.context, '-n', self.ns,
                              'port-forward', 'pod/' + pod, '--address=127.0.0.1', ':' + str(port)],
                             stdout=subprocess.PIPE, text=True, stderr=subprocess.DEVNULL)
        self.forwards.append(p)
        check(select.select([p.stdout], [], [], 20)[0], 'port-forward 启动超时')
        line = p.stdout.readline()
        match = re.search(r'127.0.0.1:(\d+)', line)
        check(match, 'port-forward 未返回本地端口')
        return int(match[1])


class Sandbox(Cluster):
    def await_namespace(self):
        self.k('label', 'namespace', self.ns, 'istio-injection=disabled')
        wait(lambda: self.k('get', 'sa', 'default', '--ignore-not-found', '-o', 'name').strip())

    def apply(self, resources):
        self.k('apply', '-f', '-', data=json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': resources}))

    def helm(self, *args, values=None):
        subprocess.run(['helm', '--kube-context', self.context, '-n', self.ns, *args,
                        *(['-f', '-'] if values else [])], check=True, timeout=180,
                       text=True, input=json.dumps(values) if values else None)

    def add_model(self, suffix, labels, port=8000):
        model = bundle.resource('Pod', self.model + '-' + suffix, self.ns, spec={'containers': [{
            'name': 'model', 'image': 'python:3.10-slim', 'imagePullPolicy': 'IfNotPresent',
            'command': ['python3', '-c', Path(__file__).with_name("model.py").read_text().replace('8000', str(port))]}]})
        if suffix == 'busy':
            model['spec']['containers'][0]['readinessProbe'] = {
                'exec': {'command': ['sh', '-c', 'test ! -e /tmp/unready']},
                'periodSeconds': 2, 'failureThreshold': 1}
        model['metadata']['labels'] = labels
        self.apply([model])

    def sql(self, sql):
        return self.k('exec', 'deployment/llm-token-stats-doris', '--',
                      'mysql', '-uroot', '-P9030', '-h127.0.0.1', '-N', '-e', sql).strip()

    def discovery_cases(self, port, call):
        pool = self.pool_prefix + 'b'
        cm = pool + '-upstreams'
        original = json.loads(self.k('get', 'cm', cm, '-o', 'json'))['data']['upstreams.yaml']
        pod = self.model + '-alternate'
        step('添加备用模型，验证 Pod 和外部 DNS 混合发现')
        self.add_model('alternate', {'fixture': 'alternate'}, 8123)
        self.apply([bundle.resource('Service', pod, self.ns, spec={
            'selector': {'fixture': 'alternate'}, 'ports': [{'port': 9123, 'targetPort': 8123}]})])
        self.k('wait', '--for=condition=Ready', 'pod/' + pod, '--timeout=60s')
        ip = self.k('get', 'pod', pod, '-o', 'jsonpath={.status.podIP}')

        def passed(test, message):
            if hasattr(self, 'report'):
                note(message)
            else:
                print('--- PASS: ' + test)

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

        wait(mixed, goal='同时命中 Pod 和外部成员')
        update(f'external: [{dns}]')
        wait(lambda: all(hit() for _ in range(4)), goal='连续 4 次命中备用模型')
        passed('TestStandaloneMixedUpstreams', '两类成员均命中，切换后连续 4 次命中外部成员')
        step('清空成员，预期 HTTP 503，随后按 Pod 名恢复并验证 HTTP/TCP 探针')
        update('external: []')
        wait(lambda: call(port)[0] == 503, goal='新请求返回 HTTP 503')
        update(f'pods: [{{name: {pod}, port: 8123}}]')
        wait(hit, goal='命中备用模型')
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
        wait(lambda: all(hit() for _ in range(4)), goal='连续 4 次命中备用模型')
        self.k('exec', pod, '--', 'touch', '/tmp/unhealthy')
        wait(lambda: call(port)[0] == 503, goal='新请求返回 HTTP 503')
        update(other.replace('8182', '8181') + checked)
        wait(lambda: call(port)[:2] == (200, self.model + '-b'), goal='原模型恢复 HTTP 200')
        update(checked.replace('enabled: true', 'enabled: false'))
        wait(hit, goal='命中备用模型')
        update(checked)
        wait(lambda: call(port)[0] == 503, goal='新请求返回 HTTP 503')
        self.k('exec', pod, '--', 'rm', '/tmp/unhealthy')
        wait(hit, goal='命中备用模型')
        passed('TestStandalonePerEndpointProbes', '独立探针摘除与恢复验证通过')
        step('注入非法配置，验证保留已有成员及健康恢复')
        update('pods: [')
        wait(lambda: 'invalid upstreams.yaml' in self.k('logs', pool + '-0', '-c', 'discovery'))
        check(hit(), '非法配置丢失已有成员')
        self.k('exec', pod, '--', 'touch', '/tmp/unhealthy')
        wait(lambda: call(port)[0] == 503, goal='新请求返回 HTTP 503')
        self.k('exec', pod, '--', 'rm', '/tmp/unhealthy')
        wait(hit, goal='命中备用模型')
        passed('TestStandaloneHealthRecovery', '异常配置保留成员，健康恢复后命中备用实例')
        step('SSE 期间摘除成员，验证新请求 503、原流正常结束及配置恢复')
        stream = call(port, **{'x-stream': '10'})
        check(stream.readline().startswith(b'data:'), 'EDS SSE 未开始')
        update('pods: []\nexternal: []')
        wait(lambda: call(port)[0] == 503, 7)
        check(stream.read().endswith(b'[DONE]\n\n'), 'EDS 摘除中断 SSE')
        update(f'external: [{ip}:8123]')
        wait(hit, goal='命中备用模型')
        self.k('delete', 'cm', cm)
        wait(lambda: self.k('logs', pool + '-0', '-c', 'discovery').count('invalid upstreams.yaml') >= 2)
        check(hit(), 'ConfigMap 误删导致已有成员丢失')
        self.apply([bundle.resource('ConfigMap', cm, self.ns, data={'upstreams.yaml': original})])
        wait(lambda: call(port)[:2] == (200, self.model + '-b'), goal='原模型恢复 HTTP 200')
        check(state() == before, 'EDS 更新导致网关重启')
        passed('TestStandaloneEDSHotUpdate', '原流收到结束标记，恢复后命中原模型，网关未重启')

    def initialize_doris(self, init):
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

        wait(disks_ready, 180, 'Doris 上报可用磁盘容量')
        self.apply(init)
        self.k('wait', '--for=condition=complete', 'job/llm-token-stats-doris-init', '--timeout=210s')
