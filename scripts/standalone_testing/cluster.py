import json
from pathlib import Path
import re
import select
import subprocess
import time

import package_distribution as bundle


def check(value, message):
    if not value:
        raise RuntimeError(message)


def wait(probe, seconds=90):
    deadline = time.monotonic() + seconds
    while not probe():
        if time.monotonic() >= deadline:
            raise RuntimeError('等待超时 ' + probe.__qualname__)
        time.sleep(1)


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
        check(match, 'port-forward ' + line)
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

        wait(disks_ready, 180)
        self.apply(init)
        self.k('wait', '--for=condition=complete', 'job/llm-token-stats-doris-init', '--timeout=210s')
