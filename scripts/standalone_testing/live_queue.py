"""Opt-in, bounded queue checks on the selected gateway and its real model members."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import copy
import json
import os
import subprocess
import time
from threading import Thread

from .cluster import check
from .fault import switch, volume, write_state
from .quota import digest
from .routing import verify_order
from .target import get
from .report import step, note


def render(target, values):
    result = subprocess.run(['helm', 'template', target.app, 'helm/standalone-envoy',
                             '-n', target.ns, '-f', '-'], text=True, input=json.dumps(values),
                            capture_output=True, check=True, timeout=30)
    raw = target.k('create', '--dry-run=client', '-f', '-', '-o', 'json', data=result.stdout)
    decoder = json.JSONDecoder()
    resources = {}
    while raw.strip():
        raw = raw.lstrip()
        obj, end = decoder.raw_decode(raw)
        raw = raw[end:]
        resources[obj['kind'], obj['metadata']['name']] = obj
    return resources


def simulator_metrics(config):
    # The inference simulator can have KV simulation disabled. Use live active
    # request gauges as the temporary detector's utilization input.
    engines = []
    for name, running, waiting in (
            ('vllm-mock', 'vllm:num_requests_running', 'vllm:num_requests_waiting'),
            ('sglang-mock', 'sglang:num_running_reqs', 'sglang:num_queue_reqs')):
        engines.append(dict(name=name, runningRequestsSpec=running, queuedRequestsSpec=waiting,
                            kvUsageSpec=running))
    params = dict(engineLabelKey='app', defaultEngine='vllm-mock', engineConfigs=engines)
    marker = '  - type: core-metrics-extractor'
    check(config.count(marker) == 1, '无法配置模拟器运行请求数指标')
    return config.replace(marker, marker + '\n    parameters: ' + json.dumps(params))


def temporary_resources(target, name, threshold, simulator=False):
    values = copy.deepcopy(target.values)
    values['istio']['enabled'] = False
    original = target.resource('cm', target.app)
    annotations = original['metadata'].get('annotations', {})
    check(annotations.get('meta.helm.sh/release-name') == target.app and
          annotations.get('meta.helm.sh/release-namespace') == target.ns, '网关配置归属不匹配')
    current = original['data']
    check(render(target, values)['ConfigMap', target.app]['data'] == current,
          '当前网关配置和仓库 Chart 渲染不一致，停止切换')
    values['routing']['priority_queue'].update(
        enabled=True, max_requests=5, max_wait_seconds=10, queue_depth_threshold=1,
        kv_cache_threshold=threshold, priorities=dict(high=100, middle=0, low=-10))
    objects = render(target, values)
    old = target.app + '-epp'
    gateway = objects['ConfigMap', target.app]
    gateway['metadata']['name'] = name
    gateway['data']['envoy.yaml'] = gateway['data']['envoy.yaml'].replace(
        old + '.' + target.ns + '.svc.', name + '-epp.' + target.ns + '.svc.')
    check(name + '-epp.' + target.ns + '.svc.' in gateway['data']['envoy.yaml'], 'EPP 地址未切换')
    config, service, deployment = [objects[kind, old] for kind in ('ConfigMap', 'Service', 'Deployment')]
    if simulator:
        config['data']['plugins.yaml'] = simulator_metrics(config['data']['plugins.yaml'])
        if not target.options.model:
            # The mock engines serve different names. Only the EPP copy needs
            # a common model for admission. Leave both upstream defaults intact.
            call = 'body:getBytes(0, size)'
            yaml = gateway['data']['envoy.yaml']
            check(yaml.count(call) == 1, '无法定位临时 EPP 请求副本')
            # Header map handles expire when h:body() yields. Keep only the boolean.
            marker = 'local body = h:body()'
            check(yaml.count(marker) == 1, '无法定位临时 EPP 请求读取位置')
            yaml = yaml.replace(marker, 'local probe = headers:get(":authority") == "smoke.test.local"; ' + marker)
            probe_copy = """(probe and
                              body:getBytes(0, size):gsub('^{"messages":', '{"model":"smoke","messages":', 1)
                              or body:getBytes(0, size))"""
            gateway['data']['envoy.yaml'] = yaml.replace(call, probe_copy)
            target.report.meta['queue_picker_model'] = 'smoke'
    for obj in (config, service, deployment):
        obj['metadata']['name'] = name + '-epp'
    spec = deployment['spec']
    template = spec['template']
    for labels in (spec['selector']['matchLabels'], template['metadata']['labels'], service['spec']['selector']):
        labels['app.kubernetes.io/instance'] = name
    pod = template['spec']
    next(v for v in pod['volumes'] if v['name'] == 'config')['configMap']['name'] = name + '-epp'
    epp = next(c for c in pod['containers'] if c['name'] == 'epp')
    epp['args'].append('--v=5')
    # Keep the real discovery sidecar's CONFIG_MAP pointing to the original upstreams.
    for obj in (gateway, config, service, deployment):
        obj['metadata']['labels'] = {'smoke-run': target.report.out.name}
    return [gateway, config, service, deployment]


def restore_queue(target, path):
    state = json.loads(path.read_text())
    check(state['target'] == target.identity, '排队恢复记录与当前 Service 不匹配')
    if state.get('restored'):
        return
    name = 'llm-token-stats-queue-' + path.parent.name[:12]
    _, current = volume(target.resource('sts', target.app))
    check(current in (target.app, name), '已有其他配置变更，停止恢复')
    switch(target, state, current, target.app)
    for kind, resource in [('deployment', name + '-epp'), ('svc', name + '-epp'),
                           ('cm', name + '-epp'), ('cm', name)]:
        raw = target.k('get', kind, resource, '--ignore-not-found', '-o', 'json')
        if raw:
            check(json.loads(raw)['metadata']['labels'].get('smoke-run') == path.parent.name,
                  '排队测试资源归属冲突')
            target.k('delete', kind, resource)
    write_state(path, dict(state, restored=True))


def saturation(text):
    for line in text.splitlines():
        if line.startswith('llm_d_epp_flow_control_pool_saturation{') and 'stage="effective"' in line:
            return float(line.split('}')[1].strip())
    return None


def low_priority_outcomes(text):
    # Snapshot all terminal outcomes so a different request cannot mask a dispatch.
    total = expired = 0
    for line in text.splitlines():
        if not line.startswith('llm_d_epp_flow_control_requests_total{') or 'priority="-10"' not in line:
            continue
        count = float(line.split('}')[1].strip())
        total += count
        if 'outcome="EvictedTTL"' in line:
            expired += count
    return total, expired


def identities(auth, run):
    if auth:
        keys = {k: os.getenv('SMOKE_QUEUE_KEY_' + k) for k in 'LMAB'}
        check(all(keys.values()) and len(set(keys.values())) == 4,
              '启用认证时需要四个独立的 SMOKE_QUEUE_KEY_L/M/A/B')
        return keys
    return {k: run + '-' + k for k in 'LMAB'}


class QueueTest:
    def __init__(self, target, client, keys, pod, simulator=False):
        self.simulator = simulator
        self.target, self.client, self.keys, self.pod = target, client, keys, pod
        self.metrics = target.forward(pod, 9090)
        self.port = target.forward(target.pods[0], 8080)
        # Keep cancelled SSE and simultaneous responses on separate kubectl tunnels.
        self.pending_ports = [target.forward(target.pods[0], 8080) for _ in range(5)]
        self.load_port = target.forward(target.pods[0], 8080)
        self.report = target.report

    def level(self):
        return saturation(get(self.metrics, '/metrics').decode())

    def idle(self):
        note('等待 EPP 饱和度 < 1，上限 12s')
        deadline = time.monotonic() + 12
        while True:
            value = self.level()
            if value is not None and value < 1:
                note(f'EPP 已空闲，饱和度 {value:g} < 1')
                return
            check(time.monotonic() < deadline, '未观察到空闲状态，请检查指标或调高 SMOKE_QUEUE_KV_THRESHOLD')
            time.sleep(.3)

    @contextmanager
    def observe(self):
        # Follow once so repeated log downloads don't consume the queue wait budget.
        self.records = []

        def collect():
            for line in proc.stdout:
                if not line.startswith('{'):
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get('body') in ('Item enqueued.', 'Item dispatched.', 'Flow control outcome'):
                    self.records.append({k: event.get(k) for k in ('body', 'requestID', 'flowKey', 'outcome')})

        with subprocess.Popen(['kubectl', '--context', self.target.context, '-n', self.target.ns,
                               'logs', '-f', self.pod, '-c', 'epp', '--since=15s'],
                              stdout=subprocess.PIPE, text=True) as proc:
            thread = Thread(target=collect, daemon=True)
            thread.start()
            try:
                yield
            finally:
                proc.terminate()
                thread.join(timeout=3)

    def events(self, name):
        return [e for e in self.records if e['body'] == name]

    def expect_outcome(self, before, outcome):
        deadline = time.monotonic() + 2
        while not any(e['outcome'] == outcome for e in self.records[before:]):
            check(time.monotonic() < deadline, '未观察到 EPP 的 ' + outcome)
            time.sleep(.05)
        note(f'EPP 实际结果 {outcome}')
        self.report.meta.setdefault('queue_outcomes', []).append(outcome)

    def send(self, code, port=None):
        port = port or self.port
        tier = {'L': 'low', 'M': 'middle', 'A': 'high', 'B': 'high'}[code]
        if self.target.auth:
            return self.client.request(port, key=self.keys[code])
        return self.client.request(port, headers={'x-inference-tier': tier,
            'x-llm-d-inference-fairness-id': digest(self.keys[code])})

    @contextmanager
    def busy(self):
        # Close the load stream before waiting for queued probes to complete.
        step('构造 1 个 SSE 长请求，等待 EPP 饱和度 ≥ 1，上限 6s')
        response = self.client.send(self.load_port, stream=True, stream_tokens=1024, ignore_eos=self.simulator,
                                    prompt='List the integers from 1 to 500, one per line.')
        with response:
            check(response.status == 200, f'负载 SSE HTTP {response.status}')
            line = response.readline(65536)
            check(line and b'[DONE]' not in line, '负载请求已结束')
            deadline = time.monotonic() + 6
            while True:
                value = self.level()
                if value is not None and value >= 1:
                    break
                check(time.monotonic() < deadline, '真实指标未触发 EPP 饱和，请检查模型指标或负载持续时间')
                time.sleep(.15)
            note(f'负载 SSE HTTP {response.status}，实际饱和度 {value:g}')
            self.report.meta.setdefault('queue_saturation', []).append(value)
            yield
        self.idle()

    def priority(self):
        with ThreadPoolExecutor(5) as workers:
            pending, enqueued = [], []
            with self.busy():
                step('依次发送 5 个请求，预期优先级为低、中、高、高、高')
                seen = {e['requestID'] for e in self.events('Item enqueued.')}
                for code, port in zip('LMAAB', self.pending_ports):
                    note(f'发送第 {len(pending)+1}/5 个请求，等待对应入队事件，上限 3s')
                    pending.append(workers.submit(self.send, code, port))
                    deadline = time.monotonic() + 3
                    while True:
                        event = next((e for e in self.events('Item enqueued.')
                                      if e['requestID'] not in seen and
                                      e['flowKey'].split(':')[0] == digest(self.keys[code])), None)
                        if event:
                            enqueued.append(event)
                            priority = event['flowKey'].split(':')[-1]
                            safe = priority if priority in ('-10', '0', '100') else '未知'
                            note(f'第 {len(enqueued)} 个请求已入队，实际优先级 {safe}')
                            seen.add(event['requestID'])
                            break
                        check(time.monotonic() < deadline, '未观察到测试身份入队')
                        time.sleep(.1)
                check(not any(f.done() for f in pending), '饱和期间提前放行')
                before = len(self.records)
                step('第 6 个请求验证队满回退，预期 RejectedCapacity')
                self.send('M')
                self.expect_outcome(before, 'RejectedCapacity')
                check(not any(f.done() for f in pending), '队满未及时回退')
                check(self.level() >= 1, '测试请求未持续饱和')
            for future in pending:
                future.result()
            note('5 个排队请求均返回 HTTP 200')
        order = verify_order(enqueued, self.events('Item dispatched.'), self.keys)
        self.report.meta['queue_dispatch_order'] = order
        check([e['flowKey'].split(':')[-1] for e in enqueued] == ['-10', '0', '100', '100', '100'],
              '测试身份未进入预期等级')

    def timeout(self):
        # High-volume EPP trace logs can rotate during the ten-second wait.
        # Verify the exact per-priority counter delta across this isolated probe.
        with self.busy():
            step('低优先级请求验证超时回退，预期 10 ≤ 耗时 < 17s')
            before = low_priority_outcomes(get(self.metrics, '/metrics').decode())
            start = time.monotonic()
            self.send('L')
            elapsed = time.monotonic() - start
            after = low_priority_outcomes(get(self.metrics, '/metrics').decode())
            note(f'实际耗时 {elapsed:.3f}s，低优先级总数 {before[0]:g} → {after[0]:g}，'
                 f'EvictedTTL {before[1]:g} → {after[1]:g}，预期各增 1')
            check(after == (before[0] + 1, before[1] + 1), '低优先级请求未唯一触发 EvictedTTL')
            check(10 <= elapsed < 17 and self.level() >= 1, '排队超时回退未确认')
            self.report.meta.setdefault('queue_outcomes', []).append('EvictedTTL')
            self.report.meta['queue_timeout_seconds'] = round(elapsed, 3)


def existing_queue(target, client):
    report = target.report
    path = report.out / 'queue.json'
    name = 'llm-token-stats-queue-' + report.out.name[:12]
    sts = target.resource('sts', target.app)
    strategy = sts['spec']['updateStrategy']
    check(strategy['type'] == 'RollingUpdate' and not strategy['rollingUpdate'].get('partition')
          and volume(sts)[1] == target.app, '需要原配置挂载和无分区的滚动更新')
    keys = identities(target.auth, report.out.name)
    threshold = float(os.getenv('SMOKE_QUEUE_KV_THRESHOLD', '0.0001'))
    check(0 < threshold <= 1, 'SMOKE_QUEUE_KV_THRESHOLD 应在 (0,1] 范围内')
    simulator = os.getenv('SMOKE_QUEUE_SIMULATOR', 'false') == 'true'
    report.meta['queue_load_metric'] = 'running_requests' if simulator else 'kv_cache_or_waiting'
    step(f"创建临时排队资源 {name}，负载指标 {report.meta['queue_load_metric']}")
    resources = temporary_resources(target, name, threshold, simulator)
    state = dict(target=target.identity, uid=sts['metadata']['uid'])
    write_state(path, state)
    try:
        target.k('create', '-f', '-', data=json.dumps(dict(apiVersion='v1', kind='List', items=resources)))
        target.k('rollout', 'status', 'deployment/' + name + '-epp', '--timeout=150s')
        switch(target, state, target.app, name)
        pod = target.k('get', 'pods', '-l', 'app.kubernetes.io/instance=' + name,
                       '-o', 'jsonpath={.items[0].metadata.name}')
        test = QueueTest(target, client, keys, pod, simulator)
        client.request(test.port)
        with test.observe():
            test.idle()
            with report.case('Queue.PriorityFairnessAndOverflow', fatal=True):
                test.priority()
            with report.case('Queue.Timeout', fatal=True):
                test.timeout()
    finally:
        with report.case('Cleanup.queue', fatal=True):
            step('恢复原配置并删除临时排队资源')
            restore_queue(target, path)
    client.request(target.forward(target.pods[0], 8080))
