"""Kubernetes 1.22.17 + Istio 1.13.5 全量或定向部署与故障回归测试。"""
import argparse
import contextlib
import copy
import hashlib
import json
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from image_tag import resolve_image_tag
import k8s_integration
from reload_gateway_filter import Reloader
from render_doris_sql import MIGRATIONS, render_sql, database_name
from yaml_block import yaml_block

ROOT = Path(__file__).resolve().parents[1]
OWNER_KEY = 'app.kubernetes.io/part-of'
OWNER = 'llm-token-stats-verification'
RUN_KEY = 'llm-token-stats/test-run-id'
TEST_GROUPS = ('deployment', 'ecds', 'integration', 'coexistence')


def select_tests(available, tests=(), groups=()):
    tests, groups = set(tests or ()), set(groups or ())
    unknown = tests - available
    if unknown:
        raise ValueError('未知 Go 顶层用例：' + ', '.join(sorted(unknown)) + '；使用 --list-tests 查看')
    if groups - set(TEST_GROUPS):
        raise ValueError('未知测试专项组：' + ', '.join(sorted(groups - set(TEST_GROUPS))))
    full = not tests and not groups
    selected_groups = set(TEST_GROUPS) - {'coexistence'} if full else groups.copy()
    selected_tests = available if full or 'integration' in groups else tests
    if selected_tests:
        selected_groups.add('integration')
    if 'integration' in selected_groups and not selected_tests:
        raise ValueError('没有发现 Go 集成测试用例')
    return {'scope': 'full' if full else 'selected',
            'selected_groups': [group for group in TEST_GROUPS if group in selected_groups],
            'selected_tests': sorted(selected_tests)}


def run(command, *, input=None, timeout=45, check=True, capture=True):
    return subprocess.run(command, input=input, text=True, cwd=ROOT, timeout=timeout,
                          check=check, capture_output=capture)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_for(description, probe, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = probe()
        if value:
            return value
        time.sleep(1)
    raise RuntimeError(description + ' 超时')


def namespace_name(value):
    if (len(value) > 63 or not re.fullmatch(r'metering-wasm-[a-z0-9](?:[a-z0-9-]*[a-z0-9])?', value)):
        raise argparse.ArgumentTypeError('测试命名空间必须是 metering-wasm- 开头的 DNS 标签')
    return value


def isolated_names(run_id):
    require(bool(re.fullmatch(r'[0-9a-f]{12}', run_id)), '测试 run-id 无效，拒绝清理 Kafka')
    return 'llm-metering-k8s-' + run_id, 'llm-metering-k8s-' + run_id


def decode_resources(raw):
    resources = []
    while raw.strip():
        value, end = json.JSONDecoder().raw_decode(raw.lstrip())
        raw = raw.lstrip()[end:]
        resources.extend(value['items'] if value.get('kind') == 'List' else [value])
    return resources


def walk(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from walk(child)
    elif isinstance(value, list):
        for child in value:
            yield from walk(child)


def wasm_configs(dump):
    # 这里只验证激活监听器中的订阅；实际加载由 ECDS 指标与业务采集共同验证。
    active = [v['active_state'] for v in walk(dump) if 'active_state' in v]
    return [v for v in walk(active)
            if 'config_discovery' in v and v.get('name', '').startswith('llm-token-stats-')]


def doris_backend_ready(raw):
    # Alive precedes the first disk report; schema creation needs usable storage too.
    for row in raw.splitlines():
        fields = row.split('\t')
        try:
            if len(fields) > 15 and fields[9] == 'true' and float(fields[14].split()[0]) > 0 and float(fields[15].split()[0]) > 0:
                return True
        except (ValueError, IndexError):
            pass
    return False


def cluster_configs(topic, group, database="metering_development"):
    database_name(database)
    kafka = {'bootstrap_servers': ['llm-token-stats-kafka:9092'], 'topic': topic}
    observer = json.loads((ROOT / 'configs/observer.production.example.json').read_text())
    observer['kafka'] = kafka
    consumer = json.loads((ROOT / 'configs/consumer.production.example.json').read_text())
    consumer['kafka'] = copy.deepcopy(kafka)
    consumer['consumer'].update(group_id=group, flush_interval_ms=1000)
    consumer['doris']['database'] = database
    observer['observer'].update(cluster_name='kind', deployment_environment='stg')
    # all-in-one 直接访问 BE，避免 FE 重定向到容器内回环地址。
    consumer['doris']['fe_url'] = 'http://llm-token-stats-doris:8040'
    credentials = {
        'DORIS_DSN': ('root@tcp(llm-token-stats-doris:9030)/' + database + '?timeout=10s&readTimeout=30s'
                      '&writeTimeout=10s&interpolateParams=true&time_zone=%27Asia%2FShanghai%27'),
    }
    return observer, consumer, credentials


def validate_events(results, rows, gateway_instance_id, producer_ids, topic, api_key_id):
    for result in results:
        matches = [row for row in rows if row[0] == result['logical_request_id']]
        require(len(matches) == 2 and {row[1] for row in matches} == {'request_started', 'usage_observed'},
                '每个请求必须恰有 request_started 和 usage_observed 两条事件')
        require(all(row[8] == gateway_instance_id and row[9] in producer_ids and row[10] == topic for row in matches),
                '事件必须来自本次 Kubernetes 网关、Observer 和独立 topic')
        require(len({row[11] for row in matches}) == 1
                and matches[0][11] in ('synthetic-model-route', 'unknown'),
                '事件必须记录真实 HTTP 路由名或 unknown，且请求内保持不变')
        require(all(row[12:16] == ['NULL', 'NULL', api_key_id, 'NULL'] and row[16:18] == ['local', 'lookup_not_implemented']
                    and row[19:21] == ['stg', 'wasm-verify.local'] and re.fullmatch('[0-9a-f]{64}', row[21])
                    and row[22] == 'NULL' and row[24] == gateway_instance_id.split('/')[0] + '/llm-token-stats-collection-fixture'
                    for row in matches), 'Istio 服务归属、上下文或版本错误')
        usage = next(row for row in matches if row[1] == 'usage_observed')
        require(usage[6] == 'complete', '观察结果不完整')
        expected = ['unknown', 'NULL', 'NULL'] if result['scenario'] == 'unknown' else ['known', '10', '4']
        require(usage[3:6] == expected and usage[7] == ('0' if result['scenario'] == 'unknown' else '1'),
                '用量或 unknown/NULL 语义不符合预期')
        result.update(observation_id=usage[2], x_request_id=usage[23], usage_status=usage[3],
                      input_tokens=None if usage[4] == 'NULL' else int(usage[4]),
                      output_tokens=None if usage[5] == 'NULL' else int(usage[5]),
                      gateway_instance_id=usage[8], observer_producer_id=usage[9],
                      kafka_topic=usage[10], route_name=usage[11], event_count=len(matches),
                      mapping_status=usage[16],customer_mapping_status=usage[17],
                      cluster_name=usage[18],deployment_environment=usage[19],request_host=usage[20])


def offsets_caught_up(raw, topic, expected_events=6):
    rows = [line.split() for line in raw.splitlines() if topic in line.split()]
    if len(rows) != 3 or any(len(row) != 9 for row in rows):
        return False
    offsets = []
    for row in rows:
        # Kafka 对从未写入记录的空分区不一定登记 committed offset / lag。
        if row[3:6] == ['-', '0', '-']:
            offsets.append(0)
        elif row[3].isdigit() and row[3] == row[4] and row[5] == '0':
            offsets.append(int(row[3]))
        else:
            return False
        if row[6] == '-':
            return False
    return sum(offsets) == expected_events


class Harness:
    def __init__(self, args):
        self.args = args
        self.selection = None
        if getattr(args, 'action', 'test') == 'test':
            self.selection = select_tests(k8s_integration.discover_tests(ROOT),
                                          getattr(args, 'tests', ()), getattr(args, 'groups', ()))
        self.namespace = args.namespace
        self.proxy_version = getattr(args, 'proxy_version', '1.13.5')
        self.proxy_image = 'istio/proxyv2:' + self.proxy_version
        self.kube = ['kubectl', '--context', args.context]
        self.base = ROOT / '.tmp/k8s-collection' / args.context / args.namespace
        self.state_file = self.base / 'state.json'
        self.output = self.base

    def kubectl(self, *args, **kwargs):
        return run([*self.kube, *args], **kwargs).stdout

    def get(self, *args):
        return json.loads(self.kubectl(*args, '-o', 'json'))

    def apply(self, value):
        self.kubectl('apply', '-f', '-', input=json.dumps(value))

    def kafka(self, tool, *args):
        return self.kubectl('-n', self.namespace, 'exec', 'deployment/llm-token-stats-kafka', '--',
                            '/opt/kafka/bin/kafka-' + tool + '.sh',
                            '--bootstrap-server', 'llm-token-stats-kafka:9092', *args)

    def sql(self, sql):
        sql = render_sql(sql, getattr(self, 'database', 'metering_development'), single_be=True)
        return self.kubectl('-n', self.namespace, 'exec', 'deployment/llm-token-stats-doris', '--',
                            'mysql', '--default-character-set=utf8mb4', '-uroot', '-h127.0.0.1',
                            '-P9030', '-N', '-e', sql)

    def cleanup(self):
        raw = self.kubectl('get', 'namespace', self.namespace, '--ignore-not-found', '-o', 'json')
        namespace = json.loads(raw) if raw.strip() else None
        saved = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        if namespace:
            require(namespace['metadata'].get('labels', {}).get(OWNER_KEY) == OWNER,
                    '命名空间没有本测试的归属标签，拒绝删除：' + self.namespace)
            run_id = namespace['metadata'].get('annotations', {}).get(RUN_KEY)
        else:
            require(not saved or (saved.get('context') == self.args.context
                                  and saved.get('namespace') == self.namespace), '本地清理记录不匹配')
            run_id = None if saved.get('cleaned') else saved.get('run_id')
        if run_id:
            isolated_names(run_id)  # Validate the recorded run before any deletion.
        # 删除命名空间前留存记录，便于中断后继续清理。
        if run_id:
            saved = {'context': self.args.context, 'namespace': self.namespace, 'run_id': run_id}
            write_json(self.state_file, saved)
        if namespace:
            print('清理测试命名空间：' + self.namespace, flush=True)
            self.kubectl('delete', 'namespace', self.namespace, '--wait=true', '--timeout=120s', timeout=135)
        if saved:
            write_json(self.state_file, {**saved, 'cleaned': True})
        print('清理完成；测试命名空间内 Kafka/Doris 与临时数据一并删除，本地诊断文件保留。', flush=True)

    def preflight(self):
        nodes = self.get('get', 'nodes')['items']
        require(nodes and all(n['status']['nodeInfo']['kubeletVersion'] == 'v1.22.17' for n in nodes),
                '本用例固定验证 Kubernetes 1.22.17')
        versions = json.loads(run(['istioctl', '--context', self.args.context, 'version', '-o', 'json']).stdout)
        require(versions['meshVersion'] and all(v['Info']['version'] == '1.13.5' for v in versions['meshVersion']),
                '本用例固定验证 Istio 1.13.5')
        write_json(self.output / 'versions.json', {'nodes': nodes, 'istio': versions,
                                                  'test_proxy_image': self.proxy_image})
        names = ['observer', 'consumer', 'fixture', 'gateway-observer-v1.wasm']
        if 'coexistence' in self.selection['selected_groups']:
            names.extend(('rate-limiter-plugin.wasm', 'rate-limiter-counter-service'))
        if 'integration' in self.selection['selected_groups']:
            names.append('integration.test')
        for name in names:
            require((ROOT / 'dist' / name).is_file(), '请先执行 make build wasm k8s-test-build')

    def start_infrastructure(self):
        direct = getattr(self.args, 'observer_output_mode', 'kafka') == 'doris'
        partition_fault = 'deployment' in self.selection['selected_groups'] and not direct
        manifest = k8s_integration.infrastructure(self.namespace, partition_fault)
        if direct:
            manifest['items'] = [r for r in manifest['items'] if r['metadata']['name'] == 'llm-token-stats-doris']
        startup_timeout = getattr(self.args, 'startup_timeout_seconds', None)
        rollout_timeout = startup_timeout or 240
        if startup_timeout:
            for resource in manifest['items']:
                if resource['kind'] == 'Deployment' and resource['metadata']['name'] == 'llm-token-stats-doris':
                    container = resource['spec']['template']['spec']['containers'][0]
                    container['env'].append({'name': 'START_TIMEOUT', 'value': str(startup_timeout)})
        write_json(self.output / 'infrastructure.json', manifest)
        self.apply(manifest)
        for name in (('doris',) if direct else ('kafka', 'doris', 'kafka-secondary') if partition_fault else ('kafka', 'doris')):
            self.kubectl('-n', self.namespace, 'rollout', 'status', 'deployment/llm-token-stats-' + name,
                         f'--timeout={rollout_timeout}s', timeout=rollout_timeout + 15)
        def ready():
            try:
                raw = self.sql('SHOW BACKENDS;')
                return doris_backend_ready(raw)
            except subprocess.CalledProcessError:
                return False
        wait_for('Doris BE 就绪', ready, startup_timeout or 180)
        def kafka_ready():
            try:
                self.kafka('topics', '--list')
                return True
            except subprocess.CalledProcessError:
                return False
        if not direct:
            wait_for('Kafka 就绪', kafka_ready, 60)

    def build_images(self):
        self.image_tag = resolve_image_tag(ROOT)
        components = ['observer', 'consumer', 'fixture']
        if 'integration' in self.selection['selected_groups']:
            components.append('integration')
            k8s_integration.prepare_suite(ROOT, self.namespace)
        self.images = {name: 'llm-token-stats-' + name + ':' + self.image_tag
                       for name in components}
        write_json(self.output / 'images.json', {'image_tag': self.image_tag, 'images': self.images})
        for name, image in self.images.items():
            print('构建测试镜像：' + image, flush=True)
            dockerfile = ROOT / ('deploy/k8s-test/' + (name + '.Dockerfile' if name in ('fixture', 'integration') else 'binary.Dockerfile'))
            run(['docker', 'build', '--network=host', '--build-arg', 'COMPONENT=' + name,
                 '-f', str(dockerfile), '-t', image, str(ROOT / 'dist')],
                timeout=600, capture=False)
        # Import dependencies separately: kind otherwise exports the large Doris
        # image again whenever only one small test image changes.
        for images in ((*k8s_integration.IMAGES[:2], self.proxy_image), self.images.values()):
            run(['kind', 'load', 'docker-image', *images, '--name', self.args.kind_cluster],
                timeout=600, capture=False)

        if 'coexistence' in self.selection['selected_groups']:
            from k8s_coexistence import build_images
            build_images(self)

    def manifest(self):
        resources = []
        observer, consumer, credentials = cluster_configs(self.topic, self.group, self.database)
        observer['observer']['cluster_name'] = self.args.kind_cluster
        direct = getattr(self.args, 'observer_output_mode', 'kafka') == 'doris'
        if direct:
            del observer['kafka']
            observer['doris'] = copy.deepcopy(consumer['doris'])
            observer['observer'].update(output_mode='doris', doris_batch={'flush_interval_ms': 200})
        for name, config in (('observer', observer), ('consumer', consumer)):
            if direct and name == 'consumer':
                continue
            raw = self.kubectl('create', '--dry-run=client', '-f', 'deploy/' + name + '/' + name + '.yaml', '-o', 'json')
            for resource in decode_resources(raw):
                resource['metadata']['namespace'] = self.namespace
                if resource['kind'] in ('Deployment', 'StatefulSet'):
                    template = resource['spec']['template']
                    template['metadata']['annotations'] = {'proxy.istio.io/config': '{"concurrency":2}'}
                    spec = template['spec']
                    container = spec['containers'][0]
                    container.update(image=self.images[name], imagePullPolicy='IfNotPresent')
                    container['resources'] = {'requests': {'cpu': '50m', 'memory': '64Mi'},
                                              'limits': {'cpu': '1', 'memory': '256Mi'}}
                    container['env'] = [e for e in container.get('env', []) if e['name'] in ('POD_UID', 'LOG_LEVEL')]
                    if direct:
                        container['envFrom'] = [{'secretRef': {'name': 'llm-token-stats-observer-doris'}}]
                    container['volumeMounts'] = [v for v in container['volumeMounts'] if v['name'] in ('config','llm-token-stats-spool')]
                    spec['volumes'] = [v for v in spec['volumes'] if v['name'] == 'config']
                resources.append(resource)
            resources.append({'apiVersion': 'v1', 'kind': 'ConfigMap',
                              'metadata': {'name': 'llm-token-stats-' + name, 'namespace': self.namespace},
                              'data': {name + '.json': json.dumps(config, indent=2)}})
        resources.append({'apiVersion': 'v1', 'kind': 'Secret', 'type': 'Opaque',
                          'metadata': {'name': 'llm-token-stats-observer-doris' if direct else 'llm-token-stats-consumer-credentials', 'namespace': self.namespace},
                          'stringData': credentials})
        text = (ROOT / 'deploy/k8s-test/fixtures.yaml').read_text()
        text = text.replace('TEST_NAMESPACE', self.namespace).replace('TEST_FIXTURE_IMAGE', self.images['fixture'])
        resources.extend(decode_resources(self.kubectl('create', '--dry-run=client', '-f', '-',
                                                       '-o', 'json', input=text)))
        for resource in resources:
            resource['metadata'].setdefault('labels', {})[OWNER_KEY] = OWNER
        return {'apiVersion': 'v1', 'kind': 'List', 'items': resources}

    def pods(self, app):
        return self.get('-n', self.namespace, 'get', 'pods', '-l', 'app=' + app)['items']

    def gateway_snapshot(self):
        pods = self.get('-n', 'istio-system', 'get', 'pods', '-l', 'app=istio-ingressgateway')['items']
        return sorted([{'name': p['metadata']['name'], 'uid': p['metadata']['uid'],
                        'containers': [{'name': c['name'], 'restarts': c['restartCount']}
                                       for c in p['status'].get('containerStatuses', [])]} for p in pods],
                      key=lambda p: p['name'])

    def render_filter(self):
        pods = self.pods('llm-token-stats-wasm-gateway')
        require(len(pods) == 1, '测试网关必须恰有一个 Pod')
        self.gateway = pods[0]
        self.gateway_instance_id = self.namespace + '/' + self.gateway['metadata']['name']
        config = json.loads((ROOT / 'configs/gateway-observer.example.json').read_text())
        config['metrics_enabled'] = True  # Activation and Host gate assertions.
        config['accepted_request_hosts'] = ['wasm-verify.local']
        config['observer_cluster'] = 'outbound|9090||llm-token-stats-observer.' + self.namespace + '.svc.cluster.local'
        path = self.output / 'gateway-observer.json'
        write_json(path, config)
        output = self.output / 'envoyfilter.yaml'
        dns = 'llm-token-stats-observer.' + self.namespace + '.svc.cluster.local'
        run([sys.executable, 'scripts/render_gateway_filter.py', '--gateway-label', 'istio=' + self.namespace,
             '--gateway-namespace', self.namespace,
             '--config', str(path), '--wasm-url', 'http://' + dns + ':9093/wasm/gateway-observer-v1.wasm',
             '--wasm-cluster', 'outbound|9093||' + dns, '--enable', '--output', str(output)])
        resource = json.loads(self.kubectl('create', '--dry-run=client', '-f', str(output), '-o', 'json'))
        self.filter_name = resource['metadata']['name']
        resource['metadata'].setdefault('labels', {})[OWNER_KEY] = OWNER
        resource['spec']['workloadSelector']['labels'] = {'istio': self.namespace}
        # Only this owned test resource may override the production version guard.
        # Otherwise a 1.13.5 test would silently exercise a gateway without Wasm.
        for patch in resource['spec']['configPatches']:
            patch['match'].setdefault('proxy', {})['proxyVersion'] = '^' + re.escape(self.proxy_version) + '(-|$)'
        output.write_text(yaml_block(resource))
        write_json(self.output / 'envoyfilter.json', resource)
        self.apply(resource)
        return resource

    def dump(self, pod_name=None):
        return json.loads(run(['istioctl', '--context', self.args.context, 'proxy-config', 'all',
                               pod_name or self.gateway['metadata']['name'], '-n', self.namespace, '-o', 'json']).stdout)

    def wait_wasm(self, present=True, pod_name=None):
        def probe():
            dump = self.dump(pod_name)
            configs = wasm_configs(dump)
            return dump if bool(configs) == present else None
        dump = wait_for('网关已激活的 ECDS 订阅收敛', probe)
        if present:
            result = Reloader(self.args.context, self.namespace, self.filter_name).reload()
            write_json(self.output / 'ecds-loaded.json', result)
        return dump

    @contextlib.contextmanager
    def forwarding(self, pod_name=None, *, service='llm-token-stats-wasm-gateway'):
        # 让 kubectl 选择空闲端口，进程由本用例持有，退出时必定停止。
        log_path = self.output / ('port-forward.' + (pod_name or service) + '.log')
        with log_path.open('w') as log:
            process = subprocess.Popen([*self.kube, '-n', self.namespace, 'port-forward',
                                        '--address=127.0.0.1', 'pod/' + pod_name if pod_name else 'service/' + service, ':8080'],
                                       cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, text=True)
            try:
                def ready():
                    require(process.poll() is None, 'port-forward 启动失败，见 ' + str(log_path))
                    match = re.search(r'Forwarding from 127\.0\.0\.1:(\d+)', log_path.read_text())
                    return match.group(1) if match else None
                port = wait_for('port-forward', ready, 60)
                self.url = 'http://127.0.0.1:' + port
                self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                yield
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)

    def request(self, path, body=None, request_id=None, method=None, extra_headers=None):
        headers = {'Host': 'wasm-verify.local', 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + self.credential}
        if extra_headers:
            headers.update(extra_headers)
        if request_id:
            headers['x-request-id'] = request_id
            headers['x-client-request-id'] = request_id
        request = urllib.request.Request(self.url + path, headers=headers,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         method=method)
        with self.http.open(request, timeout=15) as response:
            return response.status, response.read(), response.headers

    def check_match(self, resource):
        wrong_selector = copy.deepcopy(resource)
        wrong_selector['spec']['workloadSelector']['labels'] = {'istio': 'no-such-verification-workload'}
        wrong_namespace = copy.deepcopy(resource)
        for patch in wrong_namespace['spec']['configPatches']:
            patch['match']['proxy']['metadata']['NAMESPACE'] = 'no-such-verification-namespace'
        for other in (wrong_selector, wrong_namespace):
            try:
                self.apply(other)
                self.wait_wasm(False)
                require(self.request('/healthz')[0] == 200, '未安装插件时业务健康请求失败')
            finally:
                self.apply(resource)
                restored = self.wait_wasm()
        write_json(self.output / 'config.final.json', restored)

    def check_workload_isolation(self, resource):
        before = self.get('-n', self.namespace, 'get', 'envoyfilter', self.filter_name)
        output = self.output / 'envoyfilter.canary.yaml'
        dns = 'llm-token-stats-observer.' + self.namespace + '.svc.cluster.local'
        run([sys.executable, 'scripts/render_gateway_filter.py',
             '--gateway-label', 'istio=canary-' + self.run_id, '--gateway-namespace', self.namespace,
             '--envoyfilter-name', 'llm-token-stats-envoyfilter-wasm-canary',
             '--config', str(self.output / 'gateway-observer.json'),
             '--wasm-url', 'http://' + dns + ':9093/wasm/gateway-observer-v1.wasm',
             '--wasm-cluster', 'outbound|9093||' + dns, '--output', str(output)])
        other = json.loads(self.kubectl('create', '--dry-run=client', '-f', str(output), '-o', 'json'))
        name = other['metadata']['name']
        require(name != self.filter_name, '不同工作负载必须使用不同的 EnvoyFilter 名称')
        other['metadata'].setdefault('labels', {})[OWNER_KEY] = OWNER
        try:
            self.apply(other)
            after = self.get('-n', self.namespace, 'get', 'envoyfilter', self.filter_name)
            require(before['metadata']['resourceVersion'] == after['metadata']['resourceVersion']
                    and before['spec'] == after['spec'], '第二个工作负载覆盖了原有过滤器')
            self.wait_wasm()
            write_json(self.output / 'workload-isolation.result.json', {
                'primary_name': self.filter_name, 'canary_name': name, 'primary_unchanged': True,
                'proxy_namespace_match': resource['spec']['configPatches'][0]['match']['proxy']['metadata']})
        finally:
            self.kubectl('-n', self.namespace, 'delete', 'envoyfilter', name, '--ignore-not-found')

    def requests(self, gateway_instance_id=None, output_name='requests.result.json'):
        results = []
        for scenario in ('json', 'sse', 'unknown'):
            body = {'model': 'fixture', 'stream': scenario != 'json',
                    'messages': [{'role': 'user', 'content': 'synthetic Kubernetes verification'}]}
            if scenario == 'unknown':
                body['test_case'] = 'missing_usage'
            request_id = str(uuid.uuid4())
            path = '/v1/chat/completions?source=wildcard-test' if scenario == 'json' else '/v1/chat/completions'
            status, payload, headers = self.request(path, body, request_id)
            require(status == 200, '模型请求失败')
            if scenario != 'json':
                require(b'data: [DONE]' in payload, 'SSE 响应不完整')
            results.append({'scenario': scenario, 'client_sent_x_request_id': request_id, 'logical_request_id': request_id, 'http_status': status,
                            'content_type': headers.get('Content-Type')})
        ids = ','.join("'" + r['logical_request_id'] + "'" for r in results)
        sql = ('SELECT logical_request_id,event_type,observation_id,usage_status,input_tokens,output_tokens,'
               'observation_status,usage_eligible,gateway_instance_id,producer_id,kafka_topic,route_name,'
               'service_id,provider_id,api_key_id,customer_id,mapping_status,customer_mapping_status,'
               'cluster_name,deployment_environment,request_host,mapping_version,customer_mapping_version,x_request_id,service_name '
               'FROM metering.events_raw WHERE logical_request_id IN (' + ids + ') ORDER BY logical_request_id,event_type;')

        def events():
            rows = [line.split('\t') for line in self.sql(sql).splitlines()]
            return rows if len(rows) >= 6 else None
        rows = wait_for('Kubernetes Consumer 写入 Doris', events, 90)
        producers = {p['metadata']['uid'] for p in self.pods('llm-token-stats-observer-spool')}
        validate_events(results, rows, gateway_instance_id or self.gateway_instance_id, producers, self.topic,
                        hashlib.sha256(self.credential.encode()).hexdigest())
        require(all(row[18] == self.args.kind_cluster for row in rows), '集群配置未固定')
        raw = self.sql('SELECT event_json FROM metering.events_raw WHERE logical_request_id IN (' + ids + ');')
        require(self.credential not in raw and '"api_key"' not in raw, '事件包含原始凭证')
        write_json(self.output / output_name, results)
        return results

    def check_gateway_scale(self):
        before = self.get('-n', self.namespace, 'get', 'envoyfilter', self.filter_name)
        self.kubectl('-n', self.namespace, 'scale', 'deployment/llm-token-stats-wasm-gateway', '--replicas=2')
        self.kubectl('-n', self.namespace, 'rollout', 'status', 'deployment/llm-token-stats-wasm-gateway',
                     '--timeout=180s', timeout=195)
        pods = self.pods('llm-token-stats-wasm-gateway')
        require(len(pods) == 2 and self.gateway['metadata']['uid'] in {p['metadata']['uid'] for p in pods},
                '扩容必须保留原网关并增加一个新副本')
        self.wait_wasm()
        results = []
        for pod in pods:
            name = pod['metadata']['name']
            with self.forwarding(pod_name=name):
                requests = self.requests(self.namespace + '/' + name, 'requests.' + name + '.json')
            results.append({'pod': name, 'instance_id': self.namespace + '/' + name, 'requests': requests})
        after = self.get('-n', self.namespace, 'get', 'envoyfilter', self.filter_name)
        require(before['metadata']['name'] == after['metadata']['name']
                and before['spec']['workloadSelector'] == after['spec']['workloadSelector'],
                '扩容重推不得改变资源名称或工作负载选择器')
        wait_for('扩容后 18 条事件消费完成', lambda: offsets_caught_up(
            self.kafka('consumer-groups', '--describe', '--group', self.group), self.topic, 18), 90)
        summary = {'replicas_before': 1, 'replicas_after': 2, 'explicit_ecds_reload': True,
                   'committed_events': 18, 'gateways': results}
        write_json(self.output / 'gateway-scale.result.json', summary)
        return summary

    def ignored_requests(self):
        def selected():
            raw = self.kubectl('-n', self.namespace, 'exec', self.gateway['metadata']['name'],
                               '-c', 'istio-proxy', '--', 'pilot-agent', 'request', 'GET',
                               'stats?filter=metering_requests_selected_total')
            values = re.findall(r'metering_requests_selected_total:\s+(\d+)', raw)
            require(bool(values), '网关 selected 计数不可读')
            return sum(int(value) for value in values)
        before = selected()
        results = []
        for method, path in [('GET', '/v1/chat/completions'), ('HEAD', '/v1/chat/completions'),
                             ('OPTIONS', '/v1/chat/completions'), ('PUT', '/v1/chat/completions'),
                             ('POST', '/v1/embeddings'), ('POST', '/v1/chat/completions/'),
                             ('POST', '/v1/chat/completions/extra'), ('GET', '/healthz')]:
            request_id = str(uuid.uuid4())
            try:
                status, _, _ = self.request(path, {'model': 'fixture', 'stream': False}, request_id, method)
            except urllib.error.HTTPError as error:
                status = error.code
                error.close()
            results.append({'method': method, 'path': path, 'http_status': status, 'x_request_id': request_id})
        after = selected()
        require(after == before, '非白名单请求触发了采集')
        ids = ','.join("'" + result['x_request_id'] + "'" for result in results)
        count = self.sql('SELECT COUNT(*) FROM metering.events_raw WHERE logical_request_id IN (' + ids + ');').strip()
        require(count == '0', '非白名单请求产生了事件')
        report = {'requests': results, 'selected_before': before, 'selected_after': after, 'event_count': 0}
        write_json(self.output / 'ignored-requests.result.json', report)
        return report

    def check_consumer(self):
        consumer = self.pods('llm-token-stats-consumer')
        require(len(consumer) == 1, '必须由一个独立 Kubernetes Consumer 消费')
        def committed():
            raw = self.kafka('consumer-groups', '--describe', '--group', self.group)
            return raw if offsets_caught_up(raw, self.topic) else None
        raw = wait_for('Kubernetes Consumer 消费位点提交', committed, 60)
        (self.output / 'consumer-offsets.txt').write_text(raw)
        origins = self.sql("SELECT COUNT(*) FROM metering.consumer_partition_origins WHERE group_id='"
                           + self.group + "' AND kafka_topic='" + self.topic + "';").strip()
        require(origins == '3', 'Consumer 分区起点记录不完整')
        receipts = self.sql("SELECT kafka_partition,MAX(next_offset) FROM metering.consumer_batch_receipts "
                            "WHERE kafka_topic='" + self.topic + "' GROUP BY kafka_partition;")
        require(sum(int(line.split('\t')[1]) for line in receipts.splitlines()) == 6,
                'Doris 可见的 Consumer 批次回执未覆盖全部事件')
        (self.output / 'consumer-receipts.txt').write_text(receipts)
        # kind 到 Compose 的连接有 SNAT，broker 所见 HOST 不能用于核对 Pod IP。
        # 实际停掉本次 K8s Consumer，确认该组随之变为 0 成员，再恢复并检查 1 成员。
        def group_state(state, members):
            text = self.kafka('consumer-groups', '--describe', '--group', self.group, '--state')
            rows = [line.split() for line in text.splitlines() if line.startswith(self.group + ' ')]
            return text if len(rows) == 1 and rows[0][-2:] == [state, str(members)] else None
        wait_for('独立 Consumer 消费组成员', lambda: group_state('Stable', 1), 60)
        try:
            print('核验 Consumer 归属：缩容 Kubernetes Consumer，等待消费组成员归零', flush=True)
            self.kubectl('-n', self.namespace, 'scale', 'deployment/llm-token-stats-consumer', '--replicas=0')
            empty = wait_for('Kubernetes Consumer 停止后消费组归零', lambda: group_state('Empty', 0), 90)
            (self.output / 'consumer-group.stopped.txt').write_text(empty)
        finally:
            self.kubectl('-n', self.namespace, 'scale', 'deployment/llm-token-stats-consumer', '--replicas=1')
        self.kubectl('-n', self.namespace, 'rollout', 'status', 'deployment/llm-token-stats-consumer',
                      '--timeout=180s', timeout=195)
        stable = wait_for('Kubernetes Consumer 恢复入组', lambda: group_state('Stable', 1), 60)
        (self.output / 'consumer-group.restored.txt').write_text(stable)
        wait_for('Consumer 恢复后已提交位点保持', committed, 60)
        restored = self.pods('llm-token-stats-consumer')
        restored = next(p for p in restored if not p['metadata'].get('deletionTimestamp'))
        return {'pod_name': restored['metadata']['name'], 'pod_uid': restored['metadata']['uid'],
                'initial_pod_uid': consumer[0]['metadata']['uid'], 'pod_ip': restored['status']['podIP'],
                'group_id': self.group, 'committed_events': 6,
                'members_with_k8s_consumer_stopped': 0, 'members_after_restore': 1}

    def verify_pods(self, gateway_replicas=1):
        pods = [p for p in self.get('-n', self.namespace, 'get', 'pods')['items']
                if p['metadata'].get('labels', {}).get('app') in
                ('llm-token-stats-observer-spool', 'llm-token-stats-consumer', 'llm-token-stats-collection-fixture', 'llm-token-stats-wasm-gateway')]
        app_count = 3 if getattr(self.args, 'observer_output_mode', 'kafka') == 'doris' else 4
        require(len(pods) == app_count + gateway_replicas, '测试 Pod 数量与 Observer/Consumer/fixture/网关副本数不符')
        for pod in pods:
            statuses = pod['status'].get('containerStatuses', [])
            require(statuses and all(s['ready'] and s['restartCount'] == 0 for s in statuses),
                    '测试 Pod 未 Ready 或曾重启：' + pod['metadata']['name'])
            spec = pod['spec']
            if pod['metadata']['labels'].get('app') == 'llm-token-stats-wasm-gateway':
                require(len(spec['containers']) == 1 and spec['containers'][0]['image'] == 'docker.io/' + self.proxy_image,
                        '采集网关必须使用指定的原始 ' + self.proxy_image + ' 镜像')
                require('wasm' not in json.dumps(spec.get('volumes', [])), '网关不得挂载 Wasm')
            if pod['metadata']['labels'].get('app') == 'llm-token-stats-observer-spool':
                digest = self.kubectl('-n', self.namespace, 'exec', pod['metadata']['name'], '-c', 'observer',
                                      '--', 'sha256sum', '/usr/share/metering/wasm/gateway-observer-v1.wasm').split()[0]
                require(digest == self.sha, 'Observer 副本内 Wasm 摘要不一致')
        # 从有 sidecar 的 fixture 经 STRICT mTLS 下载，验证 Service 实际提供的内容。
        fixture = self.pods('llm-token-stats-collection-fixture')[0]['metadata']['name']
        # Same-namespace probe: avoid wget's ndots/search lookups reaching an
        # unavailable external DNS server. Envoy keeps its full Service URI.
        url = 'http://llm-token-stats-observer:9093/wasm/gateway-observer-v1.wasm'
        # 二进制结果不经文本解码，避免改变校验内容。
        data = subprocess.run([*self.kube, '-n', self.namespace, 'exec', fixture, '-c', 'fixture', '--',
                               'wget', '-qO-', url], cwd=ROOT, check=True, capture_output=True, timeout=15).stdout
        require(hashlib.sha256(data).hexdigest() == self.sha, '通过 mTLS 下载的 Wasm 摘要不一致')
        write_json(self.output / 'pods.result.json', pods)

    def verify_infrastructure(self):
        pods = self.pods('llm-token-stats-kafka') + self.pods('llm-token-stats-doris')
        require(len(pods) == (1 if getattr(self.args, 'observer_output_mode', 'kafka') == 'doris' else 2), 'Kafka / Doris Pod 数量错误')
        for pod in pods:
            statuses = pod['status'].get('containerStatuses', [])
            require(statuses and all(s['ready'] and s['restartCount'] == 0 for s in statuses),
                    'Kafka / Doris 在测试期间重启或未就绪：' + pod['metadata']['name'])
        write_json(self.output / 'infrastructure.result.json', pods)

    def diagnostics(self):
        commands = {'pods.json': ['get', 'pods', '-o', 'json'], 'events.txt': ['get', 'events'],
                    'describe.txt': ['describe', 'pods']}
        for filename, command in commands.items():
            with contextlib.suppress(Exception):
                (self.output / filename).write_text(self.kubectl('-n', self.namespace, *command))
        for name in ('llm-token-stats-observer', 'llm-token-stats-consumer', 'llm-token-stats-collection-fixture', 'llm-token-stats-wasm-gateway',
                     'llm-token-stats-kafka', 'llm-token-stats-doris', 'llm-token-stats-e2e-observer', 'llm-token-stats-e2e-consumer', 'llm-token-stats-e2e-fixture'):
            with contextlib.suppress(Exception):
                (self.output / (name + '.log')).write_text(self.kubectl(
                    '-n', self.namespace, 'logs', ('statefulset/' if name.endswith('-observer') else 'deployment/') + name, '--all-containers=true', '--tail=100'))

    def prepare_mesh(self):
        self.topic, self.group = isolated_names(self.run_id)
        placement = ['--replica-assignment', '1,2,1'] if 'deployment' in self.selection['selected_groups'] else ['--partitions','3','--replication-factor','1']
        direct = getattr(self.args, 'observer_output_mode', 'kafka') == 'doris'
        if not direct:
            self.kafka('topics', '--create', '--topic', self.topic, *placement,
                       '--config', 'retention.ms=86400000')
        for name in MIGRATIONS:
            self.sql((ROOT / 'migrations/doris/metering' / name).read_text())
        manifest = self.manifest()
        write_json(self.output / 'resources.json', manifest)
        self.apply(manifest)
        for name in ('llm-token-stats-observer', 'llm-token-stats-consumer', 'llm-token-stats-collection-fixture', 'llm-token-stats-wasm-gateway'):
            if direct and name.endswith('-consumer'):
                continue
            print('等待 Kubernetes 工作负载就绪：' + name, flush=True)
            self.kubectl('-n', self.namespace, 'rollout', 'status', ('statefulset/' if name.endswith('-observer') else 'deployment/') + name,
                          '--timeout=180s', timeout=195)
        resource = self.render_filter()
        self.wait_wasm()
        return resource

    @contextlib.contextmanager
    def paused_workload(self, component):
        # Signal sent inside a PID namespace can be ignored by PID 1. Pause
        # exactly the broker container belonging to this run from its kind node.
        name = 'llm-token-stats-' + component
        pod, = self.pods(name)
        container, = [c for c in pod['status']['containerStatuses'] if c['name'] == name]
        runtime, cid = container['containerID'].split('://', 1)
        require(runtime == 'containerd' and re.fullmatch('[0-9a-f]{64}', cid), '未知容器运行时')
        command = ['docker', 'exec', pod['spec']['nodeName'], 'ctr', '-n', 'k8s.io', 'tasks']
        run([*command, 'pause', cid])
        try:
            yield
        finally:
            run([*command, 'resume', cid])

    def check_direct(self):
        app = 'llm-token-stats-observer-spool'
        pods = self.pods(app)
        workload = 'statefulset/llm-token-stats-observer'
        require(not self.pods('llm-token-stats-kafka') and not self.pods('llm-token-stats-consumer'),
                '直写用例必须在无 Kafka 和 Consumer 的命名空间运行')

        def pending():
            total = 0
            for pod in self.pods(app):
                metrics = self.kubectl('-n', self.namespace, 'exec', pod['metadata']['name'], '-c', 'observer',
                                       '--', 'wget', '-qO-', 'http://127.0.0.1:9091/metrics')
                match = re.search(r'^metering_spool_doris_pending_events (\d+)$', metrics, re.M)
                if not match:
                    return -1
                total += int(match[1])
            return total

        def traffic(count):
            ids = [str(uuid.uuid4()) for _ in range(count)]
            with self.forwarding():
                for request_id in ids:
                    status, _, _ = self.request('/v1/chat/completions', {'model': 'fixture', 'stream': False,
                                                'messages': [{'role': 'user', 'content': 'direct spool test'}]}, request_id)
                    require(status == 200, 'Doris 停写时业务失败')
            return ids

        def received(ids):
            quoted = ','.join("'" + value + "'" for value in ids)
            return self.sql('SELECT logical_request_id,event_type FROM metering.events_raw WHERE kafka_topic IS NULL '
                            'AND observer_source_id IS NOT NULL AND logical_request_id IN (' + quoted + ');').splitlines()

        def expected(ids):
            return sorted(i + '\t' + t for i in ids for t in ('request_started', 'usage_observed'))

        steady = traffic(3)
        wait_for('直写明细可见', lambda: sorted(received(steady)) == expected(steady), 120)
        wait_for('直写本地队列清空', lambda: pending() == 0, 90)
        with self.paused_workload('doris'):
            outage = traffic(3)
            wait_for('Doris 停写期间六条事件落盘', lambda: pending() == 6, 60)
            self.kubectl('-n', self.namespace, 'delete', 'pod', *[p['metadata']['name'] for p in pods])
            self.kubectl('-n', self.namespace, 'rollout', 'status', workload, '--timeout=180s')
            require({p['metadata']['uid'] for p in pods}.isdisjoint(p['metadata']['uid'] for p in self.pods(app)),
                    'Observer Pod 未替换')
            wait_for('原卷积压跨 Pod 恢复', lambda: pending() == 6, 60)
        wait_for('Doris 恢复后逐条补齐', lambda: sorted(received(outage)) == expected(outage), 180)
        wait_for('补发后直写队列清空', lambda: pending() == 0, 90)
        quoted = ','.join("'" + value + "'" for value in steady + outage)
        usage = self.sql('SELECT COUNT(*),SUM(input_tokens),SUM(output_tokens) FROM metering.usage_effective '
                         'WHERE logical_request_id IN (' + quoted + ');').strip()
        require(usage == '6\t60\t24', '直写有效用量不匹配：' + usage)
        notifications = self.sql('SELECT COUNT(*) FROM metering.summary_dirty_notifications '
                                 "WHERE reason='INGEST' AND kafka_topic IS NULL;").strip()
        require(int(notifications) > 0, '缺少直写汇总通知')
        return {'direct_ingestion': {'forwarded_requests': 6, 'recovered_events': 6,
                                     'input_tokens': 60, 'output_tokens': 24,
                                     'notifications': int(notifications)}}

    def check_spool_recovery(self):
        app = 'llm-token-stats-observer-spool'
        pods = self.pods(app)
        old_uids = {p['metadata']['uid'] for p in pods}

        def pending():
            total = 0
            for pod in self.pods(app):
                metrics = self.kubectl('-n', self.namespace, 'exec', pod['metadata']['name'], '-c', 'observer',
                                       '--', 'wget', '-qO-', 'http://127.0.0.1:9091/metrics')
                match = re.search(r'^metering_spool_pending_events (\d+)$', metrics, re.M)
                require(match, '缺少待发记录指标')
                total += int(match[1])
            return total

        wait_for('故障前积压清空', lambda: pending() == 0, 60)

        def traffic(count):
            ids = [str(uuid.uuid4()) for _ in range(count)]
            with self.forwarding():
                for request_id in ids:
                    status, _, _ = self.request('/v1/chat/completions', {'model': 'fixture', 'stream': False,
                                                'messages': [{'role': 'user', 'content': 'spool test'}]}, request_id)
                    require(status == 200, 'Kafka 不可写时业务失败')
            return ids

        def received(ids):
            quoted = ','.join("'" + value + "'" for value in ids)
            return self.sql('SELECT logical_request_id,event_type FROM metering.events_raw WHERE logical_request_id IN (' + quoted + ');').splitlines()

        with self.paused_workload('kafka-secondary'):
            partial = traffic(24)
            wait_for('单分区故障时健康分区仍投递', lambda: pending() > 0 and 0 < len(received(partial)) < 48, 90)
        wait_for('单分区恢复后补齐', lambda: sorted(received(partial)) == sorted(i + '\t' + t for i in partial for t in ('request_started','usage_observed')), 180)
        wait_for('单分区积压清空', lambda: pending() == 0, 60)
        with self.paused_workload('kafka-secondary'), self.paused_workload('kafka'):
            ids = traffic(3)
            wait_for('六条采集事件刷盘', lambda: pending() == 6, 60)
            self.kubectl('-n', self.namespace, 'delete', 'pod', *[p['metadata']['name'] for p in pods])
            self.kubectl('-n', self.namespace, 'rollout', 'status', 'statefulset/llm-token-stats-observer', '--timeout=180s')
            require(old_uids.isdisjoint(p['metadata']['uid'] for p in self.pods(app)), 'Observer Pod 未替换')
            wait_for('新 Pod 接回原卷积压', lambda: pending() == 6, 60)
        wait_for('恢复后六条事件全部写入 Doris', lambda: sorted(received(ids)) == sorted(i + '\t' + t for i in ids for t in ('request_started','usage_observed')), 180)
        wait_for('补发后积压清空', lambda: pending() == 0, 60)
        return ids

    def check_spool_capacity(self):
        name = 'llm-token-stats-observer'
        limited = name + '-limited'
        data = self.get('-n', self.namespace, 'get', 'configmap', name)['data']
        cfg = json.loads(data['observer.json'])
        cfg['observer']['spool_max_bytes'] = 1
        self.apply({'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': limited, 'namespace': self.namespace},
                    'data': {'observer.json': json.dumps(cfg)}})

        def use_config(config):
            patch = {'spec': {'template': {'spec': {'volumes': [{'name': 'config', 'configMap': {'name': config}}]}}}}
            self.kubectl('-n', self.namespace, 'patch', 'statefulset', name, '-p', json.dumps(patch))
            self.kubectl('-n', self.namespace, 'rollout', 'status', 'statefulset/' + name, '--timeout=180s', timeout=195)

        def dropped():
            total = 0
            for pod in self.pods(name + '-spool'):
                raw = self.kubectl('-n', self.namespace, 'exec', pod['metadata']['name'], '-c', 'observer',
                                   '--', 'wget', '-qO-', 'http://127.0.0.1:9091/metrics')
                match = re.search(r'^metering_producer_dropped_total (\d+)$', raw, re.M)
                total += int(match[1]) if match else 0
            return total

        try:
            use_config(limited)
            with self.forwarding():
                for _ in range(3):
                    status, _, _ = self.request('/v1/chat/completions', {'model': 'fixture', 'stream': False,
                                                'messages': [{'role': 'user', 'content': 'quota test'}]}, str(uuid.uuid4()))
                    require(status == 200, '待发磁盘额度不足影响业务')
            wait_for('六条未刷盘事件被计数', lambda: dropped() == 6, 60)
        finally:
            use_config(name)
        return {'dropped_events': 6, 'forwarded_requests': 3}

    def check_deployment(self, resource):
        with self.forwarding():
            self.check_match(resource)
            self.check_workload_isolation(resource)
            results = self.requests()
            ignored = self.ignored_requests()
        consumer = self.check_consumer()
        print('验证同一 EnvoyFilter 自动覆盖扩容后的网关副本', flush=True)
        gateway_scaling = self.check_gateway_scale()
        recovered = self.check_spool_recovery()
        capacity = self.check_spool_capacity()
        return {'spool_capacity': capacity, 'spool_recovered': recovered, 'consumer': consumer, 'requests': results, 'ignored_requests': ignored,
                'gateway_scaling': gateway_scaling}

    def run_group(self, summary, group, check):
        summary['groups'][group] = 'running'
        if group == 'integration':
            summary['integration']['status'] = 'running'
        write_json(self.output / 'result.json', summary)
        try:
            summary.update(check())
        except BaseException:
            summary['groups'][group] = 'failed'
            if group == 'integration':
                summary['integration']['status'] = 'failed'
            raise
        summary['groups'][group] = 'passed'
        write_json(self.output / 'result.json', summary)

    def run_selected_groups(self, summary):
        groups = self.selection['selected_groups']
        if set(groups) & {'deployment', 'ecds', 'coexistence'}:
            resource = self.prepare_mesh()
            summary.update(kafka_topic=self.topic, doris_database=self.database)
            if 'deployment' in groups:
                if getattr(self.args, 'observer_output_mode', 'kafka') == 'doris':
                    self.run_group(summary, 'deployment', self.check_direct)
                    return
                self.run_group(summary, 'deployment', lambda: self.check_deployment(resource))
            if 'ecds' in groups:
                from k8s_ecds import checks
                self.run_group(summary, 'ecds', lambda: {'ecds_faults': checks(self, resource)})
            if 'coexistence' in groups:
                from k8s_coexistence import checks
                self.run_group(summary, 'coexistence', lambda: {'coexistence': checks(self)})
            self.verify_pods(gateway_replicas=2 if set(groups) & {'deployment', 'coexistence'} else 1)
        if 'integration' in groups:
            self.run_group(summary, 'integration', lambda: {'integration': k8s_integration.run_suite(
                self, ROOT, MIGRATIONS, render_sql, self.selection['selected_tests'])})

    def test(self):
        self.run_id = uuid.uuid4().hex[:12]
        self.database = 'metering_k8s_' + self.run_id
        self.credential = 'synthetic-' + uuid.uuid4().hex
        self.output = self.base / self.run_id
        self.output.mkdir(parents=True)
        summary = {'status': 'running', 'context': self.args.context, 'namespace': self.namespace,
                   'test_proxy_image': self.proxy_image, **self.selection,
                   'groups': {group: 'pending' if group in self.selection['selected_groups'] else 'not_selected'
                              for group in TEST_GROUPS},
                   'integration': {'status': 'pending' if 'integration' in self.selection['selected_groups']
                                   else 'not_selected'}}
        if 'coexistence' in self.selection['selected_groups']:
            summary['coexistence_mode'] = 'quota-management-only' if getattr(self.args, 'quota_management_only', False) else 'full'
        write_json(self.output / 'result.json', summary)
        print('本地 Kubernetes / Istio 测试；诊断目录：' + str(self.output), flush=True)
        print('执行范围：' + json.dumps(self.selection, ensure_ascii=False), flush=True)
        namespace_created = False
        try:
            self.preflight()
            self.build_images()
            self.sha = hashlib.sha256((ROOT / 'dist/gateway-observer-v1.wasm').read_bytes()).hexdigest()
            summary.update(image_tag=self.image_tag, images=self.images, wasm_sha256=self.sha,
                           cluster_name=self.args.kind_cluster, deployment_environment='stg',
                           lookup_implementation='synthetic')
            self.cleanup()
            before = self.gateway_snapshot()
            write_json(self.output / 'existing-gateway-before.json', before)
            self.apply({'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {
                'name': self.namespace, 'labels': {'istio-injection': 'enabled', OWNER_KEY: OWNER},
                'annotations': {RUN_KEY: self.run_id}}})
            namespace_created = True
            write_json(self.state_file, {'context': self.args.context, 'namespace': self.namespace,
                                         'run_id': self.run_id})
            self.start_infrastructure()
            self.run_selected_groups(summary)
            self.verify_infrastructure()
            after = self.gateway_snapshot()
            write_json(self.output / 'existing-gateway-after.json', after)
            require(before == after, '既有 istio-system 网关身份或重启次数发生变化')
            summary.update(status='passed', existing_gateway_unchanged=True)
            write_json(self.output / 'result.json', summary)
            print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
            print('PASS：' + ('全量 E2E' if self.selection['scope'] == 'full' else '所选 E2E') + ' 全部通过', flush=True)
            print('测试资源已保留；清理：make k8s-clean', flush=True)
        except BaseException:
            if namespace_created:
                self.diagnostics()
            summary['status'] = 'failed'
            write_json(self.output / 'result.json', summary)
            print('FAIL：诊断已保留，修复后可重跑或执行 make k8s-clean', file=sys.stderr)
            raise


def main(argv=None, *, action=None):
    parser = argparse.ArgumentParser(description=__doc__)
    if action is None:
        parser.add_argument('action', choices=['test', 'cleanup'])
    else:
        parser.set_defaults(action=action)
    parser.add_argument('--context', default='kind-kind')
    parser.add_argument('--kind-cluster', default='kind')
    parser.add_argument('--namespace', type=namespace_name, default='metering-wasm-verify')
    parser.add_argument('--proxy-version', choices=['1.13.5'], default='1.13.5',
                        help='仅指定隔离测试的数据平面版本，不修改控制面和既有网关')
    parser.add_argument('--test', dest='tests', action='append', default=[], metavar='TestXxx',
                        help='精确选择 Go 顶层用例，可重复指定；运行其全部子用例')
    parser.add_argument('--group', dest='groups', action='append', default=[], choices=TEST_GROUPS,
                        help='选择专项组，可重复指定；integration 表示全部 Go 集成用例')
    parser.add_argument('--observer-output-mode', choices=['kafka', 'doris'], default='kafka')
    parser.add_argument('--list-tests', action='store_true', help='仅列出 Go 顶层用例和专项组，不构建或连接集群')
    parser.add_argument('--startup-timeout-seconds', type=int, help='覆盖 Doris/Kafka 的启动等待时间')
    parser.add_argument('--rate-limiter-upgrade-image', help='共存专项使用的本地旧发行包镜像')
    parser.add_argument('--quota-management-only', action='store_true',
                        help='coexistence 仅运行配额管理、真实扣减及依赖故障的定向用例，冷启动双插件')
    args = parser.parse_args(argv)
    if args.quota_management_only and (args.groups != ['coexistence'] or args.rate_limiter_upgrade_image):
        parser.error('--quota-management-only 只用于 coexistence，且不能组合旧镜像升级')
    if 'coexistence' in args.groups and (args.groups != ['coexistence'] or args.tests):
        parser.error('coexistence 单独执行，使用 1.13.5 测试代理')
    if args.rate_limiter_upgrade_image and 'coexistence' not in args.groups:
        parser.error('--rate-limiter-upgrade-image 只用于 coexistence')
    if args.action != 'test' and (args.tests or args.groups or args.list_tests):
        parser.error('筛选和列举参数仅用于 test，清理只需指定相同的集群与命名空间')
    if args.startup_timeout_seconds is not None and args.startup_timeout_seconds < 1:
        parser.error('--startup-timeout-seconds 必须为正整数')
    if args.observer_output_mode == 'doris' and (args.groups not in (['deployment'], ['coexistence'])
                                                 or args.tests or args.action != 'test'):
        parser.error('Doris 直写使用 --observer-output-mode doris --group deployment 或 --group coexistence')
    if args.list_tests:
        if args.tests or args.groups:
            parser.error('--list-tests 不与 --test 或 --group 同用')
        print('专项组：' + ', '.join(TEST_GROUPS))
        print('Go 顶层用例：')
        for name in sorted(k8s_integration.discover_tests(ROOT)):
            print('  ' + name)
        return 0
    if not re.fullmatch(r'[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*', args.kind_cluster) or args.context != 'kind-' + args.kind_cluster:
        parser.error('本用例只操作指定 kind 集群，--context 必须为 kind-<kind-cluster>')
    try:
        harness = Harness(args)
    except ValueError as error:
        parser.error(str(error))
    def interrupted(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupted)
    try:
        if args.action == 'test':
            harness.test()
        else:
            harness.cleanup()
    except KeyboardInterrupt:
        print('已中断；可使用清理脚本移除保留的测试资源。', file=sys.stderr)
        return 130
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            print(error.stderr, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
