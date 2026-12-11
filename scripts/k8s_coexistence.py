"""在隔离 Istio 网关验证限流与采集共存、独立故障及限流原地升级。"""

import copy
import hashlib
import json
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from types import SimpleNamespace

from k8s_collection import ROOT, decode_resources, require, run, wait_for, walk, write_json
from package_distribution import RATE_LIMITER_WASM, RUNTIME_IMAGES, build_counter_image
from reload_gateway_filter import Reloader

COUNTER = 'rate-limiter-counter-service'
REDIS = 'rate-limiter-redis'
LIMITER = 'rate-limiter-plugin'
LIMITER_EXTENSION = 'rate-limiter-wasm'
OBSERVER = 'llm-token-stats-observer'
GATEWAY = 'llm-token-stats-wasm-gateway'
FIXTURE = 'llm-token-stats-collection-fixture'


def build_images(h):
    h.images['counter-service'] = f'llm-token-stats-counter-service:{h.image_tag}-coexistence'
    build_counter_image(SimpleNamespace(platform='linux/amd64', build_network='host'), h.images['counter-service'])
    redis = RUNTIME_IMAGES['redis']
    if run(['docker', 'image', 'inspect', redis], check=False).returncode:
        run(['docker', 'pull', redis], timeout=180, capture=False)
    images = [h.images['counter-service'], redis]
    if h.args.rate_limiter_upgrade_image:
        images.append(h.args.rate_limiter_upgrade_image)
    run(['kind', 'load', 'docker-image', *images, '--name', h.args.kind_cluster], timeout=240, capture=False)


def checks(h):
    ns = h.namespace
    selector = {'istio': ns}
    observer = h.get('-n', ns, 'get', 'envoyfilter', h.filter_name)
    observer = {key: observer[key] for key in ('apiVersion', 'kind', 'metadata', 'spec')}
    observer['metadata'] = {'name': h.filter_name, 'namespace': ns}
    previous_image = h.args.rate_limiter_upgrade_image
    current_image = h.images['counter-service']
    results = {}

    def record(name, requests):
        results[name] = requests
        write_json(h.output / 'coexistence.json', results)
        print(f'PASS {name}: {len(requests)} 个网关请求', flush=True)

    def render(image, wasm):
        with tempfile.TemporaryDirectory(dir=h.output) as path:
            run(['go', '-C', str(ROOT), 'run', '-buildvcs=false',
                 './cmd/render-rate-limiter-manifests', '--namespace', ns,
                 '--gateway-namespace', ns, '--gateway-label', f'istio={ns}',
                 '--image', image, '--wasm', str(wasm), '--output', path], timeout=120)
            resources = {}
            for suffix in ('redis', 'counter-service-deployment', 'plugin-envoyfilter'):
                rendered = Path(path) / 'deploy/istio' / f'rate-limiter-{suffix}.yaml'
                for obj in decode_resources(h.kubectl('create', '--dry-run=client', '-f', str(rendered), '-o', 'json')):
                    resources[obj['kind'], obj['metadata']['name']] = obj
            return resources

    def host_scope(resource, hosts):
        resource = copy.deepcopy(resource)
        patch = next(p for p in resource['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
        config = patch['patch']['value']['typed_config']['config']['configuration']
        lines = config['value'].splitlines()
        index = next(i for i, line in enumerate(lines) if line.startswith('accepted_request_hosts:'))
        if hosts is None:
            # Historical releases used every host when their domains field was absent.
            del lines[index]
        else:
            lines[index] = 'accepted_request_hosts: ' + json.dumps(hosts)
        config['value'] = '\n'.join(lines) + '\n'
        return resource

    def rollout(workload):
        h.kubectl('-n', ns, 'rollout', 'status', workload, '--timeout=180s', timeout=190)

    def scale(workload, replicas, app=None):
        h.kubectl('-n', ns, 'scale', workload, f'--replicas={replicas}')
        if replicas:
            rollout(workload)
        else:
            wait_for(workload + ' 停机', lambda: not h.pods(app), 90)

    def remove_filter(name):
        h.kubectl('-n', ns, 'delete', 'envoyfilter', name)

    def limit(max_concurrent):
        value = {'service': f'{ns}/{FIXTURE}', 'port': 8081, 'api_key': '',
                 'enabled': True, 'max_concurrent': max_concurrent}
        with h.forwarding(service=COUNTER):
            request = urllib.request.Request(h.url + '/config', method='PUT', data=json.dumps(value).encode(),
                                             headers={'Content-Type': 'application/json'})
            with h.http.open(request, timeout=10) as response:
                require(response.status == 200, '配置限流规则失败')

    def upstream_hits():
        return int(h.kubectl('-n', ns, 'exec', 'deployment/' + FIXTURE, '-c', 'fixture', '--',
                             'wget', '-qO-', 'http://127.0.0.1:8081/test/coexistence-hits'))

    def traffic(pod, expected, observed=False, user=None):
        identifier = str(uuid.uuid4())
        before = upstream_hits()
        with h.forwarding(pod):
            started = time.monotonic()
            try:
                status, _, headers = h.request('/v1/chat/completions',
                    {'model': 'fixture', 'test_case': 'coexistence',
                     'messages': [{'role': 'user', 'content': 'coexistence'}]}, identifier,
                    extra_headers={'user-id': user} if user is not None else None)
            except urllib.error.HTTPError as exc:
                status, headers = exc.code, exc.headers
                exc.close()
            except TimeoutError as exc:
                raise RuntimeError(f'{pod}: 业务 HTTP 请求超时，预期 {expected}') from exc
            elapsed = time.monotonic() - started
        require(status == expected, f'{pod}: 预期 HTTP {expected}，实际 HTTP {status}')
        require(bool(headers.get('x-test-body-sha256')) == (status == 200), '业务上游标记与预期不符')
        upstream_requests = upstream_hits() - before
        require(upstream_requests == int(expected == 200), f'模型上游请求数不符：{upstream_requests}')
        if observed:
            def row():
                value = h.sql('SELECT http_status,usage_status,input_tokens,output_tokens,usage_eligible '
                              'FROM metering.events_raw WHERE event_type="usage_observed" '
                              f'AND logical_request_id="{identifier}";').strip()
                return value if value else None
            expected_row = f'{expected}\tunknown\tNULL\tNULL\t0' if expected in (400, 429) else '200\tknown\t10\t4\t1'
            require(wait_for('Doris 可见当前请求', row, 90) == expected_row, '采集状态或用量与实际响应不符')
        return {'pod': pod, 'request_id': identifier, 'status': status, 'elapsed_seconds': round(elapsed, 3),
                'upstream_requests': upstream_requests}

    def expect_filter_order(pods, observer_name, limiter_name):
        expected = ['envoy.filters.http.ext_authz']
        if observer_name:
            expected.append(observer_name)
        if limiter_name:
            expected.append(limiter_name)
        expected.append('envoy.filters.http.router')
        for pod in pods:
            def ordered():
                dump = h.dump(pod)
                active = [v['active_state'] for v in walk(dump) if 'active_state' in v]
                chains = [[f['name'] for f in node['http_filters']] for node in walk(active)
                          if 'http_filters' in node]
                for chain in chains:
                    if 'envoy.filters.http.ext_authz' not in chain:
                        continue
                    chosen = [name for name in chain if name in expected or name == LIMITER_EXTENSION
                              or name.startswith(('llm-token-stats-ecds-', 'llm-token-stats-rate-limiter-ecds-'))]
                    if chosen == expected:
                        return chain
                return None
            write_json(h.output / ('chain-' + pod + '.json'),
                       wait_for('活动监听器按预期加载过滤器', ordered, 60))

    def set_wasm_conversion(conversion):
        image = 'docker.io/' + h.proxy_image
        patch = {'spec': {'template': {'spec': {'containers': [
            {'name': 'istio-proxy', 'image': image, 'env': [
                {'name': 'ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION', 'value': conversion}]}]}}}}
        h.kubectl('-n', ns, 'patch', 'deployment', GATEWAY, '-p', json.dumps(patch))
        rollout('deployment/' + GATEWAY)
        pods = sorted(p['metadata']['name'] for p in h.pods(GATEWAY) if not p['metadata'].get('deletionTimestamp'))
        require(len(pods) == 2, '共存测试需要两个网关副本')
        return pods

    def reload_limiter():
        return Reloader(h.args.context, ns, LIMITER, rate_limiter=True).reload()['discovery_name']

    def wait_policy_denial(pods):
        # Real policy denials prove the extension is active on each replica.
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            outcomes = []
            for pod in pods:
                with h.forwarding(pod):
                    try:
                        h.request('/v1/chat/completions', {'model': 'fixture'})
                    except urllib.error.HTTPError as exc:
                        outcomes.append(exc.code)
                        exc.close()
                    else:
                        outcomes.append(200)
            if outcomes == [429] * len(pods):
                return
            time.sleep(2)
        raise RuntimeError('并发规则尚未在所有网关副本生效')

    h.kubectl('-n', ns, 'create', 'secret', 'generic', REDIS + '-secret',
              '--from-literal=redis-password=' + uuid.uuid4().hex)
    current = render(current_image, RATE_LIMITER_WASM)
    baseline = current
    if previous_image:
        with tempfile.TemporaryDirectory(dir=h.output) as directory:
            wasm = Path(directory) / RATE_LIMITER_WASM.name
            with wasm.open('wb') as output:
                subprocess.run(['docker', 'run', '--rm', '--entrypoint', 'cat', previous_image,
                                '/root/rate-limiter-plugin.wasm'], stdout=output, check=True, timeout=30)
            baseline = render(current_image, wasm)
            baseline['Deployment', COUNTER]['spec']['template']['spec']['containers'][0]['image'] = previous_image
    for key, obj in baseline.items():
        if key[0] == 'Deployment':
            obj['spec']['template']['metadata'].setdefault('annotations', {})['sidecar.istio.io/inject'] = 'false'
        if key[0] != 'EnvoyFilter':
            h.apply(obj)
    for app in (REDIS, COUNTER):
        rollout('deployment/' + app)

    rule_pvc = h.get('-n', ns, 'get', 'pvc', REDIS + '-pvc')['metadata']['uid']
    limiter = current['EnvoyFilter', LIMITER]
    previous_filter = baseline['EnvoyFilter', LIMITER]
    require(observer['spec']['workloadSelector']['labels'] == limiter['spec']['workloadSelector']['labels'] == selector,
            '两个插件的网关选择器不同')
    remove_filter(h.filter_name)
    h.kubectl('-n', ns, 'patch', 'statefulset', OBSERVER, '-p', json.dumps({
        'spec': {'template': {'spec': {'containers': [{'name': 'observer', 'env': [
            {'name': 'TOKEN_QUOTA_REDIS_ADDR', 'value': REDIS + ':6379'},
            {'name': 'REDIS_PASSWORD', 'valueFrom': {'secretKeyRef': {
                'name': REDIS + '-secret', 'key': 'redis-password'}}}]}]}}}}))
    rollout('statefulset/' + OBSERVER)
    scale('deployment/' + GATEWAY, 2)
    if previous_image:
        # The historical Wasm imports proc_exit from its command-mode toolchain.
        # Establish the old policy on its original proxy before upgrading.
        pods = set_wasm_conversion('true')
        h.apply(host_scope(previous_filter, None))
        limit(0)
        wait_policy_denial(pods)
        expect_filter_order(pods, None, LIMITER_EXTENSION)
        record('old_release', [traffic(pod, 429) for pod in pods])
        old_uid = h.get('-n', ns, 'get', 'envoyfilter', LIMITER)['metadata']['uid']
        workload = current['Deployment', COUNTER]
        workload['spec']['template']['metadata'].setdefault('annotations', {})['sidecar.istio.io/inject'] = 'false'
        h.apply(workload)
        rollout('deployment/' + COUNTER)
        h.apply(limiter)
        pods = set_wasm_conversion('false')
        require(h.get('-n', ns, 'get', 'envoyfilter', LIMITER)['metadata']['uid'] == old_uid,
                '升级重建了限流 EnvoyFilter')
        require(h.get('-n', ns, 'get', 'pvc', REDIS + '-pvc')['metadata']['uid'] == rule_pvc, '升级重建了 Redis PVC')
        actual = h.kubectl('-n', ns, 'exec', 'deployment/' + COUNTER, '--', 'sha256sum',
                          '/root/rate-limiter-plugin.wasm').split()[0]
        require(actual == hashlib.sha256(RATE_LIMITER_WASM.read_bytes()).hexdigest(), '升级后的镜像与独立 Wasm 不一致')
    else:
        h.apply(limiter)
        limit(0)
        pods = sorted(p['metadata']['name'] for p in h.pods(GATEWAY))
        require(len(pods) == 2, '共存测试需要两个网关副本')
    h.apply(observer)
    active_observer = Reloader(h.args.context, ns, h.filter_name).reload()['discovery_name']
    active_limiter = reload_limiter()
    wait_policy_denial(pods)
    expect_filter_order(pods, active_observer, active_limiter)
    record('limiter_first', [traffic(pod, 429, observed=True) for pod in pods])
    if previous_image:
        results['in_place_upgrade'] = {'filter_uid': old_uid, 'redis_pvc_uid': rule_pvc, 'wasm_sha256': actual}
        write_json(h.output / 'coexistence.json', results)

    remove_filter(LIMITER)
    expect_filter_order(pods, active_observer, None)
    record('limiter_disabled', [traffic(pod, 200, observed=True) for pod in pods])
    h.apply(limiter)
    active_limiter = reload_limiter()
    wait_policy_denial(pods)
    expect_filter_order(pods, active_observer, active_limiter)
    record('observer_first', [traffic(pod, 429, observed=True) for pod in pods])

    remove_filter(h.filter_name)
    expect_filter_order(pods, None, active_limiter)
    record('observer_disabled', [traffic(pod, 429) for pod in pods])
    h.apply(observer)
    active_observer = Reloader(h.args.context, ns, h.filter_name).reload()['discovery_name']
    expect_filter_order(pods, active_observer, active_limiter)
    record('observer_restored', [traffic(pod, 429, observed=True) for pod in pods])

    limit(20)
    h.kubectl('-n', ns, 'exec', 'deployment/' + REDIS, '--', 'sh', '-c',
              'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli SET "rl:tq:v1:{tq}:state" ready')
    key_hash = hashlib.sha256(h.credential.encode()).hexdigest()
    quota_path = f'/token-quotas/{ns}/{FIXTURE}/{key_hash}'
    with h.forwarding(service=COUNTER):
        request = urllib.request.Request(h.url + quota_path, method='PUT',
                                         data=b'{"periods":[{"max_tokens":14}]}',
                                         headers={'Content-Type': 'application/json', 'If-None-Match': '*'})
        with h.http.open(request, timeout=10) as response:
            require(response.status == 201, '无法创建用户 token 规则')
    quota_filter = copy.deepcopy(limiter)
    patch = next(p for p in quota_filter['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
    cfg = patch['patch']['value']['typed_config']['config']['configuration']
    cfg['value'] += '\ntoken_quota:\n  enabled: true\n  timeout_ms: 1000\n'
    h.apply(quota_filter)
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    cases = [traffic(pods[0], 400, observed=True), traffic(pods[0], 200, observed=True, user='alice')]

    def applied():
        with h.forwarding(service=COUNTER):
            req = urllib.request.Request(h.url + quota_path + '/usage', method='POST',
                                         data=b'{"user_id":"alice"}',
                                         headers={'Content-Type': 'application/json'})
            with h.http.open(req, timeout=10) as response:
                return json.load(response).get('used_tokens') == 14

    wait_for('用户 token 实际用量入账', applied, 60)
    alice_request = cases[-1]['request_id']
    payload = h.sql('SELECT event_json FROM metering.events_raw WHERE event_type="usage_observed" '
                    f'AND logical_request_id="{alice_request}";').strip()
    require(payload and '"quota_charge"' not in payload, 'Doris 统计事件包含配额明细')
    cases.append(traffic(pods[1], 429, observed=True, user='alice'))
    cases.append(traffic(pods[1], 200, observed=True, user='bob'))
    record('token_quota_shared_across_gateways', cases)

    h.apply(limiter)
    active_limiter = reload_limiter()
    limit(0)
    wait_policy_denial(pods)
    expect_filter_order(pods, active_observer, active_limiter)

    for app in (COUNTER, REDIS):
        scale('deployment/' + app, 0, app)
        try:
            forwarded = [traffic(pod, 200, observed=True) for pod in pods]
            slow = [result for result in forwarded if result['elapsed_seconds'] >= 8]
            require(not slow, f'{app} 停机时业务请求超出 8 秒：{slow}')
            record(app + '_down', forwarded)
        finally:
            scale('deployment/' + app, 1)
        wait_policy_denial(pods)
        record(app + '_recovered', [traffic(pod, 429, observed=True) for pod in pods])

    observer_replicas = h.get('-n', ns, 'get', 'statefulset', OBSERVER)['spec']['replicas']
    scale('statefulset/' + OBSERVER, 0, OBSERVER + '-spool')
    try:
        record('observer_down_denied', [traffic(pod, 429) for pod in pods])
        limit(20)
        record('observer_down_allowed', [traffic(pod, 200) for pod in pods])
    finally:
        scale('statefulset/' + OBSERVER, observer_replicas)
    record('observer_recovered', [traffic(pod, 200, observed=True) for pod in pods])

    limit(0)
    wait_policy_denial(pods)
    h.apply(host_scope(limiter, ['other.example.invalid']))
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    record('independent_host_lists', [traffic(pod, 200, observed=True) for pod in pods])
    return results
