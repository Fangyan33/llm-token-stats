"""在隔离 Istio 网关验证限流与采集共存、独立故障及限流原地升级。"""

import copy
import hashlib
import json
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from types import SimpleNamespace

from k8s_collection import ROOT, decode_resources, require, run, wait_for, walk, write_json
from package_distribution import RATE_LIMITER_WASM, RUNTIME_IMAGES, build_counter_image
from reload_gateway_filter import Reloader, extension as validate_extension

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
    # Import one at a time so a changed small service does not re-export Redis.
    for image in images:
        run(['kind', 'load', 'docker-image', image, '--name', h.args.kind_cluster], timeout=240, capture=False)


def fresh_subscription(resource):
    """Keep the EnvoyFilter identity but never reapply a retired ECDS name."""
    limiter = resource['metadata']['name'] == LIMITER
    index, _ = validate_extension(resource, rate_limiter=limiter)
    updated = copy.deepcopy(resource)
    patches = updated['spec']['configPatches']
    http = next(p for p in patches if p['applyTo'] == 'HTTP_FILTER')
    prefix = 'llm-token-stats-rate-limiter-ecds-' if limiter else 'llm-token-stats-ecds-'
    name = prefix + uuid.uuid4().hex
    patches[index]['patch']['value']['name'] = name
    http['patch']['value']['name'] = name
    return updated


def checks(h):
    ns = h.namespace
    rejection_events = getattr(h.args, "quota_management_only", False)
    selector = {'istio': ns}
    observer = h.get('-n', ns, 'get', 'envoyfilter', h.filter_name)
    observer = {key: observer[key] for key in ('apiVersion', 'kind', 'metadata', 'spec')}
    observer['metadata'] = {'name': h.filter_name, 'namespace': ns}
    # Set both candidates before loading the collection plugin, so this scenario
    # tests identity selection without an extra live-stream configuration update.
    observer_patch = next(p for p in observer['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
    observer_cfg = observer_patch['patch']['value']['typed_config']['config']['configuration']['value']
    observer_cfg['inject_stream_usage_enabled'] = True
    observer_cfg['user_id_header'] = ['x-quota-user', 'x-sfe-user-id']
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
                 *(['--rejection-observer-cluster', f'outbound|9090||{OBSERVER}.{ns}.svc.cluster.local']
                   if rejection_events else []),
                 '--image', image, '--wasm', str(wasm), '--output', path], timeout=120)
            resources = {}
            for suffix in ('redis', 'counter-service-deployment', 'plugin-envoyfilter'):
                rendered = Path(path) / 'deploy/istio' / f'rate-limiter-{suffix}.yaml'
                for obj in decode_resources(h.kubectl('create', '--dry-run=client', '-f', str(rendered), '-o', 'json')):
                    resources[obj['kind'], obj['metadata']['name']] = obj
            # The isolated kind network is IPv4-only. Ignore synthetic AAAA
            # answers returned by upstream DNS for the Service search suffixes.
            for patch in resources['EnvoyFilter', LIMITER]['spec']['configPatches']:
                if patch['applyTo'] == 'CLUSTER' and patch['patch']['value']['name'] == COUNTER:
                    patch['patch']['value']['dns_lookup_family'] = 'V4_ONLY'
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
        value = {'service': f'{ns}/{FIXTURE}', 'port': 8081, 'api_key_hash': hashlib.sha256(b'').hexdigest(),
                 'enabled': True, 'max_concurrent': max_concurrent}
        with h.forwarding(service=COUNTER):
            request = urllib.request.Request(h.url + '/conn-quota', method='PUT', data=json.dumps(value).encode(),
                                             headers={'Content-Type': 'application/json'})
            with h.http.open(request, timeout=10) as response:
                require(response.status == 200, '配置限流规则失败')

    def upstream_hits():
        return int(h.kubectl('-n', ns, 'exec', 'deployment/' + FIXTURE, '-c', 'fixture', '--',
                             'wget', '-qO-', 'http://127.0.0.1:8081/test/coexistence-hits'))

    def traffic(pod, expected, observed=False, user=None, user_headers=None, expected_user=None):
        identifier = str(uuid.uuid4())
        before = upstream_hits()
        with h.forwarding(pod):
            start_ms = time.time_ns() // 1_000_000
            started = time.monotonic()
            try:
                status, _, headers = h.request('/v1/chat/completions',
                    {'model': 'fixture', 'test_case': 'coexistence',
                     'messages': [{'role': 'user', 'content': 'coexistence'}]}, identifier,
                    extra_headers=user_headers if user_headers is not None else ({'x-sfe-user-id': user} if user is not None else None))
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
        if observed and rejection_events and expected in (400, 429):
            def rejected():
                rows = h.sql("SELECT observation_id, event_type, http_status, usage_status, input_tokens, "
                             "output_tokens, usage_eligible, user_id FROM metering.events_raw "
                             f"WHERE gateway_instance_id='{ns}/{pod}' AND request_started_at_ms >= {start_ms} "
                             "ORDER BY event_type;").strip().splitlines()
                return [row.split('\t', 1) for row in rows] if len(rows) >= 2 else None
            actual = wait_for('Doris 拒绝请求和响应配对', rejected, 60)
            require(len(actual) == 2 and actual[0][0] == actual[1][0] and
                    actual[0][1] == 'request_started\tNULL\tnot_applicable\tNULL\tNULL\t0\tNULL' and
                    actual[1][1] == f'usage_observed\t{expected}\tunknown\tNULL\tNULL\t0\tNULL',
                    '拒绝请求和响应未配对或字段不符')
            require(h.sql(f"SELECT COUNT(*) FROM metering.events_raw WHERE logical_request_id='{identifier}';").strip() == '0',
                    '限流拒绝重复生成普通采集事件')
        elif observed:
            def row():
                value = h.sql('SELECT http_status,usage_status,input_tokens,output_tokens,usage_eligible '
                              'FROM metering.events_raw WHERE event_type="usage_observed" '
                              f'AND logical_request_id="{identifier}";').strip()
                return value if value else None
            expected_row = f'{expected}\tunknown\tNULL\tNULL\t0' if expected in (400, 429) else '200\tknown\t10\t4\t1'
            require(wait_for('Doris 可见当前请求', row, 90) == expected_row, '采集状态或用量与实际响应不符')
            if expected_user is not None:
                actual_user = h.sql('SELECT user_id FROM metering.events_raw WHERE event_type="usage_observed" '
                                    f'AND logical_request_id="{identifier}";').strip()
                require(actual_user == expected_user, f'采集用户身份不符：{actual_user!r}')
        return {'pod': pod, 'request_id': identifier, 'status': status, 'elapsed_seconds': round(elapsed, 3),
                'upstream_requests': upstream_requests}

    def expect_filter_order(pods, observer_name, limiter_name):
        expected = ['envoy.filters.http.ext_authz']
        if observer_name:
            expected.append(observer_name)
        if limiter_name:
            expected.append(limiter_name)
        if rejection_events and observer_name and limiter_name:
            expected[1:3] = [limiter_name, observer_name]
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
    if getattr(h.args, 'quota_management_only', False):
        return quota_management_checks(h, observer, limiter, scale, rollout, traffic,
                                       limit, record, expect_filter_order, results)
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
        h.apply(fresh_subscription(limiter))
        pods = set_wasm_conversion('false')
        require(h.get('-n', ns, 'get', 'envoyfilter', LIMITER)['metadata']['uid'] == old_uid,
                '升级重建了限流 EnvoyFilter')
        require(h.get('-n', ns, 'get', 'pvc', REDIS + '-pvc')['metadata']['uid'] == rule_pvc, '升级重建了 Redis PVC')
        actual = h.kubectl('-n', ns, 'exec', 'deployment/' + COUNTER, '--', 'sha256sum',
                          '/root/rate-limiter-plugin.wasm').split()[0]
        require(actual == hashlib.sha256(RATE_LIMITER_WASM.read_bytes()).hexdigest(), '升级后的镜像与独立 Wasm 不一致')
    else:
        h.apply(fresh_subscription(limiter))
        limit(0)
        pods = sorted(p['metadata']['name'] for p in h.pods(GATEWAY))
        require(len(pods) == 2, '共存测试需要两个网关副本')
    h.apply(fresh_subscription(observer))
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
    h.apply(fresh_subscription(limiter))
    active_limiter = reload_limiter()
    wait_policy_denial(pods)
    expect_filter_order(pods, active_observer, active_limiter)
    record('observer_first', [traffic(pod, 429, observed=True) for pod in pods])

    remove_filter(h.filter_name)
    expect_filter_order(pods, None, active_limiter)
    record('observer_disabled', [traffic(pod, 429) for pod in pods])
    h.apply(fresh_subscription(observer))
    active_observer = Reloader(h.args.context, ns, h.filter_name).reload()['discovery_name']
    expect_filter_order(pods, active_observer, active_limiter)
    record('observer_restored', [traffic(pod, 429, observed=True) for pod in pods])

    limit(20)
    key_hash = hashlib.sha256(h.credential.encode()).hexdigest()
    quota_identity = {'service': f'{ns}/{FIXTURE}', 'api_key_hash': key_hash}
    quota_path = '/token-quota'
    with h.forwarding(service=COUNTER):
        request = urllib.request.Request(h.url + quota_path, method='PUT',
                                         data=json.dumps({**quota_identity, 'enabled': True, 'periods': [{'max_tokens': 14}]}).encode(),
                                         headers={'Content-Type': 'application/json'})
        with h.http.open(request, timeout=10) as response:
            require(response.status == 200, '无法创建用户 token 规则')
    quota_filter = copy.deepcopy(limiter)
    patch = next(p for p in quota_filter['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
    cfg = patch['patch']['value']['typed_config']['config']['configuration']
    # The rendered template already enables token_quota; do not duplicate YAML keys.
    require('token_quota:\n  enabled: true\n' in cfg['value'], '模板未启用 token 配额')
    original_headers = 'user_id_header:\n  - x-sfe-user-id\n'
    ordered_headers = 'user_id_header:\n  - x-quota-user\n  - x-sfe-user-id\n'
    require(original_headers in cfg['value'], '模板缺少用户身份候选配置')
    cfg['value'] = cfg['value'].replace(original_headers, ordered_headers)
    h.apply(fresh_subscription(quota_filter))
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    cases = [traffic(pods[0], 400, observed=True),
             traffic(pods[0], 400, observed=True, user_headers={'user-id': 'unconfigured'}),
             traffic(pods[0], 200, observed=True,
                     user_headers={'x-quota-user': 'alice', 'x-sfe-user-id': 'second', 'user-id': 'legacy'},
                     expected_user='alice')]

    def applied(user="alice", tokens=14):
        with h.forwarding(service=COUNTER):
            req = urllib.request.Request(h.url + quota_path + '/usage', method='POST',
                                         data=json.dumps({**quota_identity, 'user_id': user}).encode(),
                                         headers={'Content-Type': 'application/json'})
            with h.http.open(req, timeout=10) as response:
                return json.load(response).get('used_tokens') == tokens

    wait_for('用户 token 实际用量入账', applied, 60)
    alice_request = cases[-1]['request_id']
    payload = h.sql('SELECT event_json FROM metering.events_raw WHERE event_type="usage_observed" '
                    f'AND logical_request_id="{alice_request}";').strip()
    require(payload and '"quota_charge"' not in payload, 'Doris 统计事件包含配额明细')
    cases.append(traffic(pods[1], 429, observed=True,
                         user_headers={'x-quota-user': 'alice', 'x-sfe-user-id': 'unused'}, expected_user='alice'))
    cases.append(traffic(pods[1], 200, observed=True, user='bob'))
    cases.append(traffic(pods[0], 200, observed=True,
                         user_headers={'x-quota-user': ' \t', 'x-sfe-user-id': 'fallback'}, expected_user='fallback'))
    cases.append(traffic(pods[1], 200, observed=True,
                         user_headers={'x-quota-user': 'x' * 513, 'x-sfe-user-id': 'bounded'}, expected_user='bounded'))
    record('token_quota_shared_across_gateways', cases)

    check_stream_usage(h, pods, record)

    invalid_user_filter = copy.deepcopy(quota_filter)
    invalid_patch = next(p for p in invalid_user_filter['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
    invalid_cfg = invalid_patch['patch']['value']['typed_config']['config']['configuration']
    invalid_cfg['value'] = invalid_cfg['value'].replace(ordered_headers, 'user_id_header: null\n')
    h.apply(fresh_subscription(invalid_user_filter))
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    record('invalid_user_id_configuration_fail_open', [
        traffic(pod, 200, observed=True, user_headers={'x-quota-user': 'alice'}, expected_user='alice') for pod in pods])
    h.apply(fresh_subscription(quota_filter))
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    record('user_id_configuration_recovered', [
        traffic(pod, 429, observed=True, user_headers={'x-quota-user': 'alice'}, expected_user='alice') for pod in pods])
    def quota_management(method, suffix="", body=None):
        with h.forwarding(service=COUNTER):
            req = urllib.request.Request(h.url + quota_path + suffix, method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={'Content-Type': 'application/json'})
            with h.http.open(req, timeout=10) as response:
                require(response.status == 200, 'token 管理接口返回异常')
                require(not response.headers.get('ETag'), 'token 仍返回 ETag')
                return json.load(response)

    query = '?' + urllib.parse.urlencode(quota_identity)
    rule = quota_management('GET', query)
    require(rule == {**quota_identity, 'enabled': True, 'periods': [{'max_tokens': 14}]}, rule)
    require(quota_management('POST', '/reset', {**quota_identity, 'user_id': 'alice'}) == {'status': 'ok'},
            '用户用量重置失败')
    require(applied('alice', 0), '已入账的用量在重置后被补扣恢复')
    reset_cases = [traffic(pods[0], 200, observed=True, user='alice')]
    wait_for('重置后新请求继续入账', applied, 60)
    reset_cases.append(traffic(pods[1], 429, observed=True, user='alice'))
    require(quota_management('POST', '/reset', quota_identity) == {'status': 'ok'}, '全部用户重置失败')
    require(applied('bob', 0), '全部用户重置未清除 bob 用量')
    require(quota_management('DELETE', query) == {'status': 'deleted'}, '规则删除失败')
    quota_management('PUT', body={**quota_identity, 'enabled': True, 'periods': [{'max_tokens': 14}]})
    require(applied('alice', 0), '删除再创建未清除累计用量')
    # The following concurrency probes intentionally omit the user header.
    # A leftover token rule would reject them with 400 before acquire runs.
    require(quota_management('DELETE', query) == {'status': 'deleted'}, '清理重建的测试 Token 规则失败')
    record('token_quota_management_reset', reset_cases)

    h.apply(fresh_subscription(limiter))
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
    h.apply(fresh_subscription(host_scope(limiter, ['other.example.invalid'])))
    active_limiter = reload_limiter()
    expect_filter_order(pods, active_observer, active_limiter)
    record('independent_host_lists', [traffic(pod, 200, observed=True) for pod in pods])
    return results


def check_stream_usage(h, pods, record):
    injection = []
    for pod in pods:
        with h.forwarding(pod):
            for opt_out in (False, True):
                body = {'model': 'fixture', 'test_case': 'injection', 'stream': True}
                if opt_out:
                    body['stream_options'] = {'include_usage': False}
                identifier = str(uuid.uuid4())
                status, data, _ = h.request('/v1/chat/completions', body, identifier,
                                            extra_headers={'x-quota-user': identifier})
                require(status == 200 and (b'"usage"' in data) == (not opt_out),
                        '双插件流式 usage 注入与客户端设置不符')
                injection.append({'pod': pod, 'opt_out': opt_out, 'status': status})
    record('stream_usage_injection', injection)


def quota_management_checks(h, observer, limiter, scale, rollout, traffic,
                            limit, record, expect_filter_order, results):
    """Focused API and runtime checks; full coexistence assertions remain intact."""
    ns = h.namespace
    results['scope'] = 'quota-management-only'
    scale('deployment/' + GATEWAY, 0, GATEWAY)
    env = [{'name': 'TOKEN_QUOTA_REDIS_ADDR', 'value': REDIS + ':6379'},
           {'name': 'REDIS_PASSWORD', 'valueFrom': {'secretKeyRef': {
               'name': REDIS + '-secret', 'key': 'redis-password'}}}]
    if h.args.observer_output_mode == 'kafka':
        h.kubectl('-n', ns, 'patch', 'deployment', 'llm-token-stats-consumer', '-p', json.dumps({
            'spec': {'template': {'spec': {'containers': [{'name': 'consumer', 'env': env}]}}}}))
        rollout('deployment/llm-token-stats-consumer')
    identity = {'service': f'{ns}/{FIXTURE}', 'api_key_hash': hashlib.sha256(h.credential.encode()).hexdigest()}
    query = '?' + urllib.parse.urlencode(identity)

    def api(method, path, value=None, expected=200):
        with h.forwarding(service=COUNTER):
            req = urllib.request.Request(h.url + path, method=method,
                                         data=None if value is None else json.dumps(value).encode(),
                                         headers={'Content-Type': 'application/json'})
            try:
                with h.http.open(req, timeout=10) as response:
                    status, body = response.status, json.load(response)
                    require(not response.headers.get('ETag'), '管理 API 仍返回 ETag')
            except urllib.error.HTTPError as exc:
                status, raw = exc.code, exc.read()
                try:
                    body = json.loads(raw)
                except ValueError:
                    body = {'error': raw.decode('utf-8', errors='replace')}
                exc.close()
            require(status == expected, f'{method} {path}: {status}, {body}')
            return body

    def write_quota(enabled=True, amount=14):
        value = {**identity, 'enabled': enabled, 'periods': [{'max_tokens': amount}]}
        require(api('PUT', '/token-quota', value) == {'status': 'ok'}, '写入响应不符')
        require(api('GET', '/token-quota' + query) == value, '读回规则不符')

    def used(user):
        return api('POST', '/token-quota/usage', {**identity, 'user_id': user}).get('used_tokens')

    limit(20)
    write_quota()
    api('PUT', '/token-quota', {**identity, 'port': 8081, 'enabled': True,
                               'periods': [{'max_tokens': 14}]}, 400)
    for hash_value in ('', hashlib.sha256(b'').hexdigest()):
        body = api('PUT', '/token-quota', {**identity, 'api_key_hash': hash_value,
                                         'enabled': True, 'periods': [{'max_tokens': 14}]}, 400)
        require(body == {'error': 'api_key_hash must identify a non-empty API key'}, body)
    for path in ('/config', '/configs', f'/token-quotas/{ns}/{FIXTURE}/{identity["api_key_hash"]}'):
        api('GET', path, expected=404)
    page = api('GET', '/token-quotas?cursor=0&limit=100')
    require('configs' in page and isinstance(page['cursor'], str), page)

    patch = next(p for p in limiter['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
    cfg = patch['patch']['value']['typed_config']['config']['configuration']
    cfg['value'] = cfg['value'].replace('user_id_header:\n  - x-sfe-user-id\n',
                                      'user_id_header:\n  - x-quota-user\n  - x-sfe-user-id\n')
    h.apply(limiter)
    h.apply(observer)
    h.kubectl('-n', ns, 'patch', 'deployment', GATEWAY, '-p', json.dumps({
        'spec': {'template': {'spec': {'containers': [{'name': 'istio-proxy',
            'env': [{'name': 'ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION', 'value': 'false'}]}]}}}}))
    scale('deployment/' + GATEWAY, 2)
    pods = sorted(p['metadata']['name'] for p in h.pods(GATEWAY))
    require(len(pods) == 2, '配额专项需要两个网关副本')
    def extension(resource):
        return next(p['patch']['value']['name'] for p in resource['spec']['configPatches']
                    if p['applyTo'] == 'EXTENSION_CONFIG')
    expect_filter_order(pods, extension(observer), extension(limiter))
    def wait_decision(expected, user=None):
        outcomes = {}

        def ready():
            outcomes.clear()
            for pod in pods:
                with h.forwarding(pod):
                    try:
                        status, _, _ = h.request('/v1/chat/completions', {'model': 'fixture'},
                            extra_headers={'x-sfe-user-id': user} if user else None)
                    except urllib.error.HTTPError as exc:
                        status = exc.code
                        exc.close()
                    outcomes[pod] = status
            return len(outcomes) == len(pods) and all(code == expected for code in outcomes.values())

        try:
            wait_for('两个网关的实际配额决策恢复', ready, 90)
        except RuntimeError as exc:
            raise RuntimeError(f'{exc}，预期 HTTP {expected}，最近一次各副本状态 {outcomes}') from exc

    wait_decision(400)
    check_stream_usage(h, pods, record)
    record('quota_management_admission', [traffic(pods[0], 400, observed=True),
        traffic(pods[0], 200, observed=True, user='alice', expected_user='alice')])
    wait_for('alice 实际入账14', lambda: used('alice') == 14, 60)
    record('quota_management_isolation', [traffic(pods[1], 429, observed=True, user='alice'),
        traffic(pods[1], 200, observed=True, user='bob', expected_user='bob')])
    wait_for('bob 独立入账14', lambda: used('bob') == 14, 60)
    require(api('POST', '/token-quota/reset', {**identity, 'user_id': 'alice'}) == {'status': 'ok'}, '重置失败')
    require(used('alice') == 0 and used('bob') == 14, '指定用户重置影响了其他用户')
    record('quota_management_user_reset', [traffic(pods[0], 200, observed=True, user='alice')])
    wait_for('重置后重新入账', lambda: used('alice') == 14, 60)
    write_quota(amount=28)
    require(used('alice') == 14, '调额清空了累计')
    write_quota(enabled=False, amount=28)
    require(api('POST', '/token-quota/usage', {**identity, 'user_id': 'alice'}) == {'matched': False}, '禁用未生效')
    record('quota_management_disable', [traffic(pods[0], 200, observed=True, user='disabled-only')])
    write_quota(amount=14)
    require(used('alice') == 14, '重新启用未保留累计')
    api('POST', '/token-quota/reset', identity)
    require(used('alice') == used('bob') == 0, '全用户重置未清零')
    api('DELETE', '/token-quota' + query)
    api('GET', '/token-quota' + query, expected=404)
    api('POST', '/token-quota/reset', identity, expected=404)
    write_quota()
    require(used('alice') == 0, '删除重建未从零开始')
    record('quota_management_delete_recreate', [traffic(pods[0], 200, observed=True, user='alice')])
    wait_for('重建后重新入账', lambda: used('alice') == 14, 60)
    record('quota_management_policy_denial', [traffic(pods[1], 429, observed=True, user='alice')])
    conn = {'service': identity['service'], 'port': 8081,
            'api_key_hash': hashlib.sha256(b'').hexdigest()}
    wait_for('并发租约归还', lambda: api('POST', '/conn-quota/usage', conn)['current_count'] == 0, 30)
    require(api('POST', '/conn-quota/usage', conn) == {
        'active': True, 'max_concurrent': 20, 'current_count': 0, 'remaining': 20}, '并发用量响应不符')

    scale('deployment/' + COUNTER, 0, COUNTER)
    record('quota_management_counter_failure_open', [traffic(pod, 200, observed=True, user='alice') for pod in pods])
    scale('deployment/' + COUNTER, 1)
    wait_decision(429, 'alice')
    record('quota_management_counter_recovered', [traffic(pod, 429, observed=True, user='alice') for pod in pods])
    scale('deployment/' + REDIS, 0, REDIS)
    record('quota_management_redis_failure_open', [traffic(pod, 200, observed=True, user='alice') for pod in pods])
    scale('deployment/' + REDIS, 1)
    wait_decision(429, 'alice')
    record('quota_management_redis_recovered', [traffic(pod, 429, observed=True, user='alice') for pod in pods])
    return results
