"""Opt-in faults on a single Helm release, with a durable recovery record."""
import json
import os
import re

from .cluster import check, wait
from .target import get
from .report import note, step


def broken_config(original, kind):
    data = original.copy()
    if kind == 'wasm':
        for filename in ('gateway-observer.yaml', 'rate-limiter-wasm.yaml'):
            data[filename], count = re.subn(r'/opt/wasm/[\w-]+\.wasm', '/missing.wasm', original[filename])
            check(count == 1, '无法定位 Wasm 路径')
    else:
        yaml = original['envoy.yaml']
        # Only replace the socket address in the selected cluster's load assignment.
        start = yaml.index('cluster_name: ' + kind + '\n')
        end = yaml.find('\n    -', start)
        end = len(yaml) if end < 0 else end
        section = yaml[start:end]
        check(section.count('"127.0.0.1"') == 1, '无法定位依赖地址')
        data['envoy.yaml'] = yaml[:start] + section.replace('"127.0.0.1"', '"127.0.0.2"') + yaml[end:]
    return data


def volume(sts):
    for i, item in enumerate(sts['spec']['template']['spec']['volumes']):
        if item['name'] == 'config':
            return f'/spec/template/spec/volumes/{i}/configMap/name', item['configMap']['name']
    raise RuntimeError('找不到网关配置挂载')


def switch(target, state, expected, new):
    sts = target.resource('sts', target.app)
    path, current = volume(sts)
    check(sts['metadata']['uid'] == state['uid'] and current == expected,
          'StatefulSet 或挂载已变更，停止覆盖')
    step(f'核对并切换配置挂载 {current} → {new}，等待所有副本更新')
    if current != new:
        ops = [dict(op='test', path='/metadata/resourceVersion', value=sts['metadata']['resourceVersion']),
               dict(op='test', path=path, value=current), dict(op='replace', path=path, value=new)]
        target.k('patch', 'sts', target.app, '--type=json', '-p', json.dumps(ops))
    target.k('rollout', 'status', 'sts/' + target.app, '--timeout=180s')
    for name in target.pods:
        pod = target.resource('pod', name)
        check(any(v['name'] == 'config' and v['configMap']['name'] == new for v in pod['spec']['volumes']),
              '副本未完成配置切换')


def restore_fault(target, path):
    state = json.loads(path.read_text())
    check(state['target'] == target.identity, '故障记录与当前 Service 不匹配')
    if state.get('restored'):
        return
    _, current = volume(target.resource('sts', target.app))
    check(current in (target.app, *state['copies']), '存在其他配置变更，停止恢复')
    switch(target, state, current, target.app)
    for name in state['copies']:
        raw = target.k('get', 'cm', name, '--ignore-not-found', '-o', 'json')
        if raw:
            check(json.loads(raw)['metadata']['labels'].get('smoke-run') == path.parent.name,
                  '临时配置归属冲突')
            target.k('delete', 'cm', name)
    write_state(path, dict(state, restored=True))


def write_state(path, state):
    temp = path.with_suffix('.tmp')
    with temp.open('w') as file:
        json.dump(state, file)
        file.flush()
        os.fsync(file.fileno())
    temp.replace(path)


def verify_fault(target, pod, client, kind):
    step(f'{pod} 验证普通请求和 SSE，故障目标 {kind or "无"}')
    admin = target.forward(pod, 9901)
    port = target.forward(pod, 8080)
    client.request(port)
    with client.stream(port):
        pass
    if kind == 'wasm':
        log = target.k('logs', pod, '-c', 'envoy')
        note(f"Wasm 配置拒绝 {log.count('Filesystem config update rejected')} 次，预期至少 2 次且包含缺失路径")
        check(log.count('Filesystem config update rejected') >= 2 and '/missing.wasm' in log,
              '未确认两个 Wasm 配置均加载失败')
    elif kind:
        metric = f'cluster.{kind}.upstream_cx_connect_fail'
        def failed_connection():
            count = int(get(admin, '/stats?filter=' + metric).split(b': ')[1].splitlines()[0])
            note(f'{metric}={count}，预期 > 0')
            return count > 0
        wait(failed_connection, 10)
    else:
        def healthy():
            data = json.loads(get(admin, '/clusters?format=json'))
            return all(any(c['name'] == name and any(
                s['name'] == 'rq_total' and int(s.get('value', 0)) > 0
                for h in c.get('host_statuses', []) for s in h['stats'])
                for c in data['cluster_statuses']) for name in ('observer', 'counter-service'))
        wait(healthy, 10, '两个依赖均收到请求')
        note('observer 和 counter-service 均有 rq_total > 0 的实例')


def existing_faults(target, client):
    report = target.report
    sts = target.resource('sts', target.app)
    strategy = sts['spec']['updateStrategy']
    check(strategy['type'] == 'RollingUpdate' and not strategy['rollingUpdate'].get('partition'),
          '故障测试要求所有副本支持滚动更新')
    check(volume(sts)[1] == target.app, '当前挂载并非 Release 原始配置')
    cm = target.resource('cm', target.app)
    check(cm['metadata']['annotations']['meta.helm.sh/release-name'] == target.app, '配置归属错误')
    path = report.out / 'fault.json'
    configs = {kind: broken_config(cm['data'], kind) for kind in ('observer', 'counter-service', 'wasm')}
    copies = [f'llm-token-stats-fault-{path.parent.name[:12]}-{kind}' for kind in configs]
    state = dict(target=target.identity, uid=sts['metadata']['uid'], copies=copies)
    with report.case('Fault.Baseline', fatal=True):
        for pod in target.pods:
            verify_fault(target, pod, client, None)
    write_state(path, state)
    previous = target.app
    try:
        for name, (kind, data) in zip(copies, configs.items()):
            with report.case('Fault.' + kind, fatal=True):
                step(f'创建临时 ConfigMap {name} 注入故障')
                metadata = dict(name=name, namespace=target.ns, labels={'smoke-run': path.parent.name})
                target.k('create', '-f', '-', data=json.dumps(dict(
                    kind='ConfigMap', apiVersion='v1', metadata=metadata, data=data, immutable=True)))
                switch(target, state, previous, name)
                previous = name
                for pod in target.pods:
                    verify_fault(target, pod, client, kind)
    finally:
        with report.case('Cleanup.fault', fatal=True):
            step('恢复原配置并清理临时 ConfigMap')
            restore_fault(target, path)
    with report.case('Fault.Recovery'):
        for pod in target.pods:
            verify_fault(target, pod, client, None)
