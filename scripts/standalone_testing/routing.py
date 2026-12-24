import json
import math
import os
import re
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from .cluster import check, wait
from .quota import digest
from .report import Skip, note, step, numeric

LABEL = 'llm-d.ai/context-length-range'
LONG = 'word ' * 1024


def model_hosts(admin, name):
    from .target import get
    data = json.loads(get(admin, '/clusters?format=json'))
    cluster = next(c for c in data['cluster_statuses'] if c['name'] == name)
    return cluster.get('host_statuses', [])


def counters(hosts):
    # Address and port identify a member even when the model emits no instance header.
    result = {}
    for host in hosts:
        address = host['address']['socket_address']
        stats = {s['name']: int(s.get('value', 0)) for s in host['stats']}
        if 'rq_total' not in stats or 'rq_active' not in stats:
            raise Skip('Envoy 未提供实例请求计数')
        result[address['address'], address['port_value']] = stats['rq_total'], stats['rq_active']
    if len(result) != len(hosts):
        raise Skip('模型成员地址重复')
    return result


def describe(values):
    return '，'.join(f'{k}={v}' for k, v in values.items())


def attributed_hit(before, after, members=None):
    if before.keys() != after.keys():
        raise Skip('采样期间成员变化')
    note('Envoy rq_total 增量 ' + describe({
        members[k] if members else f'{k[0]}:{k[1]}': after[k][0] - before[k][0] for k in before}))
    changes = [k for k in before if before[k][0] != after[k][0]]
    if len(changes) != 1 or after[changes[0]][0] - before[changes[0]][0] != 1:
        raise Skip('上游请求计数变化不唯一，无法归属本次请求')
    return changes[0]


def native_route(client, port, admin, target):
    strategy, report = target.strategy, target.report

    def snapshot():
        return counters(model_hosts(admin, target.model_cluster))

    before = snapshot()
    if any(active for _, active in before.values()):
        raise Skip('存在其他活跃请求，无法隔离选址样本')
    hits = Counter()

    def record(previous, current):
        addr = attributed_hit(previous, current)
        hits[addr] += 1
        note(f'第 {hits.total()} 次命中 {addr[0]}:{addr[1]}')

    def distribution():
        note('命中分布 ' + describe({f'{ip}:{port}': hits[ip, port] for ip, port in before}))

    if strategy == 'round_robin':
        step(f'轮询发送 {4*len(before)} 个请求，预期覆盖所有成员且次数极差 ≤ 2')
        for _ in range(4 * len(before)):
            client.request(port)
            after = snapshot()
            record(before, after)
            before = after
        distribution()
        check(hits.keys() == before.keys() and max(hits.values()) - min(hits.values()) <= 2,
              '轮询分布异常')
        return
    step('构造 1 个 SSE 请求，验证最少请求策略避开繁忙实例')
    with client.stream(port):
        active = snapshot()
        busy = attributed_hit(before, active)
        note(f'SSE 命中 {busy[0]}:{busy[1]}，12 次探测中繁忙实例应命中 < {12/len(before):g} 次')
        for _ in range(12):
            note('rq_active ' + describe({f'{k[0]}:{k[1]}': v[1] for k, v in active.items()}))
            if active[busy][1] != 1:
                raise Skip('SSE 持续时间不足，无法验证最少请求选址')
            client.request(port)
            after = snapshot()
            record(active, after)
            active = after
        if active[busy][1] != 1:
            raise Skip('采样结束前 SSE 已释放')
    distribution()
    report.meta['least_request'] = dict(samples=12, busy_hits=hits[busy], members=len(before))
    check(hits[busy] < 12 / len(before), '繁忙实例仍获得过多请求')


METRICS = {
    'running_requests': ('vllm:num_requests_running', 'sglang:num_running_reqs'),
    'waiting_requests': ('vllm:num_requests_waiting', 'sglang:num_queue_reqs'),
    'kv_cache': ('vllm:kv_cache_usage_perc', 'sglang:token_usage'),
}


def load_value(text, metric):
    samples = []
    for line in text.splitlines():
        name = line.partition('{')[0].partition(' ')[0]
        if name not in METRICS[metric]:
            continue
        # SGLang may export an aggregate and separate per-priority gauges.
        if name in ('sglang:num_running_reqs', 'sglang:num_queue_reqs') and re.search(r'[{,]priority="[^"]+"', line):
            continue
        fields = line.rsplit('}', 1)[-1].split() if '{' in line else line.split()[1:]
        try:
            value = float(fields[0])
        except (ValueError, IndexError):
            raise Skip(f'{metric} 指标格式异常') from None
        if not math.isfinite(value) or value < 0:
            raise Skip(f'{metric} 指标值异常')
        samples.append(value)
    if len(samples) != 1:
        raise Skip(f'{metric} 指标缺失或有多组样本')
    return samples[0]


def covers(band, length):
    match = re.fullmatch(r'([0-9]+)-([0-9]+)', band)
    return match is not None and int(match[1]) <= length <= int(match[2])


def preferred(values):
    # A weighted preference is conclusive only if all scores agree.
    return {name for name, scores in values.items()
            if all(all(x <= y for x, y in zip(scores, other)) for other in values.values())}


def existing_route(client, port, target):
    """Attribute each upstream request on the same Envoy replica that handled it."""
    from .target import get
    step(f'通过 {target.pods[0]} 核对 {target.strategy} 的实际选址')
    admin = target.forward(target.pods[0], 9901)
    initial = counters(model_hosts(admin, target.model_cluster))
    note(f'发现 {len(initial)} 个模型成员')
    if not 2 <= len(initial) <= 8:
        raise Skip('需要 2 至 8 个可区分的模型成员')
    strategy = target.strategy
    if strategy in ('least_request', 'round_robin'):
        return native_route(client, port, admin, target)
    pods = {p['status'].get('podIP'): p['metadata'] for p in
            json.loads(target.k('get', 'pod', '-o', 'json'))['items']}
    if any(ip not in pods for ip, _ in initial):
        raise Skip('有外部成员，无法核对实例身份')
    members = {addr: pods[addr[0]]['name'] for addr in initial}
    note('候选实例 ' + '、'.join(members.values()))
    if len(set(members.values())) != len(members):
        raise Skip('同一实例有多个端口')
    evidence = dict(source='envoy.rq_total', hits=[])
    target.report.meta['routing'] = evidence
    previous = initial
    busy = None

    def snapshot():
        current = counters(model_hosts(admin, target.model_cluster))
        if current.keys() != initial.keys():
            raise Skip('采样期间成员变化')
        if busy and current[busy][1] != 1:
            note(f'{members[busy]} 的 rq_active={current[busy][1]}，预期 1')
            raise Skip('负载 SSE 提前结束，无法确认选址')
        if any(active for addr, (_, active) in current.items() if addr != busy):
            raise Skip('存在其他活跃请求，无法隔离选址样本')
        return current

    def picked():
        raw = get(admin, '/stats?filter=cluster.epp-pick.upstream_rq_204').decode()
        return sum(int(line.split()[-1]) for line in raw.splitlines()
                   if line.startswith('cluster.epp-pick.upstream_rq_204:'))

    def probe(**kwargs):
        nonlocal previous
        current = snapshot()
        if current != previous:
            note('采样间隙 rq_total 增量 ' + describe({members[k]: current[k][0]-previous[k][0] for k in current}))
            raise Skip('采样间隙存在其他请求')
        count = picked()
        client.request(port, **kwargs)
        after = snapshot()
        name = members[attributed_hit(previous, after, members)]
        note(f'实际选择 {name}')
        previous = after
        evidence['hits'].append(name)
        delta = picked() - count
        note(f'EPP 204 增量 {delta}，预期 1')
        if delta > 1 or delta < 0:
            raise Skip('调度计数变化不唯一')
        check(delta == 1, '未观察到选址接口返回 204，请检查 MODEL 和 EPP')
        return name

    if strategy in ('context_length', 'weighted'):
        key = target.routing['context_length']['label']
        bands = {name: pods[ip].get('labels', {}).get(key) for (ip, _), name in members.items()}
        note('上下文区间 ' + describe(bands))
        if strategy == 'context_length':
            if not all(bands.values()) or len(set(bands.values())) < 2:
                raise Skip('缺少可区分的上下文范围')
            for prompt in ('hi', LONG):
                length = 1024 if prompt == LONG else 8
                step(f'上下文测试判定长度 {length}，检查命中实例区间是否覆盖该值')
                matching = [pod for pod, band in bands.items() if covers(band, length)]
                note('匹配实例 ' + ('、'.join(matching) or '无'))
                name = probe(prompt=prompt)
                lo, hi = map(int, bands[name].split('-'))
                note(f'命中区间 [{lo}, {hi}]')
                check(lo <= length <= hi, '上下文分组异常')
            return
        if len(set(bands.values())) > 1:
            raise Skip('各实例上下文得分不可直接比较')

    metrics_used = [strategy] if strategy != 'weighted' else [
        m for m in METRICS if target.routing['weights'].get(m, 0) > 0]
    forwards = {name: target.forward(name, addr[1]) for addr, name in members.items()}

    if strategy == 'weighted':
        note('权重 ' + describe({k: numeric(v) for k, v in target.routing['weights'].items()
                               if k in (*METRICS, 'context_length')}))

    def loads(stage):
        note(stage + '，读取各实例 /metrics')
        result = {}
        for name, forwarded in forwards.items():
            sample = get(forwarded, '/metrics').decode()
            result[name] = []
            for metric in metrics_used:
                try:
                    value = load_value(sample, metric)
                except Skip as exc:
                    raise Skip(f'{name} {exc}') from None
                result[name].append(value)
                note(f'  {name}  {metric}={value:g}')
        return result

    with ExitStack() as stack:
        step('比较初始负载，确定是否需要构造额外负载')
        baseline = loads('基线')
        winners = preferred(baseline)
        if strategy == 'running_requests' and len(winners) > 1:
            if any(v[0] for v in baseline.values()) or snapshot() != initial:
                raise Skip('已有负载，无法隔离 SSE 选址样本')
            simulator = os.getenv('SMOKE_ROUTING_SIMULATOR') == 'true'
            stream_port = target.forward(target.pods[0], 8080)
            step('所有实例空闲，构造 1 个 SSE 长请求，stream_tokens=1024')
            stack.enter_context(client.stream(stream_port, stream_tokens=1024, ignore_eos=simulator,
                                              close_after_first=True))
            previous = counters(model_hosts(admin, target.model_cluster))
            busy = attributed_hit(initial, previous, members)
            note(f'SSE 实际命中 {members[busy]}')
            evidence['busy'] = members[busy]
            winners = set(members.values()) - {members[busy]}
        elif len(winners) != 1:
            raise Skip('没有各项指标均占优的唯一实例')
        else:
            note('已有唯一最优实例，无需额外负载请求')
        evidence['expected'] = sorted(winners)
        evidence['metrics'] = metrics_used
        samples = 4
        step(f'发送 {samples} 个探测请求，预期候选 ' + '、'.join(sorted(winners)))
        for index in range(samples):
            note(f'第 {index+1}/{samples} 次探测，等待 2s 供 EPP 采集指标')
            # Let EPP scrape the completion of the previous sample before scheduling.
            time.sleep(2)
            values = loads('请求前')
            evidence['loads'] = values
            if preferred(values) != winners:
                raise Skip('采样期间负载排名变化或 SSE 未形成负载差异')
            name = probe()
            if preferred(loads('请求后')) != winners:
                raise Skip('采样期间负载排名变化')
            check(name in winners, '命中实例与稳定指标排名不符')
            note('命中符合预期，负载排名稳定')
    hits = Counter(evidence['hits'])
    step(f'负载请求 {int(busy is not None)} 个，探测请求 {hits.total()} 个，符合预期 {hits.total()}/{samples}')
    note('探测命中分布 ' + describe({name: hits[name] for name in members.values()}))


def metrics(pool, suffix, running=0, waiting=0, kv=.1):
    note(f'模拟注入 {pool.model}-{suffix}  running_requests={running}  waiting_requests={waiting}  kv_cache={kv}')
    values = json.dumps([running, waiting, kv])
    pool.k('exec', pool.model + '-' + suffix, '--', 'sh', '-c',
           "echo '" + values + "' >/tmp/new && mv /tmp/new /tmp/metrics.json")


def pool_identities(pool):
    raw = pool.k('get', 'pods', '-l', 'app.kubernetes.io/instance=' + pool.app, '-o', 'json')
    pods = [pod for pod in json.loads(raw)['items'] if 'deletionTimestamp' not in pod['metadata']]
    result = {}
    for component in ('envoy', 'epp'):
        result[component] = {
            pod['metadata']['uid']: {c['name']: c['restartCount'] for c in pod['status']['containerStatuses']}
            for pod in pods if pod['metadata']['labels']['app.kubernetes.io/component'] == component}
        check(result[component], '缺少 ' + component + ' Pod')
    return result


def routes(pool):
    a, c = pool.model + '-a', pool.model + '-c'
    pool.add_model('c', {'fixture-pool': 'a'})
    pool.k('wait', '--for=condition=Ready', 'pod/' + c, '--timeout=60s')
    baseline = None
    for strategy in ('least_request', 'round_robin', 'running_requests', 'waiting_requests', 'kv_cache',
                     'context_length', 'weighted'):
        with pool.report.case('Routing.' + strategy):
            step(f'切换至 {strategy}，验证两个网关副本未重启及模型选址')
            weights = None
            if strategy == 'context_length':
                for name, band in ((a, '0-128'), (c, '129-8192')):
                    note(f'{name} 上下文区间 {band}')
                    pool.k('label', 'pod', name, LABEL + '=' + band, '--overwrite')
            if strategy == 'weighted':
                for name in (a, c):
                    pool.k('label', 'pod', name, LABEL + '=0-8192', '--overwrite')
                weights = dict(context_length=1, running_requests=1, kv_cache=100)
            if strategy == 'running_requests':
                note('策略切换期间保持 1 个 SSE 请求，模拟时长 10s')
                with pool.client.stream(pool.forward(pool.app + '-0', 8080), seconds=10) as stream:
                    note(f'SSE 命中 {stream.model}')
                    pool.install(pool.app, strategy)
            else:
                pool.install(pool.app, strategy, weights=weights)
            current = pool_identities(pool)
            if baseline is None:
                baseline = current
            check(current == baseline, '策略切换替换了 Pod 或重启了容器')
            ports = pool.connect()
            p = ports[0]

            last = None

            def observation(message):
                nonlocal last
                if last != message:
                    note(message)
                    last = message

            def both():
                hits = Counter(pool.hit(p) for _ in range(8))
                observation('8 次探测分布 ' + describe(hits))
                return set(hits) == {a, c}

            def wins(name, prompt='hi'):
                hits = []
                for port in ports:
                    for _ in range(4):
                        actual = pool.hit(port, prompt=prompt)
                        hits.append(actual)
                        if actual != name:
                            observation(f'预期 {name}，第 {len(hits)} 次实际 {actual}，等待策略生效')
                            return False
                observation(f'预期 {name}，两个网关各探测 4 次，实际 {describe(Counter(hits))}')
                return True

            if strategy in ('least_request', 'round_robin'):
                wait(both, 30, '两个实例均被命中')
                if strategy == 'round_robin':
                    sequence = [pool.hit(p) for _ in range(32)]
                    hits = Counter(sequence)
                    order = ' '.join('a' if h == a else 'c' if h == c else '?' for h in sequence)
                    note(f'32 次轮询顺序（实例后缀）{order}')
                    note(f'命中分布 {describe(hits)}，预期极差 ≤ 2')
                    check(set(hits) == {a, c} and abs(hits[a] - hits[c]) <= 2, '轮询不均')
                else:
                    with pool.client.stream(p, seconds=8) as stream:
                        hits = [pool.hit(p) for _ in range(40)]
                        note(f'SSE 占用 {stream.model}，40 次探测分布 {describe(Counter(hits))}，预期繁忙实例命中 < 20')
                        check(set(hits) <= {a, c} and hits.count(stream.model) < 20, '未避开繁忙实例')
            elif strategy == 'context_length':
                step(f'短输入预期 {a}，长输入预期 {c}')
                wait(lambda: wins(a) and wins(c, LONG), 45, '长短输入分别命中对应实例')
                fallback = pool.hit(p, prompt=LONG * 16)
                note(f'超出所有区间，实际回退到 {fallback}')
                check(fallback in (a, c), '无匹配范围未回退')
            else:
                for low, high in [('a', 'c'), ('c', 'a')]:
                    step(f'构造负载差异，预期选择 {pool.model}-{low}')
                    metrics(pool, low, running=20 if weights else 0)
                    metrics(pool, high, running=20 if strategy == 'running_requests' else 0,
                            waiting=20 if strategy == 'waiting_requests' else 0,
                            kv=.9 if weights or strategy == 'kv_cache' else .1)
                    wait(lambda: wins(pool.model + '-' + low), 40, '两个副本均稳定命中低负载实例')
                metrics(pool, 'a')
                metrics(pool, 'c')
                wait(both, 40, '负载相同时两个实例均被命中')
                if weights:
                    metrics(pool, 'a', waiting=20, kv=.1)
                    metrics(pool, 'c', waiting=0, kv=.9)
                    wait(lambda: wins(a), 40, '按权重命中模型 a')
                    pool.install(pool.app, 'weighted', weights=dict(weights, kv_cache=1, waiting_requests=100))
                    wait(lambda: wins(c), 40, '调整权重后命中模型 c')
                    check(pool_identities(pool) == baseline, '调整权重发生重启')
    pool.k('label', 'pod', c, 'fixture-pool-')
    pool.k('label', 'pod', a, LABEL + '-')
    metrics(pool, 'a')


def verify_order(enqueued, dispatched, keys=None):
    check(len(enqueued) == 5, '应捕获五个入队事件')
    check(all(e['flowKey'].split(':')[0] == digest(keys[k] if keys else k) for e, k in zip(enqueued, 'LMAAB')), '身份不一致')
    index = {event['requestID']: i for i, event in enumerate(enqueued)}
    check(len(index) == 5, '入队请求 ID 重复')
    order = [index[e['requestID']] for e in dispatched if e['requestID'] in index]
    note(f'实际出队顺序（从 1 编号）{[i+1 for i in order]}，预期 [3, 5, 4, 2, 1] 或 [5, 3, 4, 2, 1]')
    check(order in ([2, 4, 3, 1, 0], [4, 2, 3, 1, 0]), '出队顺序异常 ' + str(order))
    return order


def queue_cases(pool):
    step('开启排队，验证仅 EPP 被替换')
    pool.install(pool.app, auth=True)
    before = pool_identities(pool)
    pool.install(pool.app, queue=True, auth=True)
    enabled = pool_identities(pool)
    check(before['envoy'] == enabled['envoy'] and before['epp'].keys() != enabled['epp'].keys(),
          '开启排队应只替换 EPP')
    dep = 'deployment/' + pool.app + '-epp'
    pool.k('patch', dep, '--type=json', '-p', json.dumps([
        dict(op='add', path='/spec/template/spec/containers/0/args/-', value='--v=5')]))
    pool.roll(dep)
    port = pool.connect()[0]

    def events(name):
        lines = pool.k('logs', dep, '-c', 'epp', '--tail=-1').splitlines()
        records = (json.loads(line) for line in lines if name in line and line.startswith('{'))
        return [event for event in records if event.get('body') == name]

    def release():
        metrics(pool, 'a')

    def send(key, tier):
        return pool.client.request(port, key=key, user=tier)

    metrics(pool, 'a', waiting=20, kv=.95)
    time.sleep(4)
    with ThreadPoolExecutor(6) as workers:
        pending = []
        try:
            # Identify each arrival before releasing saturation. Background probes can
            # also enqueue, and log rotation must not change a request's ordinal.
            seen = {e['requestID'] for e in events('Item enqueued.')}
            enqueued = []
            for key, tier in [('L', 'low'), ('M', 'middle'), ('A', 'high'), ('A', 'high'), ('B', 'high')]:
                ordinal = len(pending) + 1
                note(f'发送第 {ordinal}/5 个请求，优先级 {tier}')
                pending.append(workers.submit(send, key, tier))
                unmatched = 0

                def arrived():
                    nonlocal unmatched
                    records = events('Item enqueued.')
                    unmatched = sum(e['requestID'] not in seen for e in records)
                    for event in records:
                        if event['requestID'] not in seen and event['flowKey'].split(':')[0] == digest(key):
                            seen.add(event['requestID'])
                            enqueued.append(event)
                            return True
                    return False

                try:
                    wait(arrived, 4, f'第 {ordinal} 个请求入队')
                except RuntimeError:
                    note(f'未匹配的新入队事件 {unmatched} 条，当前请求已结束 {pending[-1].done()}')
                    raise
                note(f'第 {ordinal} 个请求已入队')
            check(not any(f.done() for f in pending), '饱和期间提前放行')
            step('队列已满，发送第 6 个请求，验证溢出回退')
            send('overflow', 'middle')
            check(not any(f.done() for f in pending), '队满未及时回退')
        finally:
            release()
        for future in pending:
            future.result()
        note('5 个排队请求均返回 HTTP 200')
    pool.report.meta['queue_dispatch_order'] = verify_order(enqueued, events('Item dispatched.'))
    metrics(pool, 'a', waiting=20, kv=.95)
    try:
        time.sleep(3)
        start = time.monotonic()
        step('低优先级请求超时回退，预期 10 至 19s')
        send('timeout', 'low')
        note(f'实际等待 {time.monotonic()-start:.2f}s')
        check(10 <= time.monotonic() - start <= 19, '排队超时回退异常')
    finally:
        release()
    step('关闭排队，验证仅 EPP 被替换且转发恢复')
    before = pool_identities(pool)
    pool.install(pool.app, auth=True)
    after = pool_identities(pool)
    check(before['envoy'] == after['envoy'] and before['epp'].keys() != after['epp'].keys(),
          '关闭排队应只替换 EPP')
    send('normal', 'middle')
