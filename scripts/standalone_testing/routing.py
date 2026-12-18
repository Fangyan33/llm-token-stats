import json
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from .cluster import check, wait
from .quota import digest
from .report import Skip

LABEL = 'llm-d.ai/context-length-range'
LONG = 'word ' * 1024


def model_hosts(admin):
    from .target import get
    data = json.loads(get(admin, '/clusters?format=json'))
    cluster = next(c for c in data['cluster_statuses'] if c['name'] == 'models')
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


def attributed_hit(before, after):
    if before.keys() != after.keys():
        raise Skip('采样期间成员变化')
    changes = [k for k in before if before[k][0] != after[k][0]]
    if len(changes) != 1 or after[changes[0]][0] - before[changes[0]][0] != 1:
        raise Skip('上游请求计数变化不唯一，无法归属本次请求')
    return changes[0]


def native_route(client, port, admin, strategy, report):
    def snapshot():
        return counters(model_hosts(admin))

    before = snapshot()
    if any(active for _, active in before.values()):
        raise Skip('存在其他活跃请求，无法隔离选址样本')
    hits = Counter()
    if strategy == 'round_robin':
        for _ in range(4 * len(before)):
            client.request(port)
            after = snapshot()
            hits[attributed_hit(before, after)] += 1
            before = after
        check(hits.keys() == before.keys() and max(hits.values()) - min(hits.values()) <= 2,
              '轮询分布异常')
        return
    with client.stream(port):
        active = snapshot()
        busy = attributed_hit(before, active)
        for _ in range(12):
            if active[busy][1] != 1:
                raise Skip('SSE 持续时间不足，无法验证最少请求选址')
            client.request(port)
            after = snapshot()
            hits[attributed_hit(active, after)] += 1
            active = after
        if active[busy][1] != 1:
            raise Skip('采样结束前 SSE 已释放')
    report.meta['least_request'] = dict(samples=12, busy_hits=hits[busy], members=len(before))
    check(hits[busy] < 12 / len(before), '繁忙实例仍获得过多请求')


def existing_route(client, port, target):
    """Use Envoy endpoint counters for native routing and model identity for EPP."""
    from .target import get
    admin = target.forward(target.pods[0], 9901)
    members = [h['address']['socket_address'] for h in model_hosts(admin)]
    if not 2 <= len(members) <= 8:
        raise Skip('需要 2 至 8 个可区分的模型成员')
    strategy = target.strategy
    if strategy in ('least_request', 'round_robin'):
        return native_route(client, port, admin, strategy, target.report)
    if not client.request(port).model:
        raise Skip('模型未返回 x-model 实例标识')
    pods = {p['status'].get('podIP'): p['metadata'] for p in
            json.loads(target.k('get', 'pod', '-o', 'json'))['items']}
    if any(m['address'] not in pods for m in members):
        raise Skip('有外部成员，无法核对实例身份')
    servers = {pods[m['address']]['name']: m['port_value'] for m in members}
    if len(servers) != len(members):
        raise Skip('同一实例有多个端口')
    if strategy == 'context_length':
        key = target.routing['context_length']['label']
        bands = {pod['name']: pod.get('labels', {}).get(key) for pod in pods.values()
                 if pod['name'] in servers}
        if not all(bands.values()) or len(set(bands.values())) < 2:
            raise Skip('缺少可区分的上下文范围')
        for prompt in ('hi', LONG):
            name = client.request(port, prompt=prompt).model
            if name not in bands:
                raise Skip('x-model 无法对应实际 Pod')
            lo, hi = map(int, bands[name].split('-'))
            check(lo <= (1024 if prompt == LONG else 8) <= hi, '上下文分组异常')
        return

    # Only assert a weighted result when a single member dominates all active scores.
    names = {'running_requests': 'vllm:num_requests_running', 'kv_cache': 'vllm:kv_cache_usage_perc'}
    metrics_used = [names[strategy]] if strategy in names else [names['running_requests']]
    if strategy == 'weighted':
        label = target.routing['context_length']['label']
        if len({p.get('labels', {}).get(label) for p in pods.values() if p['name'] in servers}) > 1:
            raise Skip('各实例上下文得分不可直接比较')
        if 'kv_cache' in target.routing['weights']:
            metrics_used.append(names['kv_cache'])
    forwards = {name: target.forward(name, p) for name, p in servers.items()}

    def best():
        values = {}
        for name, forwarded in forwards.items():
            sample = get(forwarded, '/metrics').decode()
            for metric in metrics_used:
                lines = [line for line in sample.splitlines() if line.split('{')[0].split(' ')[0] == metric]
                if len(lines) != 1:
                    raise Skip('指标缺失或有多组样本')
                values[name, metric] = float(lines[0].split('}')[-1].split()[0]
                                             if '}' in lines[0] else lines[0].split()[1])
        winners = [n for n in servers if all(values[n, m] < values[other, m]
                   for other in servers if other != n for m in metrics_used)]
        if len(winners) != 1:
            raise Skip('没有各项指标均占优的唯一实例')
        return winners[0]

    winner = best()
    time.sleep(2)
    hits = [client.request(port).model for _ in range(4)]
    if best() != winner:
        raise Skip('采样期间负载排名变化')
    check(set(hits) == {winner}, '命中实例与稳定指标排名不符')


def metrics(pool, suffix, running=0, waiting=0, kv=.1):
    values = json.dumps([running, waiting, kv])
    pool.k('exec', pool.model + '-' + suffix, '--', 'sh', '-c',
           "echo '" + values + "' >/tmp/new && mv /tmp/new /tmp/metrics.json")


def routes(pool):
    a, c = pool.model + '-a', pool.model + '-c'
    pool.add_model('c', {'fixture-pool': 'a'})
    pool.k('wait', '--for=condition=Ready', 'pod/' + c, '--timeout=60s')
    for strategy in ('least_request', 'round_robin', 'running_requests', 'kv_cache',
                     'context_length', 'weighted'):
        with pool.report.case('Routing.' + strategy):
            weights = None
            if strategy == 'context_length':
                for name, band in ((a, '0-128'), (c, '129-8192')):
                    pool.k('label', 'pod', name, LABEL + '=' + band, '--overwrite')
            if strategy == 'weighted':
                for name in (a, c):
                    pool.k('label', 'pod', name, LABEL + '=0-8192', '--overwrite')
                weights = dict(context_length=1, running_requests=1, kv_cache=100)
            pool.install(pool.app, strategy, weights=weights)
            ports = pool.connect()
            p = ports[0]

            def wins(name, prompt='hi'):
                return all(pool.hit(port, prompt=prompt) == name for port in ports for _ in range(4))

            if strategy in ('least_request', 'round_robin'):
                wait(lambda: {pool.hit(p) for _ in range(8)} == {a, c}, 30)
                if strategy == 'round_robin':
                    hits = Counter(pool.hit(p) for _ in range(32))
                    check(set(hits) == {a, c} and abs(hits[a] - hits[c]) <= 2, '轮询不均')
                else:
                    with pool.client.stream(p, seconds=8) as stream:
                        hits = [pool.hit(p) for _ in range(40)]
                        check(set(hits) <= {a, c} and hits.count(stream.model) < 20, '未避开繁忙实例')
            elif strategy == 'context_length':
                wait(lambda: wins(a) and wins(c, LONG), 45)
                check(pool.hit(p, prompt=LONG * 16) in (a, c), '无匹配范围未回退')
            else:
                for low, high in [('a', 'c'), ('c', 'a')]:
                    metrics(pool, low, running=20 if weights else 0)
                    metrics(pool, high, running=20 if strategy == 'running_requests' else 0,
                            kv=.1 if strategy == 'running_requests' else .9)
                    wait(lambda: wins(pool.model + '-' + low), 40)
                metrics(pool, 'a')
                metrics(pool, 'c')
                wait(lambda: {pool.hit(p) for _ in range(8)} == {a, c}, 40)
    pool.k('label', 'pod', c, 'fixture-pool-')
    pool.k('label', 'pod', a, LABEL + '-')
    metrics(pool, 'a')


def verify_order(enqueued, dispatched, keys=None):
    check(len(enqueued) == 5, '应捕获五个入队事件')
    check(all(e['flowKey'].split(':')[0] == digest(keys[k] if keys else k) for e, k in zip(enqueued, 'LMAAB')), '身份不一致')
    index = {event['requestID']: i for i, event in enumerate(enqueued)}
    check(len(index) == 5, '入队请求 ID 重复')
    order = [index[e['requestID']] for e in dispatched if e['requestID'] in index]
    check(order in ([2, 4, 3, 1, 0], [4, 2, 3, 1, 0]), '出队顺序异常 ' + str(order))
    return order


def queue_cases(pool):
    pool.install(pool.app, queue=True, auth=True)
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
                pending.append(workers.submit(send, key, tier))
                def arrived():
                    for event in events('Item enqueued.'):
                        if event['requestID'] not in seen and event['flowKey'].split(':')[0] == digest(key):
                            seen.add(event['requestID'])
                            enqueued.append(event)
                            return True
                    return False

                wait(arrived, 4)
            check(not any(f.done() for f in pending), '饱和期间提前放行')
            send('overflow', 'middle')
            check(not any(f.done() for f in pending), '队满未及时回退')
        finally:
            release()
        for future in pending:
            future.result()
    pool.report.meta['queue_dispatch_order'] = verify_order(enqueued, events('Item dispatched.'))
    metrics(pool, 'a', waiting=20, kv=.95)
    try:
        time.sleep(3)
        start = time.monotonic()
        send('timeout', 'low')
        check(10 <= time.monotonic() - start <= 19, '排队超时回退异常')
    finally:
        release()
