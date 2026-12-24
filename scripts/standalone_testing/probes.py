import signal
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager

from .cluster import check, wait
from .quota import Journal, digest
from .report import Skip, step, note, numeric


@contextmanager
def rule_deadline():
    # A peer sending SSE heartbeats indefinitely must not hold a shared override.
    def expired(signum, frame):
        raise RuntimeError('限流测试超过 120 秒，开始恢复规则')

    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(120)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def usage(response):
    data = response.data.get('usage')
    if not data:
        raise Skip('模型未上报 usage')
    return data['prompt_tokens'], data['completion_tokens']


def verify_events(sql, responses, timeout):
    ids = ','.join("'" + r.rid + "'" for r, _ in responses)
    query = ('SELECT logical_request_id, observation_id, event_type, gateway_instance_id, '
             'input_tokens, output_tokens FROM events_raw WHERE logical_request_id IN (' + ids + ')')

    step(f'查询 {len(responses)} 个请求的 Doris 事件，预期每个请求各有一条开始和用量事件')
    last = None

    def complete():
        nonlocal last
        rows = sql(query)
        if last != len(rows):
            note(f'已查到 {len(rows)}/{2*len(responses)} 条事件')
            last = len(rows)
        for index, (resp, pod) in enumerate(responses, 1):
            events = [row for row in rows if row[0] == resp.rid]
            if len(events) < 2:
                return False
            check(len(events) == 2 and len({e[1] for e in events}) == 1 and
                  {e[2] for e in events} == {'request_started', 'usage_observed'}, '事件重复或缺失')
            check(all(e[3] in pod for e in events), '网关实例不一致')
            observed = next(e for e in events if e[2] == 'usage_observed')
            expected = usage(resp)
            note(f'请求 {index} 事件无重复，输入/输出 Token 预期 {numeric(expected[0])}/{numeric(expected[1])}，'
                 f'实际 {numeric(observed[4])}/{numeric(observed[5])}')
            check(tuple(map(str, observed[4:])) == tuple(map(str, expected)), 'Token 用量不一致')
        return True

    wait(complete, timeout, 'Doris 事件可见')


class Probes:
    def __init__(self, client, ports, api, target, report, groups, sql, timeout):
        self.client, self.ports, self.api, self.target = client, ports, api, target
        self.report, self.groups, self.sql, self.timeout = report, groups, sql, timeout
        self.a, self.b = list(ports)[0], list(ports)[-1]
        self.shared = dict(service=target['service'], port=target['port'], api_key_hash=digest(''))
        self.private = dict(self.shared, api_key_hash=digest(client.key))
        self.token = dict(service=target['service'], api_key_hash=digest(client.key))

    def forward(self, url=None):
        responses = []
        if self.groups.intersection({'forward', 'collection'}):
            for port, pod in self.ports.items():
                with self.report.case('Forward.' + pod.split('/')[-1]):
                    step(f'向 {pod} 发送 1 个普通请求和 1 个 SSE 请求')
                    responses.append((self.client.request(port), {pod}))
                    with self.client.stream(port) as stream:
                        responses.append((stream, {pod}))
            if url:
                with self.report.case('Forward.External'):
                    step('通过外部入口验证普通请求')
                    responses.append((self.client.request(url), set(self.ports.values())))
        if 'collection' in self.groups:
            with self.report.case('Collection.EventsAndTokens'):
                note(f'待核对 {len(responses)} 个已完成的请求')
                if not self.sql:
                    raise Skip('缺少 SMOKE_DORIS_DSN')
                check(responses, '无可验证的请求')
                verify_events(self.sql, responses, self.timeout)

    def count(self, identity):
        count = self.api.request('POST', 'conn-quota/usage', identity)['current_count']
        scope = '共享' if identity == self.shared else '独立'
        note(f'{scope}槽当前占用 {numeric(count)}')
        return count

    def shared_reject(self, book, peer):
        check(self.count(self.shared) == 0, '存在共享槽占用，停止修改')
        book.set(self.shared, 1)
        self.overlap(False)
        if peer:
            with self.report.case('Concurrency.RenewalAndIsolation', fatal=True):
                step('保持 1 个 SSE 请求，验证另一推理池正常转发')
                with self.client.stream(self.a, seconds=35):
                    self.client.request(peer)
                    step('保持 SSE 31s，验证跨池隔离和初始租期结束后的续租')
                    time.sleep(31)
                    check(self.count(self.shared) == 1, '超过初始租期后共享槽丢失')
                    self.client.request(self.b, 429, 'Concurrent request limit exceeded')
                wait(lambda: self.count(self.shared) == 0, 10, '共享槽释放')

    def overlap(self, borrow):
        def occupied():
            return self.count(self.shared) == 1 and (not borrow or self.count(self.private) == 1)

        def released():
            return self.count(self.shared) == 0 and (not borrow or self.count(self.private) == 0)

        for attempt in range(3):
            step(f'第 {attempt+1}/3 次尝试，构造 {2 if borrow else 1} 个 SSE，槽满时预期 HTTP 429')
            wait(released, 10, '并发槽可用')
            with ExitStack() as stack:
                if borrow:
                    # Start both streams before waiting for either model's first token.
                    peer = stack.enter_context(ExitStack())
                    with ThreadPoolExecutor(1) as worker:
                        ready = worker.submit(peer.enter_context, self.client.stream(self.b, seconds=8))
                        stack.enter_context(self.client.stream(self.a))
                        ready.result()
                        note('两个 SSE 均已收到首片')
                else:
                    stack.enter_context(self.client.stream(self.a))
                if not occupied():
                    continue
                self.client.request(self.b, 429, 'Concurrent request limit exceeded')
                if occupied():
                    break
        else:
            raise RuntimeError('三次 SSE 均未能维持所需并发槽的同时占用')
        step('等待槽位释放，再次请求应放行')
        wait(released, 10, '并发槽释放')
        self.client.request(self.b)

    def concurrency(self, book, private, shared, peer):
        check(self.api.request('GET', 'conn-quota', self.private) is None, '测试 Key 已有独立规则')
        check(self.api.request('GET', 'token-quota', self.token) is None, '测试 Key 已有 Token 规则')
        if shared:
            with self.report.case('Concurrency.SharedRejectRelease', fatal=True):
                self.shared_reject(book, peer)
            self.report.add('Concurrency.CrossReplica', 'PASS' if self.a != self.b else 'N/A',
                            f'{self.ports[self.a]} → {self.ports[self.b]}' if self.a != self.b else '只有一个副本')
        if private:
            if not self.api.request('GET', 'conn-quota', self.shared):
                raise Skip('缺少共享规则')
            with self.report.case('Concurrency.Independent', fatal=True):
                book.set(self.private, 1)
                before = self.count(self.shared)
                with self.client.stream(self.a):
                    check(self.count(self.private) == 1 and self.count(self.shared) == before,
                          '独立槽占用或共享槽变化异常')
                wait(lambda: self.count(self.private) == 0, 10, '独立槽释放')
            if shared:
                with self.report.case('Concurrency.BorrowShared', fatal=True):
                    self.overlap(True)

    def charge(self, book, other):
        book.set(self.token, 1000000)
        expected = sum(usage(self.client.request(self.a)))
        check(expected > 0, '未产生可验证的用量')

        def charged():
            actual = self.api.request('POST', 'token-quota/usage',
                                      dict(self.token, user_id=self.client.user))['used_tokens']
            note(f'Token 扣减预期 {numeric(expected)}，实际 {numeric(actual)}')
            return actual == expected

        wait(charged, 45, 'Token 扣减入账')
        if other:
            step('验证另一用户用量为零及缺少身份时拒绝')
            second = dict(self.token, user_id='another')
            check(self.api.request('POST', 'token-quota/usage', second)['used_tokens'] == 0,
                  '用户额度未隔离')
            self.client.request(self.a, 400, user='')
            self.client.request(self.b, user='another')
        book.set(self.token, 0)
        denied = self.client.request(self.b, 429, 'Token quota exceeded')
        retry = int(denied.getheader('Retry-After', '0'))
        note(f'Retry-After={retry}，预期大于 0')
        check(retry > 0, '缺少有效 Retry-After')
        if other:
            self.client.request(other)
            book.set(self.shared, 1)
            self.client.request(self.a, 429, 'Token quota exceeded')
            check(self.count(self.shared) == 0, 'Token 拒绝后仍占用并发槽')
            note('Token 拒绝后共享并发槽未被占用')

    def quotas(self, private, shared, other=None):
        for group, enabled in [('concurrency', shared or private), ('token', private)]:
            if group not in self.groups:
                continue
            if not enabled:
                with self.report.case(group + '.ReadOnly'):
                    step('只读检查规则，存在时查询用量')
                    if group == 'concurrency':
                        keys = [self.shared] + ([self.private] if self.client.key else [])
                        for key in keys:
                            if self.api.request('GET', 'conn-quota', key):
                                self.count(key)
                            else:
                                note(('共享' if key == self.shared else '独立') + '并发规则不存在')
                    elif not self.client.key:
                        raise Skip('未提供查询 Token 规则所需的 SMOKE_API_KEY')
                    elif self.api.request('GET', 'token-quota', self.token):
                        usage_data = self.api.request('POST', 'token-quota/usage',
                                                      dict(self.token, user_id=self.client.user))
                        note(f"已用 Token {numeric(usage_data.get('used_tokens'))}")
                    else:
                        note('Token 规则不存在')
                self.report.add(group + '.Reject', 'N/A', '未开启临时规则')
                continue
            book = Journal(self.api, self.report.out / (group + '.json'), self.target)
            try:
                with self.report.case(group + '.Quota'), rule_deadline():
                    step('验证临时规则生效及拒绝行为')
                    if group == 'concurrency':
                        self.concurrency(book, private, shared, other)
                    else:
                        self.charge(book, other)
            finally:
                with self.report.case('Cleanup.' + group, fatal=True):
                    book.restore()
            if group == 'token':
                with self.report.case('Token.Recovery'):
                    step('撤销临时规则后验证请求放行')
                    self.client.request(self.a)
