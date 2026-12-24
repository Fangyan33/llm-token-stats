"""Bounded HTTP probes. Never include payloads, credentials or response text in diagnostics."""
from contextlib import contextmanager
import hashlib
import http.client
import json
import time
from urllib.parse import urlsplit
import uuid

from .cluster import check
from .report import note


def verify_forward(resp, body):
    check(not resp.getheader('x-leaked'), '模型收到了内部调度头')
    check(resp.getheader('x-sha') == hashlib.sha256(body).hexdigest(), '正文发生变化')


class Client:
    def __init__(self, model, key, user, fixture=False):
        self.model, self.key, self.user, self.fixture = model, key, user, fixture

    def send(self, target, stream=False, key=None, user=None, prompt='hi', headers=None,
             path='/v1/chat/completions', seconds=4, stream_tokens=256, ignore_eos=False):
        url = urlsplit(target if isinstance(target, str) else f'http://127.0.0.1:{target}')
        check(url.scheme in ('http', 'https') and url.hostname and not url.username
              and not url.query and not url.fragment, '入口 URL 无效')
        cls = http.client.HTTPSConnection if url.scheme == 'https' else http.client.HTTPConnection
        conn = cls(url.hostname, url.port, timeout=60)
        rid = 'smoke-' + uuid.uuid4().hex
        fields = {'Connection': 'close', 'Content-Type': 'application/json', 'x-sfe-request-id': rid,
                  'x-sfe-api-key': self.key if key is None else key,
                  'x-sfe-user-id': self.user if user is None else user}
        data = dict(messages=[dict(role='user', content=prompt)],
                    stream=stream, max_tokens=stream_tokens if stream else 16)
        if self.model:
            data['model'] = self.model
        if stream:
            if ignore_eos:
                data['ignore_eos'] = True
            data['stream_options'] = {'include_usage': True}
            if self.fixture:
                fields['x-stream'] = str(seconds)
        if isinstance(target, int):
            fields['Host'] = 'smoke.test.local'
        fields.update(headers or {})
        body = json.dumps(data).encode()
        try:
            conn.request('POST', url.path.rstrip('/') + path, body, fields)
            resp = conn.getresponse()
            resp.rid = rid
            resp.model = resp.getheader('x-model')
            if self.fixture and resp.status == 200:
                verify_forward(resp, body)
            return resp
        finally:
            conn.close()

    def request(self, target, status=200, reason=None, auth_code=None, **kwargs):
        start = time.monotonic()
        dest = f'本地转发端口 {target}' if isinstance(target, int) else '外部入口'
        note(f'发送普通请求 → {dest}，预期 HTTP {status}')
        with self.send(target, **kwargs) as resp:
            note(f'实际 HTTP {resp.status}，响应头耗时 {time.monotonic()-start:.3f}s')
            check(resp.status == status, f'预期 HTTP {status}，实际 {resp.status}')
            raw = resp.read(8388609)
            check(len(raw) <= 8388608, '响应超过 8 MiB')
            if auth_code:
                code = json.loads(raw)['error']['code']
                safe = code if code in ('missing_api_key', 'invalid_api_key', 'service_not_allowed') else '未知'
                note(f'认证错误码预期 {auth_code}，实际 {safe}')
                check(code == auth_code, '认证拒绝来源错误')
            if reason:
                check(raw == reason.encode(), '拒绝来源与预期不符')
                note('拒绝来源与预期一致')
            resp.data = {}
            if status == 200:
                resp.data = json.loads(raw)
                check(isinstance(resp.data.get('choices'), list), '模型响应缺少 choices')
            return resp

    @contextmanager
    def stream(self, target, *, close_after_first=False, **kwargs):
        start = time.monotonic()
        dest = f'本地转发端口 {target}' if isinstance(target, int) else '外部入口'
        note(f'发送 SSE 请求 → {dest}，预期 HTTP 200')
        with self.send(target, stream=True, **kwargs) as resp:
            note(f'SSE 实际 HTTP {resp.status}')
            check(resp.status == 200, f'SSE HTTP {resp.status}')
            resp.data = {}
            started = False
            size = 0
            for line in resp:
                size += len(line)
                check(size <= 8388608, 'SSE 超过 8 MiB')
                if not line.startswith(b'data:'):
                    continue
                data = line[5:].strip()
                if data == b'[DONE]':
                    check(started, 'SSE 无数据')
                    note(f'SSE 收到结束标记，耗时 {time.monotonic()-start:.3f}s')
                    return
                chunk = json.loads(data)
                if chunk.get('usage'):
                    resp.data['usage'] = chunk['usage']
                if not started:
                    started = True
                    note(f'SSE 收到首片，耗时 {time.monotonic()-start:.3f}s')
                    yield resp
                    if close_after_first:
                        note('按计划提前关闭 SSE')
                        return
            raise RuntimeError('SSE 缺少结束标记')
