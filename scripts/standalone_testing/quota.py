"""Counter Service management API and a write-ahead recovery journal."""
import hashlib
import http.client
import json
import os
from urllib.parse import urlencode

from .cluster import check
from .report import note, step


def digest(key):
    return hashlib.sha256(key.encode()).hexdigest()


class Counter:
    def __init__(self, port):
        self.port = port

    def request(self, method, endpoint, data):
        path = '/' + endpoint
        body = None
        if method in ('GET', 'DELETE'):
            path += '?' + urlencode(data)
        else:
            body = json.dumps(data)
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
        try:
            conn.request(method, path, body, {'Content-Type': 'application/json'})
            response = conn.getresponse()
            raw = response.read()
            if method == 'GET' and response.status == 404:
                return None
            check(response.status == 200, f'{method} {endpoint} HTTP {response.status}')
            value = json.loads(raw)
            value.pop('updated_at', None)
            return value
        finally:
            conn.close()


class Journal:
    def __init__(self, api, path, target, restore=False):
        self.api = api
        self.path = path
        self.target = target
        self.entries = []
        if restore:
            saved = json.loads(path.read_text())
            check(saved['target'] == target, '恢复目标与原集群、Release 或 Service 不一致')
            self.entries = saved['entries']
        else:
            check(not path.exists(), '恢复文件已存在')

    def save(self):
        temp = self.path.with_suffix('.tmp')
        with temp.open('w') as out:
            json.dump(dict(target=self.target, entries=self.entries), out, indent=2)
            out.flush()
            os.fsync(out.fileno())
        temp.replace(self.path)
        fd = os.open(self.path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def set(self, identity, limit):
        conn = 'port' in identity
        endpoint = 'conn-quota' if conn else 'token-quota'
        shared = conn and identity['api_key_hash'] == digest('')
        scope = '共享并发' if shared else '独立并发' if conn else 'Token'
        step(f'设置{scope}上限 {limit} 并回读核对')
        current = self.api.request('GET', endpoint, identity)
        item = next((e for e in self.entries if e['identity'] == identity), None)
        if item is None:
            check(shared or current is None, '测试 Key 已有规则，禁止覆盖')
            item = dict(identity=identity, endpoint=endpoint, original=current, expected=current)
            self.entries.append(item)
        check(current == item['expected'], '规则已由其他操作修改')
        field = 'max_concurrent' if conn else 'max_tokens'
        rule = dict(identity, enabled=True, periods=[{field: limit}])
        if current and current.get('description'):
            rule['description'] = current['description']
        item.update(previous=current, expected=rule)
        self.save()
        self.api.request('PUT', endpoint, rule)
        check(self.api.request('GET', endpoint, identity) == rule, '规则回读不一致')
        item.pop('previous')
        self.save()

    def restore(self):
        step(f'恢复 {len(self.entries)} 条规则并核对原值')
        errors = []
        for item in reversed(self.entries.copy()):
            key, endpoint, old = item['identity'], item['endpoint'], item['original']
            try:
                check(endpoint in ('conn-quota', 'token-quota') and
                      key['service'] == self.target['service'] and
                      key.get('port') == (self.target['port'] if endpoint == 'conn-quota' else None),
                      '恢复文件身份不匹配')
                now = self.api.request('GET', endpoint, key)
                if now != old:
                    check(now == item['expected'] or ('previous' in item and now == item['previous']),
                          '规则冲突，未覆盖')
                    if old is None:
                        self.api.request('DELETE', endpoint, key)
                    else:
                        check(all(old.get(k) == v for k, v in key.items()), '备份身份不匹配')
                        self.api.request('PUT', endpoint, old)
                    check(self.api.request('GET', endpoint, key) == old, '恢复回读失败')
                note(f'{endpoint} 已恢复')
                self.entries.remove(item)
                self.save()
            except Exception as exc:
                errors.append(endpoint + ' ' + (str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__))
        check(not errors, '恢复失败 ' + ', '.join(errors))
