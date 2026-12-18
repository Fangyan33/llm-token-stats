import json
import time
import traceback
from contextlib import contextmanager


class Skip(Exception):
    pass


class Report:
    def __init__(self, out, meta):
        self.out, self.meta, self.rows = out, meta, []

    def add(self, name, status, detail='', seconds=0):
        self.rows.append(dict(name=name, status=status, detail=detail, seconds=round(seconds, 3)))
        print(f'[{status}] {name} {detail}', flush=True)
        self.save()

    def save(self):
        (self.out / 'report.json').write_text(json.dumps(
            dict(target=self.meta, cases=self.rows), indent=2, ensure_ascii=False))
        lines = ['# 独立 Envoy 冒烟测试', '', '~~~json', json.dumps(self.meta, ensure_ascii=False,
                 indent=2), '~~~', '', '| 用例 | 结果 | 秒 | 说明 |', '|---|---|---|---|']
        for r in self.rows:
            lines.append('| {name} | {status} | {seconds} | {detail} |'.format(**r))
        (self.out / 'report.md').write_text('\n'.join(lines) + '\n')

    @contextmanager
    def case(self, name, fatal=False):
        start = time.monotonic()
        try:
            yield
        except Skip as exc:
            self.add(name, 'SKIP', str(exc), time.monotonic()-start)
        except BaseException as exc:
            detail = str(exc) if type(exc) is RuntimeError else type(exc).__name__
            frame = traceback.extract_tb(exc.__traceback__)[-1]
            self.add(name, 'FAIL', f'{detail} ({frame.name} L{frame.lineno})', time.monotonic()-start)
            if fatal or not isinstance(exc, Exception):
                raise
        else:
            self.add(name, 'PASS', seconds=time.monotonic()-start)

    def success(self, strict):
        return (any(r['status'] == 'PASS' for r in self.rows) and
                not any(r['status'] == 'FAIL' or (strict and r['status'] == 'SKIP') for r in self.rows))
