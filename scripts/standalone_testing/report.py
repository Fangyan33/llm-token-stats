import json
import time
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from threading import Event, Lock, Thread


# Scope helpers to the active smoke case. Shared cluster helpers also run outside smoke tests.
_active = ContextVar('smoke_report', default=None)


def note(message):
    report = _active.get()
    if report:
        report.line('  ' * len(report.steps) + message)


def step(message):
    report = _active.get()
    if report:
        report.steps[-1] += 1
        note(f'[{report.steps[-1]}] {message}')


def numeric(value):
    return str(value) if type(value) in (float, int) or (
        isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20) else '未知'


class Skip(Exception):
    pass


class Report:
    def __init__(self, out, meta):
        self.out, self.meta, self.rows = out, meta, []
        self.steps = []
        self.lock = Lock()
        self.log_failed = False
        self.last_output = time.monotonic()

    def line(self, message):
        with self.lock:
            # A closed console or unwritable trace must not prevent entering a cleanup case.
            if not self.log_failed:
                try:
                    with (self.out / 'execution.log').open('a', encoding='utf-8') as log:
                        print(message, file=log)
                except OSError:
                    self.log_failed = True
                    message += '\n[WARN] execution.log 写入失败，后续日志仅输出到终端'
            try:
                print(message, flush=True)
            except (OSError, UnicodeError):
                pass
            self.last_output = time.monotonic()

    @contextmanager
    def progress(self, name, start):
        # Keep blocking requests and rollout waits visible without changing their deadlines.
        done = Event()
        self.steps.append(0)
        token = _active.set(self)
        depth = len(self.steps)
        prefix = '  ' * depth

        def heartbeat():
            while not done.wait(max(0.2, self.last_output + 5 - time.monotonic())):
                now = time.monotonic()
                if now - self.last_output >= 5 and len(self.steps) == depth:
                    self.line(f'{prefix}{name} 仍在执行，已用 {now-start:.1f}s')

        worker = Thread(target=heartbeat, daemon=True)
        try:
            try:
                worker.start()
            except RuntimeError:
                note('无法启动进度提示，继续执行用例')
            yield
        finally:
            done.set()
            self.steps.pop()
            _active.reset(token)
            if worker.is_alive():
                worker.join()

    def add(self, name, status, detail='', seconds=0):
        self.rows.append(dict(name=name, status=status, detail=detail, seconds=round(seconds, 3)))
        prefix = '  ' * len(self.steps)
        self.line(f'{prefix}[{status}] {name} ({seconds:.3f}s) {detail}'.rstrip())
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
        self.line('  ' * len(self.steps) + '[RUN] ' + name)
        try:
            with self.progress(name, start):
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
