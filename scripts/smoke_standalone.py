"""Inspect an explicit Helm release or run its images in a fresh sandbox."""
import argparse
from collections import Counter
import os
from pathlib import Path
import re
import signal
import uuid

from standalone_testing.report import Report
from standalone_testing.target import Target

GROUPS = set('basic forward collection auth concurrency token routing queue discovery fault'.split())


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--restore', action='store_true')
    for name in ('context', 'namespace', 'release', 'model', 'mode', 'groups'):
        parser.add_argument('--' + name, default=os.getenv(name.upper(), ''))
    args = parser.parse_args()
    args.mode = args.mode or 'existing'
    args.url = os.getenv('BASE_URL')
    args.groups = set(args.groups.split(',')) if args.groups else GROUPS
    if not args.groups <= GROUPS or args.mode not in ('existing', 'full'):
        parser.error('MODE 或 GROUPS 不正确')
    for name, flag in [('private', 'ENABLE_QUOTA_TEST'), ('shared', 'ENABLE_SHARED_QUOTA_TEST'),
                       ('fault', 'ENABLE_FAULT_TEST'), ('queue', 'ENABLE_QUEUE_TEST'), ('strict', 'STRICT')]:
        value = os.getenv(flag, 'false')
        if value not in ('true', 'false'):
            parser.error(flag + ' 必须为 true 或 false')
        setattr(args, name, value == 'true')
    if not args.context or not all(re.fullmatch('[a-z0-9][a-z0-9-]*', value)
                                   for value in (args.namespace, args.release)):
        parser.error('必须指定 CONTEXT、NAMESPACE 和 RELEASE')
    if args.restore:
        args.restore = os.getenv('RUN_ID', '')
        if not re.fullmatch('[0-9a-f]{32}', args.restore) or args.mode != 'existing':
            parser.error('恢复需要 RUN_ID 和 existing 模式')
    return args


def interrupt(signum, frame):
    raise KeyboardInterrupt()


def main():
    opts = options()
    signal.signal(signal.SIGTERM, interrupt)
    run = uuid.uuid4().hex
    out = Path('dist/smoke') / run
    out.mkdir(parents=True, mode=0o700)
    report = Report(out, dict(context=opts.context, namespace=opts.namespace,
                              release=opts.release, mode='restore' if opts.restore else opts.mode))
    report.line(f'报告目录 {out}')
    target = Target(opts, report)
    try:
        with report.case('Release', fatal=True):
            target.inspect()
        if opts.mode == 'existing':
            target.existing(opts.groups)
        else:
            from standalone_testing.full import Full
            Full(target).run()
    except (Exception, KeyboardInterrupt) as exc:
        report.add('Run', 'FAIL', str(exc) if type(exc) is RuntimeError else type(exc).__name__)
    finally:
        target.close()
    report.line(str(dict(Counter(r['status'] for r in report.rows))))
    if any(r['status'] == 'FAIL' and r['name'].startswith(('Cleanup.', 'Restore.')) for r in report.rows):
        if opts.mode == 'existing':
            report.line('make smoke-test-standalone-restore CONTEXT=%s NAMESPACE=%s RELEASE=%s RUN_ID=%s' %
                  (opts.context, opts.namespace, opts.release, opts.restore or run))
    return 0 if report.success(opts.strict or opts.mode == 'full') else 1


if __name__ == '__main__':
    raise SystemExit(main())
