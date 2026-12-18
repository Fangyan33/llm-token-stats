import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

import smoke_standalone as smoke
from standalone_testing.quota import Journal, digest
from standalone_testing.client import Client
from standalone_testing.probes import Probes, verify_events
from standalone_testing.report import Report
from standalone_testing.routing import verify_order


class Rules:
    def __init__(self):
        self.rules = {}
        self.writes = []

    def request(self, method, endpoint, key):
        identity = endpoint, key['api_key_hash']
        if method == 'GET':
            return self.rules.get(identity)
        self.writes.append((method, identity))
        if method == 'PUT':
            self.rules[identity] = key
        else:
            self.rules.pop(identity)


class SmokeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'journal.json'
        self.target = dict(context='test', uid='uid', service='ai/one', port=8080)
        self.key = dict(service='ai/one', port=8080, api_key_hash=digest(''))
        self.private = dict(self.key, api_key_hash=digest('test'))
        self.api = Rules()
        self.book = Journal(self.api, self.path, self.target)

    def test_defaults_and_explicit_release(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(sys, 'argv', [
                'smoke', '--context', 'cluster', '--namespace', 'ai', '--model', 'test']):
            with self.assertRaises(SystemExit), patch('sys.stderr', io.StringIO()):
                smoke.options()
            sys.argv += ['--release', 'one']
            opts = smoke.options()
            self.assertFalse(opts.private or opts.shared)
            self.assertEqual(opts.mode, 'existing')
            os.environ['ENABLE_QUOTA_TEST'] = 'true'
            self.assertTrue(smoke.options().private)
            self.assertFalse(smoke.options().shared)

    def test_recover_after_interruption(self):
        old = dict(self.key, enabled=False, description='original',
                   periods=[dict(start='01:00', end='03:00', max_concurrent=4),
                            dict(start='05:00', end='06:00', max_concurrent=3)])
        self.api.request('PUT', 'conn-quota', old)
        self.book.set(self.key, 1)
        self.book.set(self.private, 1)
        self.assertNotIn('"test-key"', self.path.read_text())
        with self.assertRaises(RuntimeError):
            Journal(self.api, self.path, dict(self.target, uid='another'), True)
        retry = Journal(self.api, self.path, self.target, True)
        retry.restore()
        self.assertEqual(self.api.request('GET', 'conn-quota', self.key), old)
        self.assertEqual(self.api.writes[-2][0], 'DELETE')
        self.assertFalse(json.loads(self.path.read_text())['entries'])

    def test_conflict_and_originally_absent(self):
        self.book.set(self.key, 1)
        altered = dict(self.key, enabled=True, periods=[dict(max_concurrent=5)])
        self.api.request('PUT', 'conn-quota', altered)
        with self.assertRaises(RuntimeError):
            self.book.restore()
        self.assertEqual(self.api.request('GET', 'conn-quota', self.key), altered)
        self.api.request('DELETE', 'conn-quota', self.key)
        self.book.restore()
        self.assertFalse(self.api.rules)

    def test_no_overwrite(self):
        self.api.request('PUT', 'conn-quota', self.private)
        with self.assertRaises(RuntimeError):
            self.book.set(self.private, 1)
        self.assertEqual(len(self.api.writes), 1)

    def test_lost_put_response(self):
        request = self.api.request

        def lost(method, *args):
            result = request(method, *args)
            if method == 'PUT':
                raise TimeoutError()
            return result

        with patch.object(self.api, 'request', lost), self.assertRaises(TimeoutError):
            self.book.set(self.key, 1)
        Journal(self.api, self.path, self.target, True).restore()
        self.assertFalse(self.api.rules)

    def test_event_identity_usage_duplicates(self):
        response = SimpleNamespace(rid='id', data=dict(usage=dict(prompt_tokens=2, completion_tokens=3)))
        rows = [['id', 'obs', 'request_started', 'ai/a', None, None],
                ['id', 'obs', 'usage_observed', 'ai/a', 2, 3]]

        def verify(data):
            verify_events(lambda sql: data, [(response, {'ai/a'})], 0)
        verify(rows)
        for data in [rows * 2, rows[:1], [rows[0], rows[1][:5] + [4]]]:
            with self.assertRaises(RuntimeError):
                verify(data)

    def test_queue_correlation_and_order(self):
        requests = [dict(requestID=str(i), flowKey=digest(key) + ':0')
                    for i, key in enumerate('LMAAB')]
        extra = dict(requestID='other', flowKey='anonymous:0')
        for order in ([2, 4, 3, 1, 0], [4, 2, 3, 1, 0]):
            events = [extra] + [requests[i] for i in order]
            self.assertEqual(verify_order(requests, events), order)
        for order in ([2, 4, 3, 1], [2, 4, 3, 1, 1, 0], [3, 4, 2, 1, 0],
                      [2, 3, 4, 1, 0], [2, 4, 3, 0, 1]):
            with self.assertRaises(RuntimeError):
                verify_order(requests, [requests[i] for i in order])

    def test_default_is_read_only(self):
        report = Report(self.path.parent, {})
        probe = Probes(Client('model', '', 'user'), {1: 'ai/one-0'}, self.api, self.target,
                       report, {'concurrency', 'token'}, None, 0)
        with patch('sys.stdout', io.StringIO()):
            probe.quotas(False, False)
        self.assertEqual(self.api.writes, [])
        self.assertEqual([r['status'] for r in report.rows], ['PASS', 'N/A', 'SKIP', 'N/A'])
        self.assertFalse(report.success(True))

    def test_shared_busy_leaves_original_intact(self):
        probe = Probes(Client('test', 'key', 'user'), {1: 'ai/one-0'}, self.api, self.target,
                       Report(self.path.parent, {}), {'concurrency'}, None, 0)
        with patch.object(probe, 'count', return_value=1), self.assertRaises(RuntimeError):
            probe.shared_reject(self.book, None)
        self.assertFalse(self.api.writes)

    def test_rejection_source(self):
        client = Client('test', 'example', 'example')
        response = MagicMock()
        response.__enter__.return_value = response
        response.status = 429
        with patch.object(client, 'send', return_value=response):
            for body in (b'Token quota exceeded', b'upstream error'):
                response.read.return_value = body
                with self.assertRaises(RuntimeError):
                    client.request(1234, 429, 'Concurrent request limit exceeded')
            response.read.return_value = b'Concurrent request limit exceeded'
            client.request(1234, 429, 'Concurrent request limit exceeded')

    def test_pending_write_preserves_prior_test_rule(self):
        token = dict(service='ai/one', api_key_hash=digest('dedicated'))
        self.book.set(token, 100)
        request = self.api.request

        def lost(method, *args):
            if method == 'PUT':
                raise TimeoutError()
            return request(method, *args)

        with patch.object(self.api, 'request', lost), self.assertRaises(TimeoutError):
            self.book.set(token, 0)
        Journal(self.api, self.path, self.target, True).restore()
        self.assertFalse(self.api.rules)

    @patch('sys.stdout', new_callable=io.StringIO)
    def test_strict(self, output):
        report = Report(self.path.parent, {})
        report.add('one', 'PASS')
        report.add('two', 'SKIP')
        self.assertTrue(report.success(False))
        self.assertFalse(report.success(True))
        report.add('cleanup', 'FAIL')
        self.assertFalse(report.success(False))
