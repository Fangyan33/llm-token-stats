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
from standalone_testing.report import Report, step
from standalone_testing.routing import (attributed_hit, counters, existing_route, load_value,
                                        preferred, verify_order)
from standalone_testing.report import Skip
from standalone_testing.live_queue import (identities, low_priority_outcomes, restore_queue,
                                           saturation, simulator_metrics)
from standalone_testing.fault import broken_config, switch, volume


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
            self.assertFalse(opts.private or opts.shared or opts.queue or opts.fault)
            os.environ['ENABLE_QUEUE_TEST'] = 'true'
            self.assertTrue(smoke.options().queue)
            self.assertFalse(smoke.options().fault)
            self.assertEqual(opts.mode, 'existing')
            os.environ['ENABLE_QUOTA_TEST'] = 'true'
            self.assertTrue(smoke.options().private)
            self.assertFalse(smoke.options().shared)

    def test_simulator_metrics(self):
        config = simulator_metrics('  - type: core-metrics-extractor')
        settings = json.loads(config.split('parameters: ')[1])
        self.assertEqual({e['name']: e['kvUsageSpec'] for e in settings['engineConfigs']},
                         {'vllm-mock': 'vllm:num_requests_running', 'sglang-mock': 'sglang:num_running_reqs'})
        with self.assertRaises(RuntimeError):
            simulator_metrics('')

    def test_borrow_requires_both_slots(self):
        client = MagicMock(key='test')
        probes = Probes(client, {1: 'a', 2: 'b'}, self.api, self.target, None, set(), None, 0)
        # Released, shared only, released, both occupied before and after denial, released.
        probes.count = MagicMock(side_effect=[0, 0, 1, 0, 0, 0, 1, 1, 1, 1, 0, 0])
        probes.overlap(True)
        self.assertEqual(client.stream.call_count, 4)
        self.assertEqual(client.request.call_count, 2)
        client.request.assert_any_call(2, 429, 'Concurrent request limit exceeded')

    def test_auth_code_must_match_status(self):
        client = Client('', 'test', 'user')
        with patch.object(client, 'send') as send:
            resp = send.return_value.__enter__.return_value
            resp.status = 403
            resp.read.return_value = b'{"error":{"code":"service_not_allowed"}}'
            client.request(1, 403, auth_code='service_not_allowed')
            with self.assertRaises(RuntimeError):
                client.request(1, 403, auth_code='invalid_api_key')

    def test_queue_timeout_outcomes(self):
        metric = 'llm_d_epp_flow_control_requests_total'
        sample = '\n'.join([
            metric + '{inference_pool="p",outcome="EvictedTTL",priority="-10"} 2',
            metric + '{outcome="Dispatched",priority="-10"} 3',
            metric + '{outcome="EvictedTTL",priority="100"} 4',
            metric + '{outcome="EvictedTTL",priority="-100"} 5'])
        self.assertEqual(low_priority_outcomes(''), (0, 0))
        self.assertEqual(low_priority_outcomes(sample), (5, 2))

    def test_queue_effective_saturation(self):
        metric = 'llm_d_epp_flow_control_pool_saturation'
        raw = metric + '{stage="raw"} 2'
        self.assertIsNone(saturation(raw))
        self.assertEqual(saturation(raw + '\n' + metric + '{pool="a",stage="effective"} 1.25'), 1.25)

    def test_queue_identities(self):
        keys = identities(False, 'run')
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RuntimeError):
                identities(True, 'run')
            os.environ.update({'SMOKE_QUEUE_KEY_' + k: v for k, v in keys.items()})
            self.assertEqual(identities(True, 'run'), keys)
            os.environ['SMOKE_QUEUE_KEY_B'] = keys['A']
            with self.assertRaises(RuntimeError):
                identities(True, 'run')
        events = [dict(requestID=i, flowKey=digest(keys[k]) + ':0') for i, k in enumerate('LMAAB')]
        order = [2, 4, 3, 1, 0]
        self.assertEqual(verify_order(events, [events[i] for i in order], keys), order)
        with self.assertRaises(RuntimeError):
            verify_order(events, events, keys)

    def test_queue_restore_conflict(self):
        target = MagicMock(identity=self.target, app='app')
        self.path.write_text(json.dumps(dict(target=self.target, uid='sts')))
        target.resource.return_value = dict(spec=dict(template=dict(spec=dict(
            volumes=[dict(name='config', configMap=dict(name='another'))]))))
        with self.assertRaises(RuntimeError):
            restore_queue(target, self.path)
        target.k.assert_not_called()

    def test_optional_model(self):
        env = dict(CONTEXT='cluster', NAMESPACE='ai', RELEASE='one')
        for model in (None, '', 'deepseek-v3'):
            if model is not None:
                env['MODEL'] = model
            with self.subTest(model=model), patch.dict(os.environ, env, clear=True), \
                    patch.object(sys, 'argv', ['smoke']), patch('http.client.HTTPConnection') as http:
                client = Client(smoke.options().model, '', 'user')
                for stream in (False, True):
                    client.send(8080, stream=stream)
                    body = json.loads(http.return_value.request.call_args.args[2])
                    self.assertEqual(body['stream'], stream)
                    if model:
                        self.assertEqual(body['model'], model)
                    else:
                        self.assertNotIn('model', body)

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

    def test_engine_gauges(self):
        self.assertEqual(load_value('sglang:num_queue_reqs{priority="low"} 1\n'
                                    'sglang:num_queue_reqs{priority=""} 3', 'waiting_requests'), 3)
        self.assertEqual(load_value('vllm:num_requests_waiting 5', 'waiting_requests'), 5)
        self.assertEqual(load_value('vllm:num_requests_running 3', 'running_requests'), 3)
        self.assertEqual(load_value('sglang:num_running_reqs{priority="high"} 1\n'
                                    'sglang:num_running_reqs{priority="",model_name="m"} 2',
                                    'running_requests'), 2)
        self.assertEqual(load_value('sglang:token_usage{model_name="m"} 0.4', 'kv_cache'), .4)
        self.assertEqual(load_value('vllm:kv_cache_usage_perc 0.1', 'kv_cache'), .1)
        for sample in ('', 'vllm:num_requests_running NaN', 'sglang:num_running_reqs -1',
                       'vllm:num_requests_running 0\nsglang:num_running_reqs 2'):
            with self.subTest(sample=sample), self.assertRaises(Skip):
                load_value(sample, 'running_requests')
        self.assertEqual(preferred({'a': [1, .1], 'b': [0, .6]}), set())
        self.assertEqual(preferred({'a': [1], 'b': [0], 'c': [0]}), {'b', 'c'})

    def test_running_requests_without_model_header(self):
        for scenario, error in [('idle_hit', None), ('loaded', None), ('busy_hit', RuntimeError),
                                ('early_end', Skip), ('background', Skip), ('no_picker', RuntimeError)]:
            with self.subTest(scenario=scenario), patch('standalone_testing.routing.time.sleep'), \
                    patch('standalone_testing.routing.model_hosts') as hosts, \
                    patch('standalone_testing.target.get') as get:
                target = MagicMock(strategy='running_requests', pods=['gateway'])
                target.report = Report(self.path.parent, {})
                target.k.return_value = json.dumps(dict(items=[
                    dict(status=dict(podIP=ip), metadata=dict(name=name))
                    for ip, name in [('10.0.0.1', 'vllm'), ('10.0.0.2', 'sglang')]]))
                target.forward.side_effect = lambda pod, port: pod
                client = MagicMock()
                client.request.return_value.model = None

                def snapshot(_, cluster):
                    started = int(client.stream.called)
                    n = client.request.call_count
                    busy_hits = n if scenario == 'busy_hit' else 0
                    extra = n if scenario == 'background' else 0
                    active = 0 if scenario == 'early_end' else started
                    return [dict(address=dict(socket_address=dict(address=ip, port_value=8000)),
                                 stats=[dict(name='rq_total', value=total), dict(name='rq_active', value=rq)])
                            for ip, total, rq in [('10.0.0.1', started + busy_hits, active),
                                                  ('10.0.0.2', n - busy_hits + extra, 0)]]

                def read(pod, path):
                    if path.startswith('/stats'):
                        n = 0 if scenario == 'no_picker' else client.request.call_count
                        return f'cluster.epp-pick.upstream_rq_204: {n}'.encode()
                    if pod == 'vllm':
                        active = int(client.stream.called or scenario == 'loaded')
                        return f'vllm:num_requests_running {active}'.encode()
                    return b'sglang:num_running_reqs 0'

                hosts.side_effect = snapshot
                get.side_effect = read
                with patch('sys.stdout', new_callable=io.StringIO) as output, \
                        target.report.case('Routing.running_requests'):
                    existing_route(client, 8080, target)
                log = output.getvalue()
                status = {None: 'PASS', RuntimeError: 'FAIL', Skip: 'SKIP'}[error]
                self.assertEqual(target.report.rows[-1]['status'], status)
                if scenario == 'loaded':
                    client.stream.assert_not_called()
                    self.assertIn('无需额外负载请求', log)
                    self.assertIn('负载请求 0 个', log)
                else:
                    self.assertIn('构造 1 个 SSE', log)
                    self.assertIn('SSE 实际命中 vllm', log)
                    client.stream.return_value.__exit__.assert_called_once()
                self.assertIn('vllm  running_requests=1', log)
                self.assertIn('sglang  running_requests=0', log)
                self.assertIn('预期候选 sglang', log)
                if scenario in ('idle_hit', 'loaded'):
                    self.assertEqual(target.report.meta['routing']['hits'], ['sglang'] * 4)
                    self.assertEqual(log.count('实际选择 sglang'), 4)
                    self.assertEqual(log.count('EPP 204 增量 1'), 4)
                    self.assertIn('探测请求 4 个，符合预期 4/4', log)
                    self.assertIn('探测命中分布 vllm=0，sglang=4', log)
                elif scenario == 'busy_hit':
                    self.assertIn('实际选择 vllm', log)
                    self.assertIn('命中实例与稳定指标排名不符', log)
                elif scenario == 'early_end':
                    self.assertIn('rq_active=0', log)
                    self.assertNotIn('实际选择', log)
                elif scenario == 'background':
                    self.assertIn('rq_total 增量 vllm=0，sglang=2', log)
                    self.assertNotIn('实际选择', log)
                else:
                    self.assertIn('EPP 204 增量 0', log)

    def test_native_hit_without_response_header(self):
        host = dict(address=dict(socket_address=dict(address='127.0.0.1', port_value=8000)),
                    stats=[dict(name='rq_total', value='2'), dict(name='rq_active')])
        key = ('127.0.0.1', 8000)
        before = counters([host])
        self.assertEqual(before[key], (2, 0))
        self.assertEqual(attributed_hit(before, {key: (3, 1)}), key)
        for after in (before, {}, {key: (4, 0)}, {key: (1, 0)}):
            with self.assertRaises(Skip):
                attributed_hit(before, after)

    def test_fault_is_scoped(self):
        raw = {name + '.yaml': 'filename: /opt/wasm/test.wasm'
               for name in ('gateway-observer', 'rate-limiter-wasm', 'auth-wasm')}
        raw['envoy.yaml'] = '\n    -'.join('cluster_name: ' + name + '\n  address: "127.0.0.1"'
                                          for name in ('observer', 'counter-service'))
        for name in ('observer', 'counter-service'):
            result = broken_config(raw, name)
            self.assertEqual(result['envoy.yaml'].count('127.0.0.2'), 1)
            self.assertIn(name + '\n  address: "127.0.0.2"', result['envoy.yaml'])
        result = broken_config(raw, 'wasm')
        self.assertEqual(result['auth-wasm.yaml'], raw['auth-wasm.yaml'])
        self.assertNotIn('missing', str(raw))
        self.assertEqual(str(result).count('/missing.wasm'), 2)

    def test_fault_refuses_foreign_state(self):
        target = MagicMock()
        sts = dict(metadata=dict(uid='one'), spec=dict(template=dict(spec=dict(
            volumes=[dict(name='config', configMap=dict(name='current'))]))))
        target.resource.return_value = sts
        self.assertEqual(volume(sts)[1], 'current')
        for uid, expected in [('wrong', 'current'), ('one', 'changed')]:
            with self.assertRaises(RuntimeError):
                switch(target, dict(uid=uid), expected, 'new')
        target.k.assert_not_called()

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
    def test_nested_execution_log(self, output):
        report = Report(self.path.parent, {})
        with report.case('Outer'):
            step('准备')
            with report.case('Inner'):
                step('观测')
                raise Skip('样本不足')
            step('回收')
        log = (report.out / 'execution.log').read_text()
        self.assertEqual(log, output.getvalue())
        self.assertIn('[RUN] Outer\n  [1] 准备\n  [RUN] Inner\n    [1] 观测', log)
        self.assertIn('  [SKIP] Inner', log)
        self.assertIn('样本不足\n  [2] 回收\n[PASS] Outer', log)
        self.assertEqual(json.loads((report.out / 'report.json').read_text())['cases'], report.rows)

    @patch('sys.stdout', new_callable=io.StringIO)
    def test_trace_error_does_not_skip_cleanup(self, output):
        report = Report(self.path.parent, {})
        (report.out / 'execution.log').mkdir()
        restore = MagicMock()
        with report.case('Cleanup.token', fatal=True):
            step('恢复规则')
            restore()
        restore.assert_called_once()
        self.assertEqual(output.getvalue().count('[WARN]'), 1)
        self.assertIn('[PASS] Cleanup.token', output.getvalue())

    @patch('sys.stdout', new_callable=io.StringIO)
    def test_log_excludes_private_data(self, output):
        report = Report(self.path.parent, {})
        client = Client('model', 'secret-key', 'secret-user')
        with report.case('Auth.AllowDeny'), patch.object(client, 'send') as send:
            response = send.return_value.__enter__.return_value
            response.status = 403
            response.read.return_value = b'{"error":{"code":"secret-code","message":"secret-message"}}'
            client.request('https://secret-host', 403, auth_code='service_not_allowed', prompt='secret-prompt')
        self.assertIn('认证错误码预期 service_not_allowed，实际 未知', output.getvalue())
        self.assertIn('[FAIL]', output.getvalue())
        self.assertNotIn('secret-', output.getvalue())
        for name in ('execution.log', 'report.json', 'report.md'):
            self.assertNotIn('secret-', (report.out / name).read_text())

    @patch('sys.stdout', new_callable=io.StringIO)
    def test_strict(self, output):
        report = Report(self.path.parent, {})
        report.add('one', 'PASS')
        report.add('two', 'SKIP')
        self.assertTrue(report.success(False))
        self.assertFalse(report.success(True))
        report.add('cleanup', 'FAIL')
        self.assertFalse(report.success(False))
