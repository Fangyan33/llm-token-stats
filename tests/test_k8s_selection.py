import argparse
import contextlib
import io
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import k8s_collection as k8s
import k8s_ecds


class KubernetesSelectionTests(unittest.TestCase):
    names = {'TestCollectionEndToEnd', 'TestRequestInputTokensThroughGatewayToDoris'}

    def harness(self, directory, tests=(), groups=()):
        harness = k8s.Harness(argparse.Namespace(
            context='kind-kind', kind_cluster='kind', namespace='metering-wasm-selection',
            proxy_version='1.13.5', tests=tests, groups=groups))
        harness.base = harness.output = Path(directory)
        harness.state_file = harness.base / 'state.json'
        harness.run_id = '0123456789ab'
        harness.database = 'metering_k8s_0123456789ab'
        harness.topic = 'llm-metering-k8s-0123456789ab'
        return harness

    def summary(self, harness):
        return {**harness.selection, 'groups': {
            group: 'pending' if group in harness.selection['selected_groups'] else 'not_selected'
            for group in k8s.TEST_GROUPS}, 'integration': {'status': 'pending'}}

    def test_discovery_excludes_testmain_helpers_and_non_test_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'tests/integration'
            source.mkdir(parents=True)
            (source / 'example_test.go').write_text(
                'func TestMain(m *testing.M) {\n}\n'
                'func TestFirst(t *testing.T) {\n}\n'
                'func TestSecond(t *testing.T) {\n}\n'
                'func helper(t *testing.T) {\n}\n')
            (source / 'example.go').write_text('func TestNotCompiled(t *testing.T) {\n}\n')
            self.assertEqual(k8s.k8s_integration.discover_tests(root), {'TestFirst', 'TestSecond'})

    def test_default_selects_all_and_explicit_selection_uses_union(self):
        self.assertEqual(k8s.select_tests(self.names), {
            'scope': 'full', 'selected_groups': ['deployment', 'ecds', 'integration'],
            'selected_tests': sorted(self.names)})
        cases = [
            (['TestCollectionEndToEnd'], [], ['integration'], ['TestCollectionEndToEnd']),
            (list(self.names) * 2, [], ['integration'], sorted(self.names)),
            ([], ['ecds', 'ecds'], ['ecds'], []),
            ([], ['deployment'], ['deployment'], []),
            (['TestCollectionEndToEnd'], ['ecds'], ['ecds', 'integration'], ['TestCollectionEndToEnd']),
            (['TestCollectionEndToEnd'], ['integration'], ['integration'], sorted(self.names)),
        ]
        for tests, groups, expected_groups, expected_tests in cases:
            with self.subTest(tests=tests, groups=groups):
                self.assertEqual(k8s.select_tests(self.names, tests, groups), {
                    'scope': 'selected', 'selected_groups': expected_groups, 'selected_tests': expected_tests})
        with self.assertRaisesRegex(ValueError, '没有发现'):
            k8s.select_tests(set())

    def test_list_and_invalid_selectors_never_call_external_commands_or_write_state(self):
        with patch.object(k8s, 'run') as run, patch.object(k8s, 'write_json') as write, \
                patch.object(k8s.Harness, 'test') as execute, \
                contextlib.redirect_stdout(io.StringIO()) as output, \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(k8s.main(['test', '--list-tests']), 0)
            for name in self.names | set(k8s.TEST_GROUPS):
                self.assertIn(name, output.getvalue())
            for args in (['--test', 'TestNotPresent'], ['--test', 'TestCollectionEndToEnd/json'],
                         ['--test', 'TestCollection.*'], ['--test', ''], ['--group', 'unknown'],
                         ['--proxy-version', '1.14.6']):
                with self.subTest(args=args), self.assertRaises(SystemExit) as error:
                    k8s.main(['test', *args])
                self.assertEqual(error.exception.code, 2)
            with self.assertRaises(SystemExit):
                k8s.main(['cleanup', '--group', 'ecds'])
            run.assert_not_called()
            write.assert_not_called()
            execute.assert_not_called()

    def test_job_filter_is_exact_deduplicated_and_cannot_select_zero_tests(self):
        integration = k8s.k8s_integration
        manifest = integration.job_resources('metering-wasm-selection', 'integration:test', 'consumer:test',
                                             test_names=list(self.names) * 2)
        job = next(item for item in manifest['items'] if item['kind'] == 'Job')
        args = job['spec']['template']['spec']['containers'][0]['args']
        self.assertEqual(args[0], '-test.run')
        for name in self.names:
            self.assertIsNotNone(re.search(args[1], name))
            self.assertIsNone(re.search(args[1], name + 'Extra'))
        self.assertIsNone(re.search(args[1], 'TestOther'))
        self.assertEqual(job['spec']['backoffLimit'], 0)
        self.assertEqual(job['spec']['activeDeadlineSeconds'], 1920)
        with self.assertRaises(ValueError):
            integration.job_resources('metering-wasm-selection', 'integration:test', 'consumer:test', test_names=[])

    def test_cleanup_does_not_depend_on_test_sources_or_selection(self):
        with patch.object(k8s.k8s_integration, 'discover_tests', side_effect=AssertionError('must not discover')), \
                patch.object(k8s.Harness, 'cleanup') as cleanup, patch.object(k8s, 'run') as run:
            self.assertEqual(k8s.main(['cleanup', '--context', 'kind-kind']), 0)
            cleanup.assert_called_once_with()
            run.assert_not_called()

    def test_only_selected_groups_execute_and_ecds_alone_uses_one_gateway(self):
        cases = [
            ([], [], ['prepare', 'deployment', 'ecds', 'verify:2', 'integration']),
            (list(self.names), [], ['integration']),
            ([], ['integration'], ['integration']),
            ([], ['deployment'], ['prepare', 'deployment', 'verify:2']),
            ([], ['ecds'], ['prepare', 'ecds', 'verify:1']),
            (['TestCollectionEndToEnd'], ['ecds'], ['prepare', 'ecds', 'verify:1', 'integration']),
            ([], ['ecds', 'deployment'], ['prepare', 'deployment', 'ecds', 'verify:2']),
        ]
        for tests, groups, expected in cases:
            with self.subTest(tests=tests, groups=groups), tempfile.TemporaryDirectory() as directory:
                harness = self.harness(directory, tests, groups)
                summary = self.summary(harness)
                events = []
                with patch.object(harness, 'prepare_mesh', side_effect=lambda: events.append('prepare') or {}), \
                        patch.object(harness, 'check_deployment', side_effect=lambda r: events.append('deployment') or {}), \
                        patch.object(k8s_ecds, 'checks', side_effect=lambda h, r: events.append('ecds') or []), \
                        patch.object(harness, 'verify_pods', side_effect=lambda gateway_replicas: events.append('verify:' + str(gateway_replicas))), \
                        patch.object(k8s.k8s_integration, 'run_suite', side_effect=lambda *a: events.append('integration') or {'status': 'passed'}) as suite:
                    harness.run_selected_groups(summary)
                self.assertEqual(events, expected)
                for group, status in summary['groups'].items():
                    self.assertEqual(status, 'passed' if group in harness.selection['selected_groups'] else 'not_selected')
                if suite.called:
                    self.assertEqual(suite.call_args.args[-1], harness.selection['selected_tests'])

    def test_mesh_groups_do_not_build_or_prepare_an_integration_image(self):
        with tempfile.TemporaryDirectory() as directory:
            harness = self.harness(directory, groups=['ecds'])
            with patch.object(k8s, 'resolve_image_tag', return_value='0123456789ab'), \
                    patch.object(k8s, 'run') as run, \
                    patch.object(k8s.k8s_integration, 'prepare_suite') as prepare:
                harness.build_images()
            self.assertEqual(set(harness.images), {'observer', 'consumer', 'fixture'})
            self.assertEqual(sum(call.args[0][:2] == ['docker', 'build'] for call in run.call_args_list), 3)
            prepare.assert_not_called()

    def test_suite_validates_selected_tests_instead_of_the_entire_catalog(self):
        integration = k8s.k8s_integration
        good = ''.join('--- PASS: ' + name + ' (1s)\n' for name in sorted(self.names)) + 'PASS\n'
        cases = [(good, True), ('--- PASS: TestCollectionEndToEnd (1s)\nPASS\n', False),
                 (good + '--- PASS: TestOther (1s)\n', False),
                 (good + '    --- SKIP: TestCollectionEndToEnd/json (0s)\n', False),
                 (good + '    --- FAIL: TestCollectionEndToEnd/json (0s)\n', False),
                 (good + '=== RUN   TestOther\n', False)]
        for logs, succeeds in cases:
            with self.subTest(logs=logs), tempfile.TemporaryDirectory() as directory:
                harness = self.harness(directory, tests=self.names)
                harness.images = {'integration': 'integration:test', 'consumer': 'consumer:test'}
                gateway = {'kind': 'Pod', 'metadata': {'name': 'llm-token-stats-e2e-gateway'}}
                manifest = {'kind': 'List', 'items': [gateway, {'kind': 'Service'}]}
                with patch.object(harness, 'sql'), patch.object(harness, 'kafka'), \
                        patch.object(integration, 'suite_resources', return_value=manifest), \
                        patch.object(harness, 'apply') as apply, \
                        patch.object(harness, 'kubectl', return_value=logs), \
                        patch.object(harness, 'get', return_value={'status': {'succeeded': 1}}), \
                        contextlib.redirect_stdout(io.StringIO()):
                    if succeeds:
                        result = integration.run_suite(harness, k8s.ROOT, (), k8s.render_sql, self.names)
                        self.assertEqual(result['test_names'], sorted(self.names))
                        self.assertEqual(result['passed_tests'], 2)
                        job = next(item for item in apply.call_args.args[0]['items'] if item['kind'] == 'Job')
                        args = job['spec']['template']['spec']['containers'][0]['args']
                        self.assertIsNone(re.search(args[1], 'TestConsumerBatchingAndRebalance'))
                    else:
                        with self.assertRaises(RuntimeError):
                            integration.run_suite(harness, k8s.ROOT, (), k8s.render_sql, self.names)

    def test_preflight_failure_preserves_selection_without_inspecting_previous_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            harness = self.harness(directory, tests=self.names)
            with patch.object(harness, 'preflight', side_effect=RuntimeError('preflight failed')), \
                    patch.object(harness, 'cleanup') as cleanup, \
                    patch.object(harness, 'diagnostics') as diagnostics, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaisesRegex(RuntimeError, 'preflight failed'):
                    harness.test()
            result = json.loads((harness.output / 'result.json').read_text())
            self.assertEqual(result['status'], 'failed')
            self.assertEqual(result['scope'], 'selected')
            self.assertEqual(result['selected_tests'], sorted(self.names))
            self.assertEqual(result['groups']['deployment'], 'not_selected')
            cleanup.assert_not_called()
            diagnostics.assert_not_called()

    def test_final_result_records_actual_scope_on_success_and_group_failure(self):
        for succeeds in (True, False):
            with self.subTest(succeeds=succeeds), tempfile.TemporaryDirectory() as directory:
                harness = self.harness(directory, tests=self.names)
                harness.image_tag = '0123456789ab'
                harness.images = {'integration': 'integration:test', 'consumer': 'consumer:test'}
                root = Path(directory) / 'source'
                (root / 'dist').mkdir(parents=True)
                (root / 'dist/gateway-observer-v1.wasm').write_bytes(b'synthetic wasm')
                outcome = {'status': 'passed', 'passed_tests': 2, 'test_names': sorted(self.names)}
                with contextlib.ExitStack() as stack:
                    for method in ('preflight', 'build_images', 'cleanup', 'apply', 'start_infrastructure',
                                   'verify_infrastructure', 'diagnostics'):
                        stack.enter_context(patch.object(harness, method))
                    stack.enter_context(patch.object(harness, 'gateway_snapshot', return_value=[]))
                    prepare = stack.enter_context(patch.object(harness, 'prepare_mesh'))
                    suite = stack.enter_context(patch.object(k8s.k8s_integration, 'run_suite',
                        return_value=outcome, side_effect=None if succeeds else RuntimeError('suite failed')))
                    stack.enter_context(patch.object(k8s, 'ROOT', root))
                    stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
                    stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
                    if succeeds:
                        harness.test()
                    else:
                        with self.assertRaisesRegex(RuntimeError, 'suite failed'):
                            harness.test()
                result = json.loads((harness.output / 'result.json').read_text())
                self.assertEqual(result['status'], 'passed' if succeeds else 'failed')
                self.assertEqual(result['scope'], 'selected')
                self.assertEqual(result['selected_groups'], ['integration'])
                self.assertEqual(result['selected_tests'], sorted(self.names))
                self.assertEqual(result['groups']['deployment'], 'not_selected')
                self.assertEqual(result['groups']['ecds'], 'not_selected')
                self.assertEqual(result['groups']['integration'], result['status'])
                self.assertEqual(result['integration']['status'], result['status'])
                if succeeds:
                    self.assertEqual(result['integration']['test_names'], sorted(self.names))
                    self.assertTrue(result['existing_gateway_unchanged'])
                self.assertEqual(suite.call_args.args[-1], sorted(self.names))
                prepare.assert_not_called()


if __name__ == '__main__':
    unittest.main()
