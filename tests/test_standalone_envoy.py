import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from yaml_support import decode_yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import package_distribution as package
import standalone_envoy as gateway


class StandaloneTests(unittest.TestCase):
    def test_pool(self):
        args = package.parser().parse_args([
            '--mode', 'envoy', '--namespace', 'metering', '--pool-name', 'qwen',
            '--model-label', 'ai.test/model=qwen', '--model-label', 'tier=long',
            '--model-namespace', 'models', '--model-port', '9000', '--replicas', '3'])
        name, labels = gateway.pool_settings(args)
        config = dict(package.gateway_configuration(args), enabled=True)
        images = dict(package.RUNTIME_IMAGES, observer='obs', **{'counter-service': 'counter'})
        workload = package.applications(args, images)[0]
        models, cm, entry, headless, sts = gateway.resources(args, images, workload, config, labels)
        self.assertEqual(models['metadata']['namespace'], 'models')
        self.assertEqual(models['spec']['selector'], {'ai.test/model': 'qwen', 'tier': 'long'})
        self.assertFalse(models['spec']['publishNotReadyAddresses'])
        self.assertEqual(models['spec']['clusterIP'], 'None')
        self.assertEqual(sts['spec']['serviceName'], headless['metadata']['name'])
        self.assertEqual(sts['spec']['replicas'], 3)
        self.assertEqual(sts['spec']['selector']['matchLabels'], entry['spec']['selector'])
        self.assertEqual(sts['kind'], 'StatefulSet')
        pod = sts['spec']['template']['spec']
        self.assertFalse(pod['automountServiceAccountToken'])
        envoy, obs, counter = pod['containers']
        self.assertEqual([c['name'] for c in pod['containers']], ['envoy', 'observer', 'counter-service'])
        self.assertNotIn('readinessProbe', obs)
        self.assertNotIn('readinessProbe', counter)
        self.assertNotIn('volumeClaimTemplates', sts['spec'])
        self.assertIn({'name': 'llm-token-stats-spool', 'emptyDir': {}}, pod['volumes'])
        self.assertIn({'name': 'llm-token-stats-spool', 'mountPath': '/var/lib/llm-token-stats/observer'},
                      obs['volumeMounts'])
        self.assertIn('$(GATEWAY_POD_NAME)', envoy['args'][-1])
        files = cm['data']
        static = decode_yaml(files['envoy.yaml'])['static_resources']
        upstream, grpc, http = static['clusters']
        self.assertEqual([c['name'] for c in static['clusters']], ['models', 'observer', 'counter-service'])
        self.assertNotIn('outbound|', str(files))
        self.assertEqual(upstream['type'], 'STRICT_DNS')
        addr = upstream['load_assignment']['endpoints'][0]['lb_endpoints'][0]['endpoint']['address']
        self.assertEqual(addr['socket_address'], {'address': name + '-models.models.svc.cluster.local.',
                                                  'port_value': 9000})
        self.assertIn('http2_protocol_options', grpc)
        hcm = static['listeners'][0]['filter_chains'][0]['filters'][0]['typed_config']
        self.assertEqual(hcm['route_config']['virtual_hosts'][0]['routes'][0]['route']['cluster'], 'models')
        self.assertEqual([f['name'] for f in hcm['http_filters']],
                         ['rate-limiter-wasm', 'gateway-observer', 'envoy.filters.http.router'])
        for f in hcm['http_filters'][:2]:
            discovery = f['config_discovery']
            self.assertTrue(discovery['apply_default_config_without_warming'])
            self.assertIn('lua.v3.Lua', discovery['default_config']['@type'])
            filename = Path(discovery['config_source']['path_config_source']['path']).name
            resource = decode_yaml(files[filename])['resources'][0]
            self.assertEqual(f['name'], resource['name'])
            wasm = resource['typed_config']['config']
            self.assertTrue(wasm['fail_open'])
            self.assertTrue(wasm['vm_config']['nack_on_code_cache_miss'])
            self.assertEqual(wasm['vm_config']['configuration']['value'], {
                'upstream_service': 'metering/' + name, 'upstream_port': 8080})
            self.assertIn('local', wasm['vm_config']['code'])
            value = wasm['configuration']['value']
            if isinstance(value, str):
                value = decode_yaml(value)
                self.assertEqual(value['token_quota']['cluster'], http['name'])
            else:
                self.assertTrue(value['enabled'])
                self.assertEqual(value['observer_cluster'], grpc['name'])
            self.assertEqual(value['api_key_header'], ['x-sfe-api-key', 'Authorization'])
        self.assertNotIn('ext_proc', json.dumps(static))

    def test_external_auth(self):
        args = package.parser().parse_args([
            '--mode', 'envoy', '--namespace', 'metering', '--pool-name', 'qwen',
            '--auth-host', 'auth.internal', '--auth-port', '9100'])
        name, _ = gateway.pool_settings(args)
        files = gateway.envoy_files(args, name, package.gateway_configuration(args))
        static = decode_yaml(files['envoy.yaml'])['static_resources']
        hcm = static['listeners'][0]['filter_chains'][0]['filters'][0]['typed_config']
        self.assertEqual(hcm['http_filters'][0]['name'], 'auth-wasm')
        auth = decode_yaml(files['auth-wasm.yaml'])['resources'][0]['typed_config']['config']
        self.assertEqual(auth['vm_config']['configuration']['value'],
                         {'upstream_service': 'metering/' + name, 'upstream_port': 8080})
        self.assertEqual(auth['configuration']['value']['authority'], 'auth.internal:9100')
        self.assertTrue(auth['fail_open'])

    def test_options(self):
        parser = package.parser()
        self.assertEqual(parser.parse_args([]).mode, 'istio')
        for invalid in (['--model-label', 'x=a', '--model-label', 'x=b'],
                        ['--model-port', '65536'], ['--replicas', '0'],
                        ['--pool-name', 'x' * 30], ['--gateway-label', 'a=b']):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                gateway.pool_settings(parser.parse_args(['--mode', 'envoy', *invalid]))

    def test_gateway_is_always_archived_and_istio_is_absent(self):
        def save(command, **kwargs):
            self.assertEqual(command[:2], ['docker', 'save'])
            Path(command[3]).write_bytes(b'test')

        for options in ([], ['--include-dependency-images'], ['--enable-epp']):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as directory:
                args = package.parser().parse_args(['--mode', 'envoy', '--namespace', 'custom', '--output', directory, *options])
                with (patch.object(package, 'checksum', return_value='sha'),
                      patch.object(package, 'resolve_image_tag', return_value='test'),
                      patch.object(package, 'render_gateway_filter') as istio,
                      patch.object(package, 'render_rate_limiter'),
                      patch.object(package, 'prepare_images', return_value={}),
                      patch.object(package, 'run', side_effect=save)):
                    package.package(args)
                istio.assert_not_called()
                manifest = json.loads((args.output / 'manifest.json').read_text())
                self.assertEqual(manifest['archived_images']['gateway'], 'llm-token-stats-envoy:test')
                external = set() if '--include-dependency-images' in options else {'doris', 'kafka', 'redis'}
                self.assertEqual(set(manifest['external_images']), external)
                self.assertEqual('epp' in manifest['archived_images'], '--enable-epp' in options)
                self.assertEqual('epp_service' in manifest, '--enable-epp' in options)
                self.assertNotIn('istio/', json.dumps(manifest))
                self.assertFalse((args.output / '03_envoyfilter').exists())
                rendered = (args.output / '01_application/40-applications.yaml').read_text()
                rbac = (args.output / '01_application/10-rbac.yaml').read_text()
                sa, role, binding = map(decode_yaml, rbac.split('\n---\n'))
                account = 'sfe-inference-epp'
                for obj, kind, name in [(sa, 'ServiceAccount', account), (role, 'Role', account),
                                        (binding, 'RoleBinding', 'sfe-inference-ep')]:
                    self.assertEqual(obj['kind'], kind)
                    self.assertEqual(obj['metadata'], {'namespace': 'custom', 'name': name})
                self.assertEqual(role['rules'], [{'apiGroups': [''], 'resources': ['pods'],
                                                  'verbs': ['get', 'list', 'watch']}])
                self.assertEqual(binding['subjects'], [{'kind': 'ServiceAccount', 'name': account,
                                                        'namespace': 'custom'}])
                self.assertEqual(binding['roleRef'], {'apiGroup': 'rbac.authorization.k8s.io',
                                                      'kind': 'Role', 'name': account})
                self.assertNotIn('kind: Role', rendered)
                self.assertNotIn('kind: ServiceAccount', rendered)
                self.assertEqual('serviceAccountName: sfe-inference-epp' in rendered, '--enable-epp' in options)
                self.assertNotIn('EnvoyFilter', rendered)
                self.assertNotIn(r'\n', rendered)
                self.assertIn('value: |\n', rendered)
                if '--enable-epp' in options:
                    self.assertEqual(rendered.count('inline_string: |\n'), 2)
                self.assertIn('127.0.0.1:9090', (args.output / '01_application/20-config.yaml').read_text())

    def test_shared_epp(self):
        args = package.parser().parse_args([
            '--mode', 'envoy', '--enable-epp', '--pool-name', 'test', '--replicas', '4',
            '--model-namespace', 'models', '--model-port', '8999',
            '--model-label', 'tier=test', '--model-label', 'ai.test/key=value'])
        name, labels = gateway.pool_settings(args)
        images = dict(package.RUNTIME_IMAGES, observer='obs', epp='epp', **{'counter-service': 'counter'})
        workload = package.applications(args, images)[0]
        resources = gateway.resources(args, images, workload, package.gateway_configuration(args), labels)
        models, env, _, _, sts, sa, role, binding, config, service, deployment = resources
        self.assertEqual(sts['spec']['replicas'], 4)
        self.assertEqual(deployment['spec']['replicas'], 1)
        self.assertEqual(deployment['spec']['strategy'], {'type': 'Recreate'})
        pod = deployment['spec']['template']
        self.assertEqual(service['spec']['selector'], pod['metadata']['labels'])
        self.assertEqual(pod['spec']['serviceAccountName'], sa['metadata']['name'])
        self.assertEqual(role['metadata']['namespace'], 'models')
        self.assertEqual(binding['metadata']['namespace'], 'models')
        self.assertEqual(role['rules'], [{'apiGroups': [''], 'resources': ['pods'],
                                          'verbs': ['get', 'list', 'watch']}])
        self.assertEqual(binding['roleRef']['name'], role['metadata']['name'])
        self.assertEqual(binding['subjects'][0]['namespace'], args.namespace)
        flags = pod['spec']['containers'][0]['args']
        self.assertIn('--pool-namespace=models', flags)
        self.assertIn('--endpoint-target-ports=8999', flags)
        self.assertIn('--endpoint-selector=ai.test/key=value,tier=test', flags)
        self.assertFalse(any(arg.split('=')[0] == '--pool-name' for arg in flags))
        self.assertEqual(models['spec']['selector'], labels)
        plugins = decode_yaml(config['data']['plugins.yaml'])
        self.assertNotIn('flowControl', plugins)
        self.assertEqual([x['pluginRef'] for x in plugins['schedulingProfiles'][0]['plugins']],
                         ['context-length-aware', 'running-requests-size-scorer', 'queue-scorer',
                          'kv-cache-utilization-scorer', 'max-score-picker'])
        static = decode_yaml(env['data']['envoy.yaml'])['static_resources']
        main, picker = static['listeners']
        self.assertEqual(picker['address']['socket_address']['address'], '127.0.0.1')
        self.assertNotIn('ORIGINAL_DST', str(static))
        self.assertEqual(static['clusters'][0]['type'], 'STRICT_DNS')
        self.assertIn(name + '-epp.metering.svc.cluster.local.', str(static['clusters'][-1]))
        chain = main['filter_chains'][0]['filters'][0]['typed_config']['http_filters']
        self.assertEqual([f['name'] for f in chain], ['rate-limiter-wasm', 'gateway-observer',
                                                      'envoy.filters.http.lua', 'envoy.filters.http.router'])
        self.assertIn('setUpstreamOverrideHost(target, false)', str(chain[2]))
        local = picker['filter_chains'][0]['filters'][0]['typed_config']
        self.assertNotIn('cluster', str(local['route_config']))
        processor = local['http_filters'][0]['typed_config']
        self.assertTrue(processor['failure_mode_allow'])
        for part in ('request', 'response'):
            self.assertEqual(processor['processing_mode'][part + '_body_mode'], 'FULL_DUPLEX_STREAMED')

    def test_epp_requires_envoy(self):
        with tempfile.TemporaryDirectory() as directory:
            args = package.parser().parse_args(['--enable-epp', '--output', directory])
            with patch.object(package, 'checksum', return_value='sha'), self.assertRaises(ValueError):
                package.package(args)
