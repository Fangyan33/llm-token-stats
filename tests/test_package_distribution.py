import argparse
from datetime import datetime, timezone
import json
import re
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from yaml_support import decode_yaml, plugin_config
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
import package_distribution as bundle


class DistributionTests(unittest.TestCase):
    def args(self, *values):
        if not any(v == '--accepted-request-host' or v.startswith('--accepted-request-host=') for v in values):
            values = (*values, '--accepted-request-host', 'model.example.invalid',
                      '--accepted-request-host', '*.example.invalid')
        return bundle.parser().parse_args(['--mode', 'istio', *values])

    def test_invalid_explicit_host_list_is_rejected_before_packaging(self):
        for patterns in ([], [''], ['K.example.com'], ['api.example.com:443'],
                         ['model-*.example.com'], ['api.example.com', 'API.EXAMPLE.COM.'],
                         ['*'] * 1025):
            with self.subTest(patterns=str(patterns)[:80]), tempfile.TemporaryDirectory() as directory:
                args = self.args('--output', str(Path(directory) / 'package'))
                args.accepted_request_host = patterns
                with patch.object(bundle, 'prepare_images') as images, \
                     patch.object(bundle, 'run') as run:
                    with self.assertRaises(ValueError):
                        bundle.package(args)
                    images.assert_not_called()
                    run.assert_not_called()
                self.assertFalse(args.output.exists())

    def images(self):
        return {'observer': 'llm-token-stats-observer:test', 'consumer': 'llm-token-stats-consumer:test', 'usage-worker': 'llm-token-stats-usage-worker:test',
                **bundle.RUNTIME_IMAGES}

    def walk(self, value):
        if isinstance(value, dict):
            yield value
            for child in value.values():
                yield from self.walk(child)
        elif isinstance(value, list):
            for child in value:
                yield from self.walk(child)

    def test_namespace_storage_and_all_pod_images_are_self_contained(self):
        args = self.args('--namespace', 'isolated', '--storage-class', 'offline-storage', '--observer-storage', '32Gi')
        args.observer_output_mode = 'kafka'
        resources = (bundle.infrastructure(args, self.images()) + bundle.configurations(args)
                     + bundle.initialization(args, self.images()) + bundle.applications(args, self.images())
                     + bundle.summary_resources(args, self.images()))
        self.assertTrue(all(item['metadata']['namespace'] == 'isolated' for item in resources))
        pod_images = {item['image'] for item in self.walk(resources) if 'image' in item}
        self.assertEqual(pod_images, set(self.images().values()) - {self.images()['gateway'], self.images()['redis']})
        objects = {(item['kind'], item['metadata']['name']) for item in resources}
        self.assertTrue(all(name.startswith('llm-token-stats-') for _, name in objects))
        for item in self.walk(resources):
            for key, kind in (('configMap', 'ConfigMap'), ('secretRef', 'Secret')):
                if key in item:
                    self.assertIn((kind, item[key]['name']), objects)
            if 'image' in item:
                self.assertEqual(item['imagePullPolicy'], 'IfNotPresent')
        for workload in (r for r in resources if r['kind'] in ('StatefulSet', 'Deployment', 'Job')):
            annotations = workload['spec']['template']['metadata']['annotations']
            self.assertEqual(annotations['sidecar.istio.io/inject'], 'false')
        claims = [item for item in self.walk(resources) if 'storageClassName' in item]
        self.assertEqual(len(claims), 4)
        self.assertTrue(all(item['storageClassName'] == 'offline-storage' for item in claims))
        for sts in (r for r in resources if r['kind'] == 'StatefulSet'):
            spec = sts['spec']
            self.assertIn(('Service', spec['serviceName']), objects)
            labels = spec['template']['metadata']['labels']
            self.assertEqual(spec['selector']['matchLabels'], labels)
            claim_names = {c['metadata']['name'] for c in spec['volumeClaimTemplates']}
            mounted = {m['name'] for c in spec['template']['spec']['containers'] for m in c['volumeMounts']}
            self.assertEqual(mounted, claim_names | {v['name'] for v in spec['template']['spec'].get('volumes', [])})
            for name in claim_names:
                self.assertTrue((name + '-' + sts['metadata']['name'] + '-0').startswith('llm-token-stats-'))
            service = next(r for r in resources if r['kind'] == 'Service' and r['metadata']['name'] == spec['serviceName'])
            self.assertEqual(service['spec']['selector'], labels)
        observer = next(r for r in resources if r['kind'] == 'StatefulSet' and r['metadata']['name'] == 'llm-token-stats-observer')
        claim, = observer['spec']['volumeClaimTemplates']
        self.assertEqual(claim['spec']['resources']['requests']['storage'], '32Gi')
        self.assertEqual(claim['spec']['accessModes'], ['ReadWriteOnce'])
        kafka = next(r for r in resources if r['kind'] == 'StatefulSet' and r['metadata']['name'] == 'llm-token-stats-kafka')
        env = {v['name']: v['value'] for v in kafka['spec']['template']['spec']['containers'][0]['env']}
        self.assertEqual(env['KAFKA_ADVERTISED_LISTENERS'],
                         'PLAINTEXT://llm-token-stats-kafka-0.llm-token-stats-kafka.isolated.svc.cluster.local:9092')

    def test_direct_package_resources_omit_kafka_and_consumer(self):
        args = self.args()
        images = {name: image for name, image in self.images().items() if name not in ('kafka', 'consumer')}
        resources = (bundle.infrastructure(args, images) + bundle.configurations(args)
                     + bundle.initialization(args, images) + bundle.applications(args, images)
                     + bundle.summary_resources(args, images))
        self.assertFalse([r for r in resources if any(token in r['metadata']['name']
                         for token in ('kafka', 'consumer'))])
        config = next(r for r in resources if r['kind'] == 'ConfigMap' and
                      r['metadata']['name'] == 'llm-token-stats-observer')
        observer = json.loads(config['data']['observer.json'])
        self.assertEqual(observer['observer']['output_mode'], 'doris')
        self.assertNotIn('kafka', observer)
        sts = next(r for r in resources if r['kind'] == 'StatefulSet' and
                   r['metadata']['name'] == 'llm-token-stats-observer')
        self.assertIn({'secretRef': {'name': 'llm-token-stats-observer-doris'}},
                      sts['spec']['template']['spec']['containers'][0]['envFrom'])
        self.assertTrue(any(r['kind'] == 'CronJob' for r in resources))

    def test_standalone_kafka_environment(self):
        for mode in ('envoy', 'istio'):
            args = self.args('--mode', mode)
            args.observer_output_mode = 'kafka'
            containers = [r['spec']['template']['spec']['containers'][0]
                          for r in bundle.applications(args, self.images())
                          if r['kind'] in ('Deployment', 'StatefulSet')]
            self.assertEqual({c['name'] for c in containers}, {'observer', 'consumer'})
            for container in containers:
                env = {e['name']: e for e in container['env']}
                for key in ('KAFKA_BOOTSTRAP_SERVERS', 'KAFKA_TOPIC'):
                    if mode == 'istio':
                        self.assertNotIn(key, env)
                    else:
                        self.assertEqual(env[key]['valueFrom']['configMapKeyRef'], {
                            'name': 'llm-token-stats-common', 'key': key, 'optional': True})

    def test_istio_rejection_events(self):
        args = self.args('--namespace', 'collection', '--istio-rejection-events')
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            for folder in ('00_nstruction', '01_application', '03_envoyfilter'):
                (out / folder).mkdir()
            wasm = out / 'test.wasm'
            wasm.write_bytes(b'synthetic')
            with patch.object(bundle, 'RATE_LIMITER_WASM', wasm):
                bundle.render_rate_limiter(args, {}, {'counter-service': 'llm-token-stats-counter-service:test'}, out)
            limiter = decode_yaml((out / '03_envoyfilter/rate-limiter-plugin-envoyfilter.yaml').read_text())
            self.assertEqual(limiter['spec']['priority'], -5)
            config = next(p['patch']['value']['typed_config']['config']['configuration']['value']
                          for p in limiter['spec']['configPatches'] if p['applyTo'] == 'EXTENSION_CONFIG')
            self.assertEqual(decode_yaml(config)['rejection_observer_cluster'],
                             'outbound|9090||llm-token-stats-observer.collection.svc.cluster.local')

    def test_quota_redis_environment_matches_limiter_resources(self):
        for legacy in (False, True):
            for mode in ('doris', 'kafka'):
                with self.subTest(legacy=legacy, mode=mode):
                    args = self.args('--namespace', 'collection',
                                     '--rate-limiter-namespace', 'limits')
                    args.rate_limiter_legacy_source_names = legacy
                    args.observer_output_mode = mode
                    workloads = [r for r in bundle.applications(args, self.images())
                                 if r['kind'] in ('Deployment', 'StatefulSet')]
                    self.assertEqual(len(workloads), 2 if mode == 'kafka' else 1)
                    for workload in workloads:
                        container = workload['spec']['template']['spec']['containers'][0]
                        env = {entry['name']: entry for entry in container['env']}
                        if container['name'] == 'consumer':
                            self.assertNotIn('TOKEN_QUOTA_REDIS_ADDR', env)
                            self.assertNotIn('REDIS_PASSWORD', env)
                            continue
                        service = 'redis-service' if legacy else 'rate-limiter-redis'
                        secret = 'redis-secret' if legacy else 'rate-limiter-redis-secret'
                        self.assertEqual(env['TOKEN_QUOTA_REDIS_ADDR']['value'],
                                         service + '.limits.svc.cluster.local:6379')
                        self.assertEqual(env['REDIS_PASSWORD']['valueFrom'], {
                            'secretKeyRef': {'name': secret, 'key': 'redis-password',
                                             'optional': True}})

    def test_configs_share_topic_database_and_migrations_in_required_order(self):
        args = self.args('--namespace', 'isolated', '--database', 'offline_data', '--topic', 'offline-events')
        args.observer_output_mode = 'kafka'
        objects = {r['metadata']['name']: r for r in bundle.configurations(args)}
        observer = json.loads(objects['llm-token-stats-observer']['data']['observer.json'])
        consumer = json.loads(objects['llm-token-stats-consumer']['data']['consumer.json'])
        self.assertEqual(observer['kafka'], consumer['kafka'])
        self.assertEqual(observer['kafka'], {'bootstrap_servers': ['llm-token-stats-kafka.isolated.svc.cluster.local:9092'],
                                            'topic': 'offline-events'})
        self.assertEqual(observer['observer']['deployment_environment'], 'dev')
        source = json.loads((bundle.ROOT / 'configs/observer.production.example.json').read_text())
        self.assertNotIn('max_observation_ms', observer['observer'])
        self.assertEqual(bundle.gateway_configuration(args)['observation_max_ms'], 1800000)
        for kind in ('service_lookup', 'customer_lookup'):
            self.assertEqual(observer['observer'][kind]['cache'], source['observer'][kind]['cache'])
        for settings in (observer['observer'], consumer['consumer']):
            self.assertNotIn('accepted_service_ids', settings)
            self.assertNotIn('accepted_request_hosts', settings)
        self.assertEqual(consumer['doris']['database'], 'offline_data')
        self.assertNotIn('username_env', consumer['doris'])
        self.assertNotIn('password_env', consumer['doris'])
        self.assertNotIn('allowed_load_hosts', consumer['doris'])
        self.assertEqual(set(objects['llm-token-stats-consumer-credentials']['data']), {'DORIS_DSN'})
        self.assertEqual(consumer['doris']['fe_url'], 'http://llm-token-stats-doris.isolated.svc.cluster.local:8040')
        sql = objects['llm-token-stats-doris-migrations']['data']
        self.assertEqual(list(sql), list(bundle.MIGRATIONS))
        self.assertIn('CREATE DATABASE IF NOT EXISTS offline_data\n'
                      'PROPERTIES ("replication_allocation" = "tag.location.default:1");', sql['001_init.sql'])
        jobs = bundle.initialization(args, self.images())
        script = jobs[1]['spec']['template']['spec']['containers'][0]['command'][2]
        positions = [script.index('/migrations/' + name) for name in bundle.MIGRATIONS]
        self.assertEqual(positions, sorted(positions))
        self.assertIn('Existing Doris schema differs from the final model', script)
        self.assertIn('request_statistics.statistics_usage_eligible', script)
        self.assertIn('$alive=="true"', script)
        for job in jobs:
            subprocess.run(['bash', '-n'], input=job['spec']['template']['spec']['containers'][0]['command'][2],
                           text=True, check=True, capture_output=True)

    def test_summary_schedule_uses_nested_worker_and_shared_lease(self):
        args = self.args('--collection-start-date', '2026-10-01')
        objects = {r['kind']: r for r in bundle.summary_resources(args, self.images())}
        cron = objects['CronJob']
        self.assertEqual(cron['apiVersion'], 'batch/v1')
        self.assertEqual(cron['spec']['schedule'], '0 * * * *')
        self.assertIn('--scheduled', cron['spec']['jobTemplate']['spec']['template']['spec']['containers'][0]['args'])
        self.assertEqual(cron['spec']['concurrencyPolicy'], 'Forbid')
        self.assertNotIn('timeZone', cron['spec'])
        pod = cron['spec']['jobTemplate']['spec']['template']['spec']
        self.assertEqual(pod['serviceAccountName'], objects['ServiceAccount']['metadata']['name'])
        self.assertEqual(pod['containers'][0]['image'], self.images()['usage-worker'])
        self.assertEqual(objects['Lease']['apiVersion'], 'coordination.k8s.io/v1')
        rules = objects['Role']['rules']
        self.assertEqual(rules[0]['resourceNames'], [objects['Lease']['metadata']['name']])
        config = json.loads(objects['ConfigMap']['data']['usage-worker.json'])
        self.assertEqual(config['summary_worker']['collection_start_date'], '2026-10-01')
        self.assertEqual(config['summary_worker']['lock_mode'], 'kubernetes')
        args.collection_start_date = '2026-02-30'
        with self.assertRaises(ValueError):
            bundle.summary_resources(args, self.images())

    def test_start_date_default_and_validation_follow_beijing_midnight(self):
        instant = datetime(2026, 11, 30, 17, tzinfo=timezone.utc)
        with patch.object(bundle, 'datetime') as clock:
            clock.now.side_effect = lambda zone: instant.astimezone(zone)
            args = self.args()
            self.assertEqual(args.collection_start_date, '2026-12-01')
            bundle.summary_resources(args, self.images())
            args.collection_start_date = '2026-12-02'
            with self.assertRaises(ValueError):
                bundle.summary_resources(args, self.images())
        static = (ROOT / 'deploy/usage-worker/usage-worker.yaml').read_text()
        cron = next(obj for obj in (decode_yaml(doc) for doc in static.split('\n---\n'))
                    if obj['kind'] == 'CronJob')
        self.assertEqual(cron['spec']['schedule'], '0 * * * *')
        self.assertIn('--scheduled', cron['spec']['jobTemplate']['spec']['template']['spec']['containers'][0]['args'])

    def test_yaml_scalars_preserve_booleans_numeric_strings_and_multiline(self):
        text = bundle.yaml_text({'data': {'empty': '', 'bool': 'false', 'number': '9092',
                                          'config': 'a\nb\n'}, 'enabled': False, 'items': [1, {}]})
        self.assertIn('empty: ""\n', text)
        self.assertIn('bool: "false"\n', text)
        self.assertIn('number: "9092"\n', text)
        self.assertIn('config: |\n    a\n    b\n', text)
        self.assertIn('enabled: false\n', text)

    def test_omitted_hosts_default_all_and_explicit_hosts_replace_default(self):
        args = bundle.parser().parse_args([])
        self.assertEqual(args.envoyfilter_name, 'llm-token-stats-envoyfilter-wasm')
        self.assertEqual(bundle.gateway_configuration(args)['accepted_request_hosts'], ['*'])
        args = bundle.parser().parse_args(['--accepted-request-host', 'API.Corp.internal.'])
        self.assertEqual(bundle.gateway_configuration(args)['accepted_request_hosts'], ['api.corp.internal'])

    def test_package_and_tgz_include_single_enabled_envoyfilter(self):
        import release_package as release
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wasm_file = root / 'test.wasm'
            wasm_file.write_bytes(b'\x00asm\x01\x00\x00\x00synthetic')
            args = bundle.parser().parse_args([
                '--mode', 'istio', '--output', str(root / 'package'), '--database', 'offline_data',
                '--namespace', 'offline-metering', '--gateway-namespace', 'offline-gateway',
                '--gateway-label', 'app=canary', '--gateway-label', 'istio=ingressgateway',
                '--envoyfilter-name', 'llm-token-stats-envoyfilter-wasm-canary',
                '--accepted-request-host', 'API.Corp.internal.'])
            original_run = bundle.run

            def run(command, **kwargs):
                if command[:2] == ['docker', 'save']:
                    Path(command[command.index('--output') + 1]).write_bytes(b'synthetic archive')
                    return
                self.assertNotEqual(command[0], 'kubectl')
                return original_run(command, **kwargs)

            with patch.object(bundle, 'WASM_FILE', wasm_file), \
                    patch.object(bundle, 'RATE_LIMITER_WASM', wasm_file), \
                    patch.object(bundle, 'resolve_image_tag', return_value='version'), \
                    patch.object(bundle, 'prepare_images', return_value={}), \
                    patch.object(bundle, 'run', side_effect=run):
                bundle.package(args)
            manifest = json.loads((args.output / 'manifest.json').read_text())
            self.assertEqual(manifest['observer_output_mode'], 'doris')
            self.assertEqual(manifest['optional_manifests'], {'kafka': 'options/kafka'})
            def objects(directory):
                resources = {}
                for file in sorted(directory.glob('*.yaml')):
                    for part in file.read_text().split('---\n'):
                        if part.strip():
                            item = decode_yaml(part)
                            key = item['kind'], item['metadata']['name']
                            self.assertNotIn(key, resources)
                            resources[key] = item
                return resources

            infra = objects(args.output / '00_nstruction')
            apps = objects(args.output / '01_application')
            self.assertIn(('ConfigMap', 'llm-token-stats-doris-migrations'), infra)
            self.assertIn(('Job', 'llm-token-stats-doris-init'), infra)
            self.assertIn(('Deployment', 'rate-limiter-redis'), infra)
            self.assertIn(('Deployment', 'rate-limiter-counter-service'), apps)
            self.assertIn(('StatefulSet', 'llm-token-stats-observer'), apps)
            self.assertFalse(set(infra) & set(apps))
            base = infra | apps
            optional = objects(args.output / 'options/kafka')
            observer = ('ConfigMap', 'llm-token-stats-observer')
            self.assertEqual(set(base) & set(optional), {observer})
            self.assertFalse(any('kafka' in name or 'consumer' in name for _, name in base))
            self.assertEqual(set(optional) - {observer}, {
                ('Service', 'llm-token-stats-kafka'), ('StatefulSet', 'llm-token-stats-kafka'),
                ('Job', 'llm-token-stats-kafka-init'), ('ConfigMap', 'llm-token-stats-consumer'),
                ('Secret', 'llm-token-stats-consumer-credentials'),
                ('Deployment', 'llm-token-stats-consumer')})
            default = json.loads(base[observer]['data']['observer.json'])
            switched = json.loads(optional[observer]['data']['observer.json'])
            self.assertEqual(default['observer']['output_mode'], 'doris')
            self.assertNotIn('kafka', default)
            self.assertEqual(switched['observer']['output_mode'], 'kafka')
            for observer_config in (default, switched):
                self.assertEqual(observer_config['observer']['doris_batch'], {
                    'max_batch_rows': 10000, 'max_batch_bytes': 4 << 20, 'flush_interval_ms': 300000})
            self.assertEqual(switched['doris'], default['doris'])
            self.assertEqual(switched['kafka'], json.loads(
                optional['ConfigMap', 'llm-token-stats-consumer']['data']['consumer.json'])['kafka'])
            self.assertIn('  options/kafka/50-observer.yaml\n', (args.output / 'SHA256SUMS').read_text())
            self.assertEqual(manifest['gateway_filter_name'], 'llm-token-stats-envoyfilter-wasm-canary')
            self.assertEqual(manifest['archived_images'], {
                c: 'llm-token-stats-' + c + ':version' for c in bundle.PROJECT_COMPONENTS})
            self.assertEqual(manifest['accepted_request_hosts'], ['api.corp.internal'])
            self.assertNotIn('gateway_pods', manifest)
            self.assertEqual(manifest['gateway_selector'], {'app': 'canary', 'istio': 'ingressgateway'})
            filter_path = args.output / '03_envoyfilter/envoyfilter.yaml'
            self.assertEqual(list(args.output.rglob('envoyfilter*.yaml')), [filter_path])
            for source in (ROOT / 'scripts/counter-service-client').iterdir():
                copy = args.output / source.relative_to(ROOT)
                self.assertEqual(copy.read_bytes(), source.read_bytes())
                self.assertEqual(copy.stat().st_mode, source.stat().st_mode)
            limiter_path = args.output / '03_envoyfilter/rate-limiter-plugin-envoyfilter.yaml'
            limiter = decode_yaml(limiter_path.read_text())
            self.assertEqual(limiter['metadata']['namespace'], 'offline-gateway')
            self.assertEqual(limiter['metadata']['name'], 'rate-limiter-plugin')
            self.assertFalse(list(args.output.rglob('rate-limiter-plugin-config.yaml')))
            self.assertFalse(list(args.output.rglob('reload_gateway_filter.py')))
            self.assertFalse(list(args.output.rglob('gateway_workload.py')))
            limiter_config = next(patch['patch']['value']['typed_config']['config']['configuration']['value']
                                  for patch in limiter['spec']['configPatches']
                                  if patch['applyTo'] == 'EXTENSION_CONFIG')
            limiter_settings = decode_yaml(limiter_config)
            self.assertEqual(limiter_settings['api_key_header'], ['x-sfe-api-key', 'Authorization'])
            self.assertEqual(limiter_settings['user_id_header'], ['x-sfe-user-id'])
            self.assertTrue(limiter_settings['token_quota']['enabled'])
            self.assertTrue(limiter_settings['distributed_limit']['enabled'])
            self.assertEqual(limiter_settings['token_quota']['cluster'], 'rate-limiter-counter-service')
            self.assertEqual(limiter['spec']['priority'], 10)
            self.assertEqual(limiter['spec']['workloadSelector']['labels'], manifest['gateway_selector'])
            self.assertFalse(list(args.output.rglob('*.wasm')))
            self.assertNotIn('wasm_artifacts', manifest)
            self.assertEqual(manifest['rate_limiter_wasm_sha256'], bundle.file_sha256(wasm_file))
            self.assertIn(bundle.file_sha256(filter_path) + '  03_envoyfilter/envoyfilter.yaml\n',
                          (args.output / 'SHA256SUMS').read_text())
            gateway_config = (args.output / '03_envoyfilter/config/gateway-observer.json').read_text()
            config = json.loads(gateway_config)
            self.assertEqual(config['accepted_request_hosts'], ['api.corp.internal'])
            self.assertEqual(config['extra_request_headers'], ['Content-Length'])
            self.assertEqual(config['logical_request_id_headers'], ['x-sfe-request-id'])
            self.assertEqual(config['user_id_header'], ['x-sfe-user-id'])
            self.assertEqual(config['api_key_header'], ['x-sfe-api-key', 'Authorization'])
            dns = 'llm-token-stats-observer.offline-metering.svc.cluster.local'
            self.assertEqual(config['observer_cluster'], f'outbound|9090||{dns}')
            resource = decode_yaml(filter_path.read_text())
            self.assertEqual(resource['kind'], 'EnvoyFilter')
            self.assertEqual(resource['metadata'], {'name': manifest['gateway_filter_name'],
                                                    'namespace': 'offline-gateway'})
            self.assertEqual(resource['spec']['workloadSelector']['labels'], manifest['gateway_selector'])
            self.assertEqual(plugin_config(resource), dict(config, enabled=True))
            extension, http = resource['spec']['configPatches']
            self.assertNotIn('proxy', extension['match'])
            self.assertNotIn('proxy', http['match'])
            wasm = extension['patch']['value']['typed_config']['config']
            self.assertTrue(wasm['fail_open'])
            self.assertTrue(wasm['vm_config']['nack_on_code_cache_miss'])
            remote = wasm['vm_config']['code']['remote']
            self.assertEqual(remote['sha256'], manifest['wasm_sha256'])
            self.assertEqual(remote['http_uri']['uri'], f'http://{dns}:9093/wasm/gateway-observer-v1.wasm')
            self.assertEqual(remote['http_uri']['cluster'], f'outbound|9093||{dns}')
            self.assertTrue(http['patch']['value']['config_discovery']['apply_default_config_without_warming'])
            migrations = args.output / '00_nstruction/migrations'
            self.assertEqual(sorted(path.name for path in migrations.glob('*.sql')), list(bundle.MIGRATIONS))
            expected_sql = {}
            for name in bundle.MIGRATIONS:
                source = (ROOT / 'migrations/doris/metering' / name).read_text(encoding='utf-8')
                expected_sql[name] = bundle.render_sql(source, 'offline_data')
                self.assertEqual((migrations / name).read_text(encoding='utf-8'), expected_sql[name])
                self.assertIn(bundle.file_sha256(migrations / name) + '  00_nstruction/migrations/' + name,
                              (args.output / 'SHA256SUMS').read_text())
            parts = release.archive_package('v1.0.0', args.output, root / 'release')
            self.assertIn('应用 package/03_envoyfilter/envoyfilter.yaml', (root / 'release/DOWNLOAD.md').read_text())
            with tarfile.open(parts[0], 'r:gz') as archive:
                self.assertEqual(archive.extractfile('package/README.md').read(), (ROOT / 'docs/offline-deployment.md').read_bytes())
                self.assertEqual(archive.extractfile('package/03_envoyfilter/config/gateway-observer.json').read().decode(), gateway_config)
                for name, sql in expected_sql.items():
                    self.assertEqual(archive.extractfile('package/00_nstruction/migrations/' + name).read().decode('utf-8'), sql)
                self.assertIn('package/options/kafka/50-observer.yaml', archive.getnames())
                self.assertEqual(archive.extractfile('package/03_envoyfilter/envoyfilter.yaml').read(), filter_path.read_bytes())
                self.assertFalse(any(name.endswith('.wasm') for name in archive.getnames()))
                client = archive.getmember('package/scripts/counter-service-client/create-quotas.sh')
                self.assertTrue(client.mode & 0o111)

    def test_nested_multiline_yaml_round_trip(self):
        data = {'scripts': ['\nfunction f()\nend\n', '  first\nsecond', 'a\n\n', '\n', 'a\r\nb']}
        inner = bundle.yaml_text(data)
        outer = bundle.yaml_text({'config.yaml': inner})
        self.assertEqual(decode_yaml(outer)['config.yaml'], inner)
        self.assertEqual(decode_yaml(inner), data)

    def test_yaml_preserves_ambiguous_values(self):
        data = {'name': 'llm-token-stats', 'yes': ['on', 'N', 'null', '001', '1e3', '2026-12-01', '*']}
        rendered = bundle.yaml_text(data)
        self.assertIn('name: llm-token-stats', rendered)
        self.assertEqual(decode_yaml(rendered), data)

    def test_explicit_all_hosts_is_supported(self):
        args = self.args('--accepted-request-host', '*')
        self.assertEqual(bundle.gateway_configuration(args)['accepted_request_hosts'], ['*'])

    def test_failed_docker_save_does_not_publish_partial_package(self):
        with tempfile.TemporaryDirectory() as directory:
            args = self.args('--output', str(Path(directory) / 'package'))
            with patch.object(bundle, 'checksum', return_value='wasm-sha'), \
                    patch.object(bundle, 'resolve_image_tag', return_value='version'), \
                    patch.object(bundle, 'render_manifests'), \
                    patch.object(bundle, 'render_gateway_filter'), \
                    patch.object(bundle, 'render_rate_limiter'), \
                    patch.object(bundle, 'prepare_images', return_value={}), \
                    patch.object(bundle, 'run', side_effect=subprocess.CalledProcessError(1, ['docker', 'save'])):
                with self.assertRaises(subprocess.CalledProcessError):
                    bundle.package(args)
            self.assertFalse(args.output.exists())
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_successful_package_saves_selected_images_and_checksums(self):
        def docker_save(command, **kwargs):
            self.assertEqual(command[:2], ['docker', 'save'])
            Path(command[command.index('--output') + 1]).write_bytes(b'synthetic archive')

        for include_dependencies in (False, True):
            with self.subTest(include_dependencies=include_dependencies), tempfile.TemporaryDirectory() as directory:
                options = ['--include-dependency-images'] if include_dependencies else []
                args = self.args('--output', str(Path(directory) / 'package'), *options)
                with patch.object(bundle, 'checksum', return_value='wasm-sha'), \
                        patch.object(bundle, 'resolve_image_tag', return_value='version'), \
                        patch.object(bundle, 'render_manifests') as render, \
                        patch.object(bundle, 'render_gateway_filter'), \
                        patch.object(bundle, 'render_rate_limiter'), \
                        patch.object(bundle, 'prepare_images', return_value={}) as prepare, \
                        patch.object(bundle, 'run', side_effect=docker_save) as run:
                    bundle.package(args)
                manifest = json.loads((args.output / 'manifest.json').read_text())
                self.assertEqual(manifest['accepted_request_hosts'], ['model.example.invalid', '*.example.invalid'])
                readme = args.output / 'README.md'
                self.assertEqual(readme.read_bytes(), (ROOT / 'docs/offline-deployment.md').read_bytes())
                expected = set(bundle.PROJECT_COMPONENTS) | (set(bundle.RUNTIME_IMAGES) if include_dependencies else set())
                self.assertEqual(set(manifest['archived_images']), expected)
                self.assertEqual(set(prepare.call_args.args[1]), expected)
                self.assertEqual(set(run.call_args.args[0][4:]), set(manifest['archived_images'].values()))
                self.assertEqual(set(render.call_args.args[1]), {*bundle.PROJECT_COMPONENTS, *bundle.RUNTIME_IMAGES})
                self.assertEqual(set(manifest['external_images']), set(manifest['images']) - expected)
                sums = (args.output / 'SHA256SUMS').read_text()
                self.assertIn(bundle.file_sha256(args.output / 'images/images.tar') + '  images/images.tar', sums)
                self.assertIn(bundle.file_sha256(readme) + '  README.md', sums)
                with patch.object(bundle, 'prepare_images') as prepare:
                    with self.assertRaisesRegex(ValueError, '非空'):
                        bundle.package(args)
                prepare.assert_not_called()

    def test_mismatched_image_platform_is_rejected_before_save(self):
        info = [{'Os': 'linux', 'Architecture': 'arm64', 'Id': 'sha256:image'}]
        with patch.object(bundle, 'run', return_value=subprocess.CompletedProcess([], 0, json.dumps(info))):
            with self.assertRaisesRegex(ValueError, '平台'):
                bundle.prepare_images(self.args(), self.images())

    def test_workload_selector_defaults_and_validation(self):
        self.assertEqual(bundle.selector(self.args().gateway_label), {'istio': 'ingressgateway'})
        self.assertEqual(bundle.selector(self.args('--gateway-label', 'app=ai-gateway',
                          '--gateway-label', 'example.com/group=prod').gateway_label),
                         {'app': 'ai-gateway', 'example.com/group': 'prod'})
        for value in ('bad/key/name=x', '=foo', 'app=bad value', '/key=value', 'a..b/key=x', 'a'*64+'=x'):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                bundle.label(value)
        with self.assertRaises(ValueError):
            bundle.selector([('app', 'a'), ('app', 'b')])


if __name__ == '__main__':
    unittest.main()
