"""构建单节点分发包：应用镜像、完整 Kubernetes YAML 与配置，可选携带依赖镜像。"""
import argparse
import base64
import copy
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import standalone_discovery
import standalone_envoy
import standalone_epp
from image_tag import resolve_image_tag
from gateway_workload import DEFAULT_FILTER_NAME, filter_name, label, selector
from render_doris_sql import MIGRATIONS, database_name, render_sql
from wasm_artifact import checksum
from yaml_block import yaml_block as yaml_text
from validate_collection_contracts import load, normalize_request_host_pattern, validate_config
from zoneinfo import ZoneInfo

BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")

ROOT = Path(__file__).resolve().parents[1]
WASM_FILE = ROOT / 'dist/gateway-observer-v1.wasm'
AUTH_WASM = ROOT / 'dist/auth-plugin.wasm'
RATE_LIMITER_WASM = ROOT / 'dist/rate-limiter-plugin.wasm'
PROJECT_COMPONENTS = ('observer', 'consumer', 'usage-worker', 'counter-service')
RUNTIME_IMAGES = {'redis': 'redis:8.6.1','kafka': 'apache/kafka:3.9.2', 'doris': 'apache/doris:all-in-one-4.1.3',
                  'gateway': 'istio/proxyv2:1.13.5'}


def run(command, capture=True):
    return subprocess.run(command, cwd=ROOT, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None)


def dns_name(value):
    if len(value) > 63 or not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]*[a-z0-9])?', value):
        raise argparse.ArgumentTypeError('名称必须为不超过 63 字符的 Kubernetes DNS 标签')
    return value


def write_yaml(path, resources):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('---\n'.join(yaml_text(resource) for resource in resources), encoding='utf-8')


def resource(kind, name, namespace, **fields):
    api = 'apps/v1' if kind in ('Deployment', 'StatefulSet') else 'batch/v1' if kind == 'Job' else 'v1'
    return {'apiVersion': api, 'kind': kind,
            'metadata': {'name': name, 'namespace': namespace}, **fields}


def pod_spec(containers, **fields):
    return {'metadata': {'annotations': {'sidecar.istio.io/inject': 'false'}},
            'spec': {'containers': containers, **fields}}


def volume_claim(name, size, storage_class):
    spec = {'accessModes': ['ReadWriteOnce'], 'resources': {'requests': {'storage': size}}}
    if storage_class is not None:
        spec['storageClassName'] = storage_class
    return {'metadata': {'name': name}, 'spec': spec}


def service(name, namespace, ports, headless=False):
    spec = {'selector': {'app': name}, 'ports': [
        {'name': key, 'port': port, 'targetPort': key} for key, port in ports.items()]}
    if headless:
        spec.update(clusterIP='None', publishNotReadyAddresses=True)
    return resource('Service', name, namespace, spec=spec)


def output_mode(args):
    return getattr(args, 'observer_output_mode', 'doris')


def infrastructure(args, images):
    ns = args.namespace
    kafka_dns = f'llm-token-stats-kafka-0.llm-token-stats-kafka.{ns}.svc.cluster.local'
    environment = {
        'CLUSTER_ID': 'MkU3OEVBNTcwNTJENDM2Qk', 'KAFKA_NODE_ID': '1',
        'KAFKA_PROCESS_ROLES': 'broker,controller',
        'KAFKA_CONTROLLER_QUORUM_VOTERS': '1@' + kafka_dns + ':9093',
        'KAFKA_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
        'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP': 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
        'KAFKA_LISTENERS': 'PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093',
        'KAFKA_ADVERTISED_LISTENERS': 'PLAINTEXT://' + kafka_dns + ':9092',
        'KAFKA_LOG_DIRS': '/var/lib/kafka/data', 'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR': '1', 'KAFKA_AUTO_CREATE_TOPICS_ENABLE': 'false',
    }
    kafka = {'name': 'kafka', 'image': images.get('kafka'), 'imagePullPolicy': 'IfNotPresent',
             'env': [{'name': key, 'value': value} for key, value in environment.items()],
             'ports': [{'name': 'kafka', 'containerPort': 9092}, {'name': 'controller', 'containerPort': 9093}],
             'readinessProbe': {'tcpSocket': {'port': 'kafka'}, 'periodSeconds': 5},
             'resources': {'requests': {'cpu': '250m', 'memory': '1Gi'},
                           'limits': {'cpu': '2', 'memory': '2Gi'}},
             'volumeMounts': [{'name': 'llm-token-stats-data', 'mountPath': '/var/lib/kafka/data'}]}
    doris_ports = {'mysql': 9030, 'fe-http': 8030, 'be-http': 8040}
    doris = {'name': 'doris', 'image': images['doris'], 'imagePullPolicy': 'IfNotPresent',
             'ports': [{'name': key, 'containerPort': port} for key, port in doris_ports.items()],
             'startupProbe': {'httpGet': {'path': '/api/health', 'port': 'fe-http'},
                              'periodSeconds': 5, 'failureThreshold': 120},
             'readinessProbe': {'httpGet': {'path': '/api/health', 'port': 'fe-http'}, 'periodSeconds': 5},
             'volumeMounts': [{'name': 'llm-token-stats-fe-meta', 'mountPath': '/opt/apache-doris/fe/doris-meta'},
                              {'name': 'llm-token-stats-be-storage', 'mountPath': '/opt/apache-doris/be/storage'}]}
    resources = [service('llm-token-stats-doris', ns, doris_ports, headless=True)]
    if output_mode(args) == 'kafka':
        resources.insert(0, service('llm-token-stats-kafka', ns, {'kafka': 9092, 'controller': 9093}, headless=True))
    for name, container, claims in (
            ('kafka', kafka, [volume_claim('llm-token-stats-data', args.kafka_storage, args.storage_class)]),
            ('doris', doris, [volume_claim('llm-token-stats-fe-meta', args.doris_fe_storage, args.storage_class),
                              volume_claim('llm-token-stats-be-storage', args.doris_be_storage, args.storage_class)])):
        if name == 'kafka' and output_mode(args) == 'doris':
            continue
        template = pod_spec([container], terminationGracePeriodSeconds=120)
        app = 'llm-token-stats-' + name
        template['metadata']['labels'] = {'app': app}
        if name == 'kafka':
            template['spec']['securityContext'] = {'fsGroup': 1000}
        resources.append(resource('StatefulSet', app, ns, spec={
            'serviceName': app, 'replicas': 1, 'selector': {'matchLabels': {'app': app}},
            'template': template, 'volumeClaimTemplates': claims}))
    return resources


def worker_credentials(args):
    return 'llm-token-stats-usage-worker-doris' if output_mode(args) == 'doris' else 'llm-token-stats-consumer-credentials'


def configurations(args):
    ns = args.namespace
    kafka = {'bootstrap_servers': [f'llm-token-stats-kafka.{ns}.svc.cluster.local:9092'], 'topic': args.topic}
    observer = json.loads((ROOT / 'configs/observer.production.example.json').read_text())
    if args.mode == 'envoy':
        observer['observer'].pop('wasm_download', None)
        observer['observer']['listen'] = '127.0.0.1:9090'
    observer['kafka'] = kafka
    observer['observer'].update(cluster_name=args.cluster_name, deployment_environment='dev')
    observer['observer']['doris_batch'].update(max_batch_rows=10000, flush_interval_ms=300000)
    consumer = json.loads((ROOT / 'configs/consumer.production.example.json').read_text())
    consumer['kafka'] = copy.deepcopy(kafka)
    consumer['consumer']['group_id'] = args.group
    consumer['doris'].update(database=args.database, fe_url=f'http://llm-token-stats-doris.{ns}.svc.cluster.local:8040')
    observer['observer']['output_mode'] = output_mode(args)
    observer['doris'] = copy.deepcopy(consumer['doris'])
    if output_mode(args) == 'doris':
        del observer['kafka']
    # all-in-one 的 FE 会重定向到容器回环地址，因此直接访问 BE 的 Stream Load 端口。
    credentials = {
        'DORIS_DSN': (f'root@tcp(llm-token-stats-doris.{ns}.svc.cluster.local:9030)/{args.database}'
                      '?timeout=10s&readTimeout=30s&writeTimeout=10s&interpolateParams=true'
                      '&time_zone=%27Asia%2FShanghai%27'),
    }
    resources = [resource('ConfigMap', 'llm-token-stats-' + name, ns,
                          data={name + '.json': json.dumps(config, ensure_ascii=False, indent=2) + '\n'})
                 for name, config in (('observer', observer), ('consumer', consumer))
                 if name == 'observer' or output_mode(args) == 'kafka']
    resources.append(resource('Secret', worker_credentials(args), ns, type='Opaque',
                              data={key: base64.b64encode(value.encode()).decode()
                                    for key, value in credentials.items()}))
    if output_mode(args) == 'doris':
        resources.append(resource('Secret', 'llm-token-stats-observer-doris', ns, type='Opaque',
                                  data={key: base64.b64encode(value.encode()).decode()
                                        for key, value in credentials.items()}))
    # Empty until real HTTP/HTTPS endpoints are configured; never package a lookup token.
    resources.append(resource('Secret', 'llm-token-stats-observer-lookups', ns, type='Opaque', data={}))
    sql = {name: render_sql((ROOT / 'migrations/doris/metering' / name).read_text(), args.database, single_be=True)
           for name in MIGRATIONS}
    resources.append(resource('ConfigMap', 'llm-token-stats-doris-migrations', ns, data=sql))
    return resources


def initialization(args, images):
    ns = args.namespace
    kafka_command = f'''until /opt/kafka/bin/kafka-topics.sh --bootstrap-server llm-token-stats-kafka:9092 \\
  --create --if-not-exists --topic {args.topic} --partitions 24 --replication-factor 1 \\
  --config min.insync.replicas=1 --config retention.ms=259200000 --config cleanup.policy=delete; do
  sleep 5
done
'''
    doris_command = '''sql() { mysql --default-character-set=utf8mb4 -uroot -hllm-token-stats-doris -P9030 "$@"; }
until sql -e 'SHOW BACKENDS;' | awk -F '\\t' '
  NR==1 { for(i=1;i<=NF;i++) if($i=="Alive") alive=i }
  NR>1 && alive && $alive=="true" { ready=1 }
  END { exit !ready }'; do sleep 5; done
'''
    # Only an empty database or the final object/column layout can be initialized.
    from doris_schema import schema
    relations = schema()
    expected = '\n'.join(name + '.' + column['name'] for name in sorted(relations)
                         for column in relations[name]['columns'])
    doris_command += f'''columns=$(sql -N -e "SELECT CONCAT(table_name, '.', column_name) FROM information_schema.columns WHERE table_schema='{args.database}' ORDER BY table_name, ordinal_position;")
if [ -n "$columns" ] && [ "$columns" != '{expected}' ]; then
  echo 'Existing Doris schema differs from the final model; initialize an isolated empty database' >&2
  exit 1
fi
if [ -n "$columns" ]; then
  for table in events_raw ingest_rejections; do
    ddl=$(sql -N -r -e "SHOW CREATE TABLE {args.database}.$table;")
    if ! printf '%s\\n' "$ddl" | grep -Eq '"dynamic_partition[.]time_zone"[[:space:]]*=[[:space:]]*"Asia/Shanghai"'; then
      echo 'Existing Doris calendar differs from Asia/Shanghai; initialize an isolated empty database' >&2
      exit 1
    fi
  done
fi
sql -e 'ADMIN SET FRONTEND CONFIG ("dynamic_partition_enable" = "true");'
'''
    doris_command += ''.join('sql --init-command="SET time_zone = \'Asia/Shanghai\'" < /migrations/' + name + '\n'
                             for name in MIGRATIONS)
    resources = []
    for name, command in (('kafka', kafka_command), ('doris', doris_command)):
        if name == 'kafka' and output_mode(args) == 'doris':
            continue
        container = {'name': 'init', 'image': images[name], 'imagePullPolicy': 'IfNotPresent',
                     'command': ['/bin/bash', '-ec', command]}
        template = pod_spec([container], restartPolicy='OnFailure')
        if name == 'doris':
            container['volumeMounts'] = [{'name': 'migrations', 'mountPath': '/migrations', 'readOnly': True}]
            template['spec']['volumes'] = [{'name': 'migrations',
                                            'configMap': {'name': 'llm-token-stats-doris-migrations'}}]
        resources.append(resource('Job', 'llm-token-stats-' + name + '-init', ns, spec={
            'backoffLimit': 6, 'activeDeadlineSeconds': 1200, 'template': template}))
    return resources


def applications(args, images):
    from observer_storage import configure
    resources = []
    limiter_namespace = args.rate_limiter_namespace or args.namespace
    redis_service = 'redis-service' if args.rate_limiter_legacy_source_names else 'rate-limiter-redis'
    redis_secret = 'redis-secret' if args.rate_limiter_legacy_source_names else 'rate-limiter-redis-secret'
    for name, replicas, ports, cpu, memory in (
            ('observer', 2, {'grpc': 9090, 'health': 9091, 'http-wasm': 9093}, '500m', '256Mi'),
            ('consumer', 1, {'health': 9092}, '250m', '128Mi')):
        if name == 'consumer' and output_mode(args) == 'doris':
            continue
        app = 'llm-token-stats-' + name
        container = {'name': name, 'image': images[name], 'imagePullPolicy': 'IfNotPresent',
                     'args': ['--config', '/config/' + name + '.json'],
                     'ports': [{'name': key, 'containerPort': port} for key, port in ports.items()],
                     'resources': {'requests': {'cpu': cpu, 'memory': memory},
                                   'limits': {'cpu': '2' if name == 'observer' else '1',
                                              'memory': '1Gi' if name == 'observer' else '512Mi'}},
                     'readinessProbe': {'httpGet': {'path': '/readyz', 'port': 'health'}},
                     'livenessProbe': {'httpGet': {'path': '/livez', 'port': 'health'}},
                     'volumeMounts': [{'name': 'config', 'mountPath': '/config', 'readOnly': True}]}
        if name == 'observer':
            container['env'] = [{'name': 'POD_UID', 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.uid'}}}]
            container['envFrom'] = [{'secretRef': {'name': 'llm-token-stats-observer-lookups', 'optional': True}}]
            if output_mode(args) == 'doris':
                container['envFrom'].append({'secretRef': {'name': 'llm-token-stats-observer-doris'}})
        else:
            container['envFrom'] = [{'secretRef': {'name': 'llm-token-stats-consumer-credentials'}}]
        if args.mode == 'envoy':
            container.setdefault('env', []).extend(
                {'name': key, 'valueFrom': {'configMapKeyRef': {
                    'name': 'llm-token-stats-common', 'key': key, 'optional': True}}}
                for key in ('KAFKA_BOOTSTRAP_SERVERS', 'KAFKA_TOPIC'))
        container.setdefault('env', []).append({'name': 'LOG_LEVEL', 'value': 'info'})
        if name == 'observer':
            container['env'].extend([
                {'name': 'TOKEN_QUOTA_REDIS_ADDR',
                 'value': f'{redis_service}.{limiter_namespace}.svc.cluster.local:6379'},
                {'name': 'REDIS_PASSWORD', 'valueFrom': {'secretKeyRef': {
                    'name': redis_secret, 'key': 'redis-password', 'optional': True}}},
            ])
        template = pod_spec([container], volumes=[{'name': 'config', 'configMap': {'name': app}}])
        template['metadata']['labels'] = {'app': app}
        resources.append(resource('Deployment', app, args.namespace, spec={
            'replicas': replicas, 'selector': {'matchLabels': {'app': app}}, 'template': template}))
        if name == 'observer' and args.mode == 'istio':
            svc = service(app, args.namespace, ports)
            headless = configure(resources[-1], svc, args.observer_storage, args.storage_class)
            resources.extend([svc, headless])
    return resources


def gateway_configuration(args):
    hosts = ['*'] if args.accepted_request_host is None else args.accepted_request_host
    if not hosts:
        raise ValueError('Host 白名单不能为空')
    config = load(ROOT / 'configs/gateway-observer.example.json')
    config['accepted_request_hosts'] = [normalize_request_host_pattern(host)
                                        for host in hosts]
    config['observer_cluster'] = ('observer' if args.mode == 'envoy' else
                                  f'outbound|9090||llm-token-stats-observer.{args.namespace}.svc.cluster.local')
    config.update(api_key_header=['x-sfe-api-key', 'Authorization'],
                  extra_request_headers=['Content-Length'],
                  logical_request_id_headers=['x-sfe-request-id'],
                  user_id_header=['x-sfe-user-id'])
    validate_config(config)
    return config



def summary_resources(args, images):
    # The controller schedule is UTC on the supported Kubernetes 1.22 setup.
    from datetime import date
    start = date.fromisoformat(args.collection_start_date)
    if start.isoformat() != args.collection_start_date or start > datetime.now(BUSINESS_ZONE).date():
        raise ValueError('collection-start-date 必须为不晚于北京时间今日的 ISO 日期')
    ns = args.namespace
    settings = {'doris': {'database': args.database, 'dsn_env': 'DORIS_DSN'},
                'summary_worker': {'collection_start_date': args.collection_start_date,
                                   'refresh_timeout_seconds': 1800, 'poll_interval_seconds': 2,
                                   'max_run_seconds': 21600, 'lock_mode': 'kubernetes',
                                   'lease_name': 'llm-token-stats-usage-worker'}}
    container = {'name': 'usage-worker', 'image': images['usage-worker'], 'imagePullPolicy': 'IfNotPresent',
                 'args': ['--config', '/config/usage-worker.json', '--once', '--scheduled'],
                 'envFrom': [{'secretRef': {'name': worker_credentials(args)}}],
                 'env': [{'name': key, 'valueFrom': {'fieldRef': {'fieldPath': field}}}
                         for key, field in [('POD_NAME', 'metadata.name'), ('POD_UID', 'metadata.uid'),
                                            ('POD_NAMESPACE', 'metadata.namespace')]],
                 'volumeMounts': [{'name': 'config', 'mountPath': '/config', 'readOnly': True}],
                 'resources': {'requests': {'cpu': '100m', 'memory': '64Mi'},
                               'limits': {'cpu': '1', 'memory': '512Mi'}}}
    container['env'].append({'name': 'LOG_LEVEL', 'value': 'info'})
    template = pod_spec([container], restartPolicy='Never')
    template['spec'].update(serviceAccountName='llm-token-stats-usage-worker',
                            volumes=[{'name': 'config', 'configMap': {'name': 'llm-token-stats-usage-worker'}}])
    return [resource('ConfigMap', 'llm-token-stats-usage-worker', ns,
                     data={'usage-worker.json': json.dumps(settings, ensure_ascii=False, indent=2)+'\n'}),
            resource('ServiceAccount', 'llm-token-stats-usage-worker', ns),
            resource('Lease', 'llm-token-stats-usage-worker', ns, apiVersion='coordination.k8s.io/v1', spec={}),
            resource('Role', 'llm-token-stats-usage-worker', ns, apiVersion='rbac.authorization.k8s.io/v1', rules=[
                {'apiGroups': ['coordination.k8s.io'], 'resources': ['leases'],
                 'resourceNames': ['llm-token-stats-usage-worker'], 'verbs': ['get', 'update']},
                {'apiGroups': [''], 'resources': ['pods'], 'verbs': ['get']}]),
            resource('RoleBinding', 'llm-token-stats-usage-worker', ns, apiVersion='rbac.authorization.k8s.io/v1',
                     subjects=[{'kind': 'ServiceAccount', 'name': 'llm-token-stats-usage-worker', 'namespace': ns}],
                     roleRef={'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'Role', 'name': 'llm-token-stats-usage-worker'}),
            resource('CronJob', 'llm-token-stats-usage-worker', ns, apiVersion='batch/v1', spec={
                'schedule': '0 * * * *', 'concurrencyPolicy': 'Forbid',
                'successfulJobsHistoryLimit': 2, 'failedJobsHistoryLimit': 3,
                'jobTemplate': {'spec': {'backoffLimit': 2, 'activeDeadlineSeconds': 21600,
                                         'template': template}}})]


def render_kafka_option(args, images, output):
    kafka = copy.copy(args)
    kafka.observer_output_mode = 'kafka'
    directory = output / 'options/kafka'
    write_yaml(directory / '10-infrastructure.yaml', [
        r for r in infrastructure(kafka, images) if r['metadata']['name'] == 'llm-token-stats-kafka'])
    configs = {r['metadata']['name']: r for r in configurations(kafka)}
    write_yaml(directory / '20-config.yaml', [
        configs[name] for name in ('llm-token-stats-consumer', 'llm-token-stats-consumer-credentials')])
    write_yaml(directory / '30-init.yaml', [
        r for r in initialization(kafka, images) if r['metadata']['name'] == 'llm-token-stats-kafka-init'])
    write_yaml(directory / '40-applications.yaml', [
        r for r in applications(kafka, images) if r['metadata']['name'] == 'llm-token-stats-consumer'])
    write_yaml(directory / '50-observer.yaml', [configs['llm-token-stats-observer']])


def render_manifests(args, images, output, pool=None):
    ns = args.namespace
    infra = output / '00_nstruction'
    app = output / '01_application'
    write_yaml(infra / '00-namespace.yaml', [{
        'apiVersion': 'v1', 'kind': 'Namespace',
        'metadata': {'name': ns, 'labels': {'istio-injection': 'disabled'}}}])
    apps = applications(args, images)
    if pool:
        config, labels = pool
        apps = standalone_envoy.resources(args, images, apps[0], config, labels)
        write_yaml(app / '30-upstreams.yaml', [apps.pop(0)])
        access = [item for item in apps if item['kind'] in ('Role', 'RoleBinding', 'ServiceAccount')]
        write_yaml(app / '10-rbac.yaml', access)
        apps = [item for item in apps if item not in access]
    write_yaml(infra / '10-doris.yaml', infrastructure(args, images))
    app_configs = []
    for config in configurations(args):
        if config['metadata']['name'] == 'llm-token-stats-doris-migrations':
            write_yaml(infra / '20-doris-migrations.yaml', [config])
        else:
            app_configs.append(config)
    write_yaml(infra / '30-doris-init.yaml', initialization(args, images))
    write_yaml(app / '20-config.yaml', app_configs)
    write_yaml(app / '40-applications.yaml', apps)
    write_yaml(app / '50-usage-worker.yaml', summary_resources(args, images))
    render_kafka_option(args, images, output)
    migrations = infra / 'migrations'
    migrations.mkdir(exist_ok=True)
    upgrade_dir = migrations / 'upgrades'
    upgrade_dir.mkdir(exist_ok=True)
    for upgrade in sorted((ROOT / 'migrations/doris/upgrades').glob('*.sql')):
        (upgrade_dir / upgrade.name).write_text(render_sql(upgrade.read_text(), args.database), encoding='utf-8')
    for name in MIGRATIONS:
        sql = (ROOT / 'migrations/doris/metering' / name).read_text(encoding='utf-8')
        (migrations / name).write_text(render_sql(sql, args.database), encoding='utf-8')


def render_gateway_filter(args, labels, gateway_config, directory):
    config_path = directory / 'config/gateway-observer.json'
    config_path.parent.mkdir(parents=True)
    config_path.write_text(json.dumps(gateway_config, indent=2) + '\n')
    observer_dns = f'llm-token-stats-observer.{args.namespace}.svc.cluster.local'
    command = [sys.executable, str(ROOT / 'scripts/render_gateway_filter.py'),
               '--enable', '--omit-proxy-match', '--config', str(config_path),
               '--output', str(directory / 'envoyfilter.yaml'),
               '--gateway-namespace', args.gateway_namespace,
               '--envoyfilter-name', args.envoyfilter_name,
               '--wasm-file', str(WASM_FILE),
               '--wasm-url', f'http://{observer_dns}:9093/wasm/gateway-observer-v1.wasm',
               '--wasm-cluster', f'outbound|9093||{observer_dns}']
    for key, value in labels.items():
        command.extend(['--gateway-label', f'{key}={value}'])
    run(command, capture=False)


def render_rate_limiter(args, labels, images, output):
    standalone = args.mode == 'envoy'
    destinations = {'rate-limiter-redis.yaml': '00_nstruction/11-redis.yaml'}
    if not standalone:
        destinations.update({
            'rate-limiter-counter-service-deployment.yaml': '01_application/41-counter-service.yaml',
            'rate-limiter-plugin-envoyfilter.yaml': '03_envoyfilter/rate-limiter-plugin-envoyfilter.yaml',
        })
    with tempfile.TemporaryDirectory(prefix='limiter-manifests-', dir=output.parent) as staging:
        command = ['go', 'run', '-buildvcs=false', './cmd/render-rate-limiter-manifests',
                   '--output', staging, '--namespace', args.rate_limiter_namespace or args.namespace,
                   '--gateway-namespace', args.gateway_namespace,
                   '--image', images['counter-service'], '--wasm', str(RATE_LIMITER_WASM)]
        for key, value in labels.items():
            command.extend(['--gateway-label', f'{key}={value}'])
        if not standalone and args.istio_rejection_events:
            command.extend(['--rejection-observer-cluster', gateway_configuration(args)['observer_cluster']])
        if args.rate_limiter_legacy_source_names:
            command.append('--legacy-source-names')
        subprocess.run(command, cwd=ROOT, check=True)
        for name, destination in destinations.items():
            shutil.copyfile(Path(staging) / 'deploy/istio' / name, output / destination)
    scripts = output / 'scripts'
    scripts.mkdir()
    shutil.copy2(ROOT / 'scripts/import-service-configs.sh', scripts)
    shutil.copytree(ROOT / 'scripts/counter-service-client', scripts / 'counter-service-client')


def build_counter_image(args, image):
    with tempfile.TemporaryDirectory(prefix='limiter-image-', dir=ROOT / 'dist') as staging:
        arch = args.platform.split('/')[1]
        run(['make', '-C', str(ROOT), 'counter-service',
             f'ARCH={arch}', f'OUTPUT_DIR={staging}'], capture=False)
        shutil.copyfile(RATE_LIMITER_WASM, Path(staging) / RATE_LIMITER_WASM.name)
        run(['docker', 'build', '--platform', args.platform, '--network', args.build_network,
             '-f', str(ROOT / 'deploy/rate-limiter/Dockerfile.counter-service-artifacts'),
             '-t', image, staging], capture=False)


def prepare_images(args, images):
    if args.mode == 'envoy':
        with tempfile.TemporaryDirectory(prefix='auth-', dir=ROOT / 'dist') as staging:
            run(['make', '-C', str(ROOT), 'auth-simulator', 'ARCH=' + args.platform.split('/')[1],
                 'OUTPUT_DIR=' + staging], capture=False)
            run(['docker', 'build', '--platform', args.platform, '--network', args.build_network,
                 '-f', 'deploy/standalone/Dockerfile.auth-simulator', '-t', images['auth-simulator'], staging],
                capture=False)
        with tempfile.TemporaryDirectory(prefix='gateway-', dir=ROOT / 'dist') as staging:
            standalone_discovery.build(staging, args.platform.split('/')[1])
            for path in (WASM_FILE, RATE_LIMITER_WASM, AUTH_WASM):
                shutil.copyfile(path, Path(staging) / path.name)
            run(['docker', 'build', '--platform', args.platform, '--network', args.build_network,
                 '-f', 'deploy/standalone/Dockerfile', '-t', images['gateway'], staging], capture=False)
    for name in ('observer', 'consumer', 'usage-worker'):
        if name not in images:
            continue
        print('构建镜像：' + images[name], flush=True)
        run(['docker', 'build', '--platform', args.platform, '--network', args.build_network,
             '--build-arg', 'HTTP_PROXY', '--build-arg', 'HTTPS_PROXY', '--build-arg', 'NO_PROXY',
             '-f', f'deploy/{name}/Dockerfile',
             '-t', images[name], '.'], capture=False)
    if 'counter-service' in images:
        build_counter_image(args, images['counter-service'])
    records = {}
    for image in dict.fromkeys(images.values()):
        try:
            raw = run(['docker', 'image', 'inspect', image]).stdout
        except subprocess.CalledProcessError:
            run(['docker', 'pull', '--platform', args.platform, image], capture=False)
            raw = run(['docker', 'image', 'inspect', image]).stdout
        info = json.loads(raw)[0]
        if info['Os'] + '/' + info['Architecture'] != args.platform:
            raise ValueError('镜像平台与分发平台不一致：' + image)
        records[image] = {'id': info['Id'], 'repo_digests': info.get('RepoDigests') or []}
    return records


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def set_chart_images(path, images):
    # 只替换标量，保留 values 中的注释、示例、锚点和原有缩进。
    import yaml

    source = path.read_text()
    root = dict((key.value, node) for key, node in yaml.compose(source).value)
    replacements = []
    for section, image in [('', images['gateway']), ('observer', images['observer']),
                           ('counter_service', images['counter-service']),
                           ('auth', images['auth-simulator']), ('epp', standalone_epp.IMAGE)]:
        parent = root if not section else {k.value: v for k, v in root[section].value}
        fields = {k.value: v for k, v in parent['image'].value}
        repository, tag = image.rsplit(':', 1)
        for key, value in [('repository', repository), ('tag', tag)]:
            node = fields[key]
            replacements.append((node.start_mark.index, node.end_mark.index, json.dumps(value)))
    for start, end, value in sorted(replacements, reverse=True):
        source = source[:start] + value + source[end:]
    path.write_text(source)


def package_charts(output, images):
    import yaml

    destination = output / 'helm'
    destination.mkdir()
    charts = {}
    with tempfile.TemporaryDirectory() as staging:
        for name in ('standalone-common', 'standalone-envoy'):
            chart = Path(staging) / name
            shutil.copytree(ROOT / 'helm' / name, chart,
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
            flags = []
            if name == 'standalone-envoy':
                flags = ['--set', 'service_id=svc,provider_id=provider,provider_name=platform']
                set_chart_images(chart / 'values.yaml', images)
            else:
                flags = ['--set', 'doris.dsn=synthetic']
            run(['helm', 'lint', '--strict', chart, *flags], capture=False)
            run(['helm', 'template', 'test', chart, *flags])
            run(['helm', 'package', chart, '--destination', destination], capture=False)
            version = yaml.safe_load((chart / 'Chart.yaml').read_text())['version']
            archive = destination / f'{name}-{version}.tgz'
            if not archive.is_file():
                raise ValueError(f'缺少 Chart 归档 {archive}')
            charts[name] = {'version': version, 'path': str(archive.relative_to(output))}
    return charts


def package(args):
    target = args.output.resolve()
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError('输出目录已存在且非空，请通过 PACKAGE_DIR 指定新目录：' + str(target))
    gateway_config = gateway_configuration(args)
    wasm_sha = checksum(WASM_FILE)
    limiter_sha = checksum(RATE_LIMITER_WASM)
    standalone = args.mode == 'envoy'
    if standalone:
        auth_sha = checksum(AUTH_WASM)
        name, labels = standalone_envoy.pool_settings(args)
        gateway_config['enabled'] = True
        validate_config(gateway_config, release=True)
    else:
        if args.enable_auth or args.auth_host or args.auth_port is not None or args.enable_epp or args.pool_name or args.model_label or args.model_namespace:
            raise ValueError('池配置仅用于 --mode envoy')
        labels = selector(args.gateway_label)
    tag = resolve_image_tag()
    images = {**{name: f'llm-token-stats-{name}:{tag}' for name in PROJECT_COMPONENTS},
              **RUNTIME_IMAGES}
    components = PROJECT_COMPONENTS
    if standalone:
        images['gateway'] = f'llm-token-stats-envoy:{tag}'
        images['auth-simulator'] = f'llm-token-stats-auth-simulator:{tag}'
        components += ('gateway', 'auth-simulator')
        if args.enable_epp:
            images['epp'] = standalone_epp.IMAGE
            components += ('epp',)
    archived_images = images if args.include_dependency_images else {
        name: images[name] for name in components}
    external_images = {name: image for name, image in images.items() if name not in archived_images}
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.metering-package-', dir=target.parent) as directory:
        output = Path(directory) / 'package'
        output.mkdir(mode=0o700)
        if standalone:
            render_manifests(args, images, output, (gateway_config, labels))
        else:
            render_manifests(args, images, output)
            render_gateway_filter(args, labels, gateway_config, output / '03_envoyfilter')
        render_rate_limiter(args, {} if standalone else labels, images, output)
        if standalone:
            charts = package_charts(output, images)
        # 配置、工作负载标签、Wasm 校验全部通过后，才构建镜像并导出。
        records = prepare_images(args, archived_images)
        (output / 'images').mkdir()
        print('导出镜像：' + ', '.join(archived_images.values()), flush=True)
        run(['docker', 'save', '--output', str(output / 'images/images.tar'),
             *dict.fromkeys(archived_images.values())], capture=False)
        manifest = {'image_tag': tag, 'platform': args.platform, 'images': images,
                    'archived_images': archived_images, 'external_images': external_images,
                    'image_details': records, 'wasm_sha256': wasm_sha,
                    'doris_migrations': list(MIGRATIONS), 'observer_output_mode': output_mode(args),
                    'optional_manifests': {'kafka': 'options/kafka'},
                    'rate_limiter_wasm_sha256': limiter_sha,
                    'rate_limiter_namespace': args.rate_limiter_namespace or args.namespace,
                    'rate_limiter_filter_name': ('rate-limiter' if args.rate_limiter_legacy_source_names
                                                 else 'rate-limiter-plugin'),
                    'namespace': args.namespace, 'gateway_namespace': args.gateway_namespace,
                    'accepted_request_hosts': gateway_config['accepted_request_hosts'],
                    'gateway_selector': labels, 'gateway_filter_name': args.envoyfilter_name,
                    'gateway_identity_source': 'node.metadata.NAMESPACE/NAME'}
        if standalone:
            for key in ('gateway_filter_name', 'rate_limiter_filter_name', 'gateway_selector'):
                del manifest[key]
            manifest.update(deploy_mode='envoy', gateway_namespace=args.namespace,
                            auth_wasm_sha256=auth_sha, auth_enabled=bool(args.enable_auth or args.auth_host),
                            charts=charts,
                            gateway_identity_source='node.metadata.NAMESPACE/NAME or GATEWAY_POD_NAMESPACE/GATEWAY_POD_NAME',
                            gateway_service=name, model_selector=labels, model_port=args.model_port,
                            model_namespace=args.model_namespace or args.namespace)
            if args.enable_epp:
                manifest['epp_service'] = name + '-epp'
        (output / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n')
        guide = 'standalone-deployment.md' if standalone else 'offline-deployment.md'
        shutil.copyfile(ROOT / 'docs' / guide, output / 'README.md')
        files = sorted(path for path in output.rglob('*') if path.is_file())
        (output / 'SHA256SUMS').write_text(''.join(
            file_sha256(path) + '  ' + str(path.relative_to(output)) + '\n' for path in files))
        os.replace(output, target)
    print('分发包已生成：' + str(target), flush=True)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode', choices=['istio', 'envoy'], default='envoy')
    p.add_argument('--enable-auth', action='store_true', help='启用认证，默认使用本地测试模拟器')
    p.add_argument('--auth-host', help='启用外部认证，指定 DNS 名或 IPv4')
    p.add_argument('--auth-port', type=int, help='认证端口，本地默认 8082，外部默认 8080')
    p.add_argument('--enable-epp', action='store_true', help='独立 Envoy 每池部署一个 llm-d-router EPP')
    p.add_argument('--service-id', default='')
    p.add_argument('--provider-id', default='')
    p.add_argument('--provider-name', default='')
    p.add_argument('--pool-name', type=dns_name)
    p.add_argument('--model-namespace', type=dns_name)
    p.add_argument('--model-label', type=label, action='append', metavar='KEY=VALUE')
    p.add_argument('--model-port', type=int, default=8000)
    p.add_argument('--replicas', type=int, default=2)
    p.add_argument('--output', type=Path, default=ROOT / 'dist/package')
    p.add_argument('--namespace', type=dns_name, default='metering')
    p.add_argument('--rate-limiter-namespace', type=dns_name, help='限流服务命名空间，默认使用 --namespace')
    p.add_argument('--rate-limiter-legacy-source-names', action='store_true',
                   help='升级曾直接应用旧源码模板的部署时沿用原对象名称')
    p.add_argument('--istio-rejection-events', action='store_true',
                   help='为 Istio 限流插件开启拒绝事件，并将其放在普通采集前')
    p.add_argument('--gateway-namespace', type=dns_name, default='istio-system')
    p.add_argument('--envoyfilter-name', type=filter_name, default=DEFAULT_FILTER_NAME)
    p.add_argument('--accepted-request-host', action='append', metavar='HOST',
                   help='目标业务 Host 白名单，可重复；省略时默认 *，显式传参完整覆盖默认值')
    p.add_argument('--gateway-label', type=label, action='append', metavar='KEY=VALUE',
                   help='目标网关标签，可重复；省略时默认 istio=ingressgateway')
    p.add_argument('--cluster-name', default='metering-single-node')
    p.add_argument('--database', type=database_name, default='metering')
    p.add_argument('--topic', default='llm-metering-events')
    p.add_argument('--group', default='llm-metering-doris-v1')
    p.add_argument('--collection-start-date', default=datetime.now(BUSINESS_ZONE).date().isoformat(),
                   help='实际开始采集的北京时间日期；已有环境必须显式指定，不能从空分区推断')
    p.add_argument('--platform', choices=['linux/amd64', 'linux/arm64'], default='linux/amd64')
    p.add_argument('--include-dependency-images', action='store_true',
                   help='同时归档 Redis、Kafka、Doris 和 Istio 模式的 proxyv2。独立网关镜像始终随 envoy 包提供')
    p.add_argument('--build-network', default='host', help='Docker 构建网络，默认 host；可指定 default')
    p.add_argument('--observer-output-mode', choices=['doris'], default='doris',
                   help='基础清单使用 Doris 直写，Kafka 资源随包提供于 options/kafka')
    p.add_argument('--observer-storage', default='20Gi', help='仅 Istio 模式的 Observer PVC 大小')
    p.add_argument('--storage-class', help='省略时使用目标集群默认 StorageClass；空串表示手工绑定 PV')
    p.add_argument('--kafka-storage', default='10Gi')
    p.add_argument('--doris-fe-storage', default='10Gi')
    p.add_argument('--doris-be-storage', default='20Gi')
    return p


def main():
    p = parser()
    args = p.parse_args()
    if not re.fullmatch(r'[A-Za-z0-9._-]{1,249}', args.topic) or args.topic in ('.', '..'):
        p.error('无效 Kafka topic')
    if not re.fullmatch(r'[A-Za-z0-9._-]{1,128}', args.group):
        p.error('无效 Consumer group')
    if not args.cluster_name.strip() or len(args.cluster_name) > 128:
        p.error('cluster-name 必须为 1–128 字符')
    for value in (args.observer_storage, args.kafka_storage, args.doris_fe_storage, args.doris_be_storage):
        if not re.fullmatch(r'[1-9][0-9]*(?:Mi|Gi|Ti)', value):
            p.error('存储容量必须为正整数并以 Mi、Gi 或 Ti 结尾')
    os.umask(0o077)
    try:
        package(args)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        p.exit(1, '打包失败：' + str(error) + '\n')


if __name__ == '__main__':
    main()
