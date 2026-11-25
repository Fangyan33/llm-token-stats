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
import subprocess
import sys
import tempfile

from image_tag import resolve_image_tag
from gateway_workload import DEFAULT_FILTER_NAME, filter_name, label, selector
from render_doris_sql import MIGRATIONS, database_name, render_sql
from wasm_artifact import checksum
from validate_collection_contracts import load, normalize_request_host_pattern, validate_config
from zoneinfo import ZoneInfo

BUSINESS_ZONE = ZoneInfo("Asia/Shanghai")

ROOT = Path(__file__).resolve().parents[1]
RUNTIME_IMAGES = {'kafka': 'apache/kafka:3.9.2', 'doris': 'apache/doris:all-in-one-4.1.3',
                  'gateway': 'istio/proxyv2:1.14.6'}


def run(command, capture=True):
    return subprocess.run(command, cwd=ROOT, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None)


def dns_name(value):
    if len(value) > 63 or not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]*[a-z0-9])?', value):
        raise argparse.ArgumentTypeError('名称必须为不超过 63 字符的 Kubernetes DNS 标签')
    return value


def yaml_text(value, indent=0):
    """只输出 JSON 数据类型的 YAML，不依赖目标环境安装 PyYAML。"""
    def scalar(item):
        return json.dumps(item, ensure_ascii=False)

    def field(prefix, item):
        if isinstance(item, (dict, list)) and item:
            return prefix + '\n' + yaml_text(item, indent + 2)
        if isinstance(item, str) and '\n' in item:
            marker = '|' if item.endswith('\n') else '|-'
            return prefix + ' ' + marker + '\n' + ''.join(
                ' ' * (indent + 2) + line + '\n' for line in item.splitlines())
        return prefix + ' ' + scalar(item) + '\n'

    space = ' ' * indent
    if isinstance(value, dict):
        return ''.join(field(space + scalar(key) + ':', item) for key, item in value.items())
    if isinstance(value, list):
        return ''.join(field(space + '-', item) for item in value)
    raise ValueError('YAML 根节点必须为对象或数组')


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
    kafka = {'name': 'kafka', 'image': images['kafka'], 'imagePullPolicy': 'IfNotPresent',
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
    resources = [service('llm-token-stats-kafka', ns, {'kafka': 9092, 'controller': 9093}, headless=True),
                 service('llm-token-stats-doris', ns, doris_ports, headless=True)]
    for name, container, claims in (
            ('kafka', kafka, [volume_claim('llm-token-stats-data', args.kafka_storage, args.storage_class)]),
            ('doris', doris, [volume_claim('llm-token-stats-fe-meta', args.doris_fe_storage, args.storage_class),
                              volume_claim('llm-token-stats-be-storage', args.doris_be_storage, args.storage_class)])):
        template = pod_spec([container], terminationGracePeriodSeconds=120)
        app = 'llm-token-stats-' + name
        template['metadata']['labels'] = {'app': app}
        if name == 'kafka':
            template['spec']['securityContext'] = {'fsGroup': 1000}
        resources.append(resource('StatefulSet', app, ns, spec={
            'serviceName': app, 'replicas': 1, 'selector': {'matchLabels': {'app': app}},
            'template': template, 'volumeClaimTemplates': claims}))
    return resources


def configurations(args):
    ns = args.namespace
    kafka = {'bootstrap_servers': [f'llm-token-stats-kafka.{ns}.svc.cluster.local:9092'], 'topic': args.topic}
    observer = json.loads((ROOT / 'configs/observer.production.example.json').read_text())
    observer['kafka'] = kafka
    observer['observer'].update(cluster_name=args.cluster_name, deployment_environment='dev')
    consumer = json.loads((ROOT / 'configs/consumer.production.example.json').read_text())
    consumer['kafka'] = copy.deepcopy(kafka)
    consumer['consumer']['group_id'] = args.group
    consumer['doris'].update(database=args.database, fe_url=f'http://llm-token-stats-doris.{ns}.svc.cluster.local:8040')
    # all-in-one 的 FE 会重定向到容器回环地址，因此直接访问 BE 的 Stream Load 端口。
    credentials = {
        'DORIS_DSN': (f'root@tcp(llm-token-stats-doris.{ns}.svc.cluster.local:9030)/{args.database}'
                      '?timeout=10s&readTimeout=30s&writeTimeout=10s&interpolateParams=true'
                      '&time_zone=%27Asia%2FShanghai%27'),
    }
    resources = [resource('ConfigMap', 'llm-token-stats-' + name, ns,
                          data={name + '.json': json.dumps(config, ensure_ascii=False, indent=2) + '\n'})
                 for name, config in (('observer', observer), ('consumer', consumer))]
    resources.append(resource('Secret', 'llm-token-stats-consumer-credentials', ns, type='Opaque',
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
    resources = []
    for name, replicas, ports, cpu, memory in (
            ('observer', 2, {'grpc': 9090, 'health': 9091, 'http-wasm': 9093}, '500m', '256Mi'),
            ('consumer', 1, {'health': 9092}, '250m', '128Mi')):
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
        else:
            container['envFrom'] = [{'secretRef': {'name': 'llm-token-stats-consumer-credentials'}}]
        container.setdefault('env', []).append({'name': 'LOG_LEVEL', 'value': 'info'})
        template = pod_spec([container], volumes=[{'name': 'config', 'configMap': {'name': app}}])
        template['metadata']['labels'] = {'app': app}
        resources.append(resource('Deployment', app, args.namespace, spec={
            'replicas': replicas, 'selector': {'matchLabels': {'app': app}}, 'template': template}))
        if name == 'observer':
            resources.append(service(app, args.namespace, ports))
    return resources


def gateway_configuration(args):
    hosts = ['*'] if args.accepted_request_host is None else args.accepted_request_host
    if not hosts:
        raise ValueError('Host 白名单不能为空')
    config = load(ROOT / 'configs/gateway-observer.example.json')
    config['accepted_request_hosts'] = [normalize_request_host_pattern(host)
                                        for host in hosts]
    config['observer_cluster'] = 'outbound|9090||llm-token-stats-observer.' + args.namespace + '.svc.cluster.local'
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
                 'args': ['--config', '/config/usage-worker.json', '--once'],
                 'envFrom': [{'secretRef': {'name': 'llm-token-stats-consumer-credentials'}}],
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
                'schedule': '0 17 * * *', 'concurrencyPolicy': 'Forbid',
                'successfulJobsHistoryLimit': 2, 'failedJobsHistoryLimit': 3,
                'jobTemplate': {'spec': {'backoffLimit': 2, 'activeDeadlineSeconds': 21600,
                                         'template': template}}})]


def render_manifests(args, images, output, wasm_file=None):
    gateway_config = gateway_configuration(args)
    ns = args.namespace
    write_yaml(output / 'k8s/00-namespace.yaml', [{
        'apiVersion': 'v1', 'kind': 'Namespace',
        'metadata': {'name': ns, 'labels': {'istio-injection': 'disabled'}}}])
    for filename, resources in (
            ('10-infrastructure', infrastructure(args, images)),
            ('20-config', configurations(args)), ('30-init', initialization(args, images)),
            ('40-applications', applications(args, images)),
            ('50-usage-worker', summary_resources(args, images))):
        write_yaml(output / 'k8s' / (filename + '.yaml'), resources)
    migrations = output / 'migrations'
    migrations.mkdir(exist_ok=True)
    for name in MIGRATIONS:
        sql = (ROOT / 'migrations/doris/metering' / name).read_text(encoding='utf-8')
        (migrations / name).write_text(render_sql(sql, args.database), encoding='utf-8')
    dns = f'llm-token-stats-observer.{ns}.svc.cluster.local'
    config_path = output / 'gateway-observer.json'
    config_path.write_text(json.dumps(gateway_config, indent=2) + '\n')
    for mode in ('disabled', 'enabled'):
        target = output / 'gateway' / mode / 'envoyfilter.yaml'
        command = [sys.executable, str(ROOT / 'scripts/render_gateway_filter.py'),
                   '--gateway-namespace', args.gateway_namespace,
                   '--envoyfilter-name', args.envoyfilter_name, '--config', str(config_path),
                   '--wasm-file', str(wasm_file or ROOT / 'dist/gateway-observer-v1.wasm'),
                   '--wasm-url', 'http://' + dns + ':9093/wasm/gateway-observer-v1.wasm',
                   '--wasm-cluster', 'outbound|9093||' + dns, '--output', str(target)]
        for key, value in selector(args.gateway_label).items():
            command += ['--gateway-label', key + '=' + value]
        if mode == 'enabled':
            command.append('--enable')
        run(command)
        text = target.read_text()
        if mode == 'disabled':
            (output / 'envoyfilter.yaml').write_text(text, encoding='utf-8')
    config_path.unlink()
    (output / "scripts").mkdir(exist_ok=True)
    for name in ("reload_gateway_filter.py", "gateway_workload.py"):
        (output / "scripts" / name).write_bytes((ROOT / "scripts" / name).read_bytes())


def prepare_images(args, images):
    for name in ('observer', 'consumer', 'usage-worker'):
        print('构建镜像：' + images[name], flush=True)
        run(['docker', 'build', '--platform', args.platform, '--network', args.build_network,
             '--build-arg', 'HTTP_PROXY', '--build-arg', 'HTTPS_PROXY', '--build-arg', 'NO_PROXY',
             '-f', f'deploy/{name}/Dockerfile',
             '-t', images[name], '.'], capture=False)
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


def package(args):
    target = args.output.resolve()
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError('输出目录已存在且非空，请通过 PACKAGE_DIR 指定新目录：' + str(target))
    gateway_config = gateway_configuration(args)
    wasm_sha = checksum(ROOT / 'dist/gateway-observer-v1.wasm')
    labels = selector(args.gateway_label)
    tag = resolve_image_tag()
    images = {'observer': 'llm-token-stats-observer:' + tag, 'consumer': 'llm-token-stats-consumer:' + tag,
              'usage-worker': 'llm-token-stats-usage-worker:' + tag,
              **RUNTIME_IMAGES}
    archived_images = images if args.include_dependency_images else {
        name: images[name] for name in ('observer', 'consumer', 'usage-worker')}
    external_images = {name: image for name, image in images.items() if name not in archived_images}
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.metering-package-', dir=target.parent) as directory:
        output = Path(directory) / 'package'
        output.mkdir(mode=0o700)
        render_manifests(args, images, output)
        # 配置、工作负载标签、Wasm 校验全部通过后，才构建镜像并导出。
        records = prepare_images(args, archived_images)
        (output / 'images').mkdir()
        print('导出镜像：' + ', '.join(archived_images.values()), flush=True)
        run(['docker', 'save', '--output', str(output / 'images/images.tar'),
             *dict.fromkeys(archived_images.values())], capture=False)
        manifest = {'image_tag': tag, 'platform': args.platform, 'images': images,
                    'archived_images': archived_images, 'external_images': external_images,
                    'image_details': records, 'wasm_sha256': wasm_sha,
                    'doris_migrations': list(MIGRATIONS),
                    'namespace': args.namespace, 'gateway_namespace': args.gateway_namespace,
                    'accepted_request_hosts': gateway_config['accepted_request_hosts'],
                    'gateway_selector': labels, 'gateway_filter_name': args.envoyfilter_name,
                    'gateway_identity_source': 'node.metadata.NAMESPACE/NAME'}
        (output / 'manifest.json').write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n')
        (output / 'README.md').write_text(package_readme(args), encoding='utf-8')
        files = sorted(path for path in output.rglob('*') if path.is_file())
        (output / 'SHA256SUMS').write_text(''.join(
            file_sha256(path) + '  ' + str(path.relative_to(output)) + '\n' for path in files))
        os.replace(output, target)
    print('分发包已生成：' + str(target), flush=True)


def package_readme(args):
    hosts = gateway_configuration(args)['accepted_request_hosts']
    image_note = ('镜像归档包含 Observer、Consumer、usage-worker、Kafka、Doris、Istio proxyv2。'
                  if args.include_dependency_images else
                  '镜像归档包含 Observer、Consumer、usage-worker；Kafka、Doris、Istio proxyv2 镜像不随包提供。\n'
                  'Kafka / Doris 部署清单和初始化 Job 仍保留；部署前需保证节点能拉取这些依赖镜像，\n'
                  '或在所有可能调度相关 Pod 的节点预先导入对应镜像。已有 Istio 网关继续复用。')
    return f'''# 单节点采集分发包

运行平台：{args.platform}；采集命名空间：{args.namespace}。
Kafka 3.9.2（24 分区、单副本、保留 72 小时），Doris 4.1.3（单 FE / BE）。
本包使用明文 Kafka 和 Doris root 空密码，仅用于受控开发环境；不代表生产 G0–G5 验收。
采集网关数据平面使用已评估的 Istio proxyv2:1.14.6（Envoy 1.22.7-dev），目标集群需已有兼容的 Istio 控制面、网关业务路由和鉴权，以及可用的 StorageClass / PV。
本包不安装 Istio、不修改已有网关的 Deployment、路由和鉴权。
{image_note}
Wasm 已嵌入 Observer 镜像。manifest.json 的 images 记录全部镜像引用，
archived_images 记录归档内镜像，external_images 记录需由目标环境准备的镜像。
Wasm Host 白名单：{json.dumps(hosts, ensure_ascii=False)}，同时记录于 manifest.json 和每个 EnvoyFilter。
省略 --accepted-request-host 时默认 ["*"]，匹配全部合法 DNS Host；显式传参完整覆盖默认值。
后缀通配匹配子域名，不含根域名。
包根目录 envoyfilter.yaml 提供关闭态 EnvoyFilter；
gateway/disabled/ 和 gateway/enabled/ 分别提供同一工作负载的关闭态与启用态配置。
打包不查询 Kubernetes，不记录 Pod 名称或 UID。实例标识在运行时读取为 namespace/pod-name。

采集时长只通过 Wasm 的 `observation_max_ms` 配置，省略时及模板默认均为 1800000 ms（30 分钟），
显式配置范围为 1–3600000 ms（最多 1 小时）。Observer 不再接受 `max_observation_ms`，
内部固定 1 小时＋5 秒兜底清理，正常结束或取消时立即清理。
升级已有环境须从 Observer 的 ConfigMap 删除旧字段，先滚动完成 Observer，再更新 Wasm。

归属 API 默认 URI 为空，使用占位实现。启用服务查询时，在 `k8s/20-config.yaml` 的
`observer.json` 中保留实际 `service_lookup.uri`，将 `service_lookup.credential_env` 设为
`METERING_SERVICE_LOOKUP_TOKEN`。`credential_env` 只能填写环境变量名，不能填写密钥；
密钥通过 `llm-token-stats-observer-lookups` Secret 的同名键注入，现有 Deployment 已配置 `envFrom`。
客户查询 URI 为空时无需配置客户查询密钥；启用后同理使用 `METERING_CUSTOMER_LOOKUP_TOKEN`。

已部署环境可先用 `kubectl -n {args.namespace} edit configmap llm-token-stats-observer` 修正变量名，
再从无额外换行的密钥文件更新 Secret，并重启 Observer：

```sh
kubectl -n {args.namespace} create secret generic llm-token-stats-observer-lookups --from-file=METERING_SERVICE_LOOKUP_TOKEN=/安全目录/service-lookup-token --dry-run=client -o yaml | kubectl apply -f -
kubectl -n {args.namespace} rollout restart deployment/llm-token-stats-observer
kubectl -n {args.namespace} rollout status deployment/llm-token-stats-observer --timeout=5m
```

`config_lookup` 表示归属查询参数或凭据变量名校验失败；变量名合法但对应密钥缺失时，报 `lookup_credential`。
查看 `event=configuration_validation_failed` 的 `config_field`、`reason` 和 `expected` 定位具体配置项；数值错误带 `actual`，数组字段带下标。
成功解码后每阶段最多列出 32 条明细，退出摘要带 `error_count` 与 `omitted_count`；语法或类型错误先修复解码问题。
`environment_variable_empty` 表示对应环境变量为空，`invalid_dsn` 表示 DSN 格式错误，`database_mismatch` 表示 DSN 数据库与 `doris.database` 不一致。
日志可记录合法环境变量名，不输出密钥值、完整 DSN 或配置原文。Wasm 配置错误的 `action=passthrough` 表示已跳过采集并继续转发业务。
将同一修正同步到留存的 YAML；包内空 Secret 用于初次部署，提供真实密钥后不要用空内容覆盖它。

在本目录校验：

```sh
sha256sum -c SHA256SUMS
```

在每个可能调度这些 Pod 的 Kubernetes 节点导入镜像。
Docker 运行时使用 `docker load -i images/images.tar`；containerd 使用
`sudo ctr -n k8s.io images import images/images.tar`。
kind 环境可用 `kind load image-archive images/images.tar --name 集群名`。
镜像使用原始 tag 和 IfNotPresent，名称与 manifest.json、YAML 完全一致。

先部署采集组件，等待初始化完成；以下 YAML 已包含全部配置、Secret、迁移与 Job，无需再次渲染：

```sh
kubectl apply -f k8s/
kubectl -n {args.namespace} wait --for=condition=complete job/llm-token-stats-kafka-init job/llm-token-stats-doris-init --timeout=20m
kubectl -n {args.namespace} rollout status deployment/llm-token-stats-consumer --timeout=5m
kubectl -n {args.namespace} rollout status deployment/llm-token-stats-observer --timeout=5m
kubectl -n {args.namespace} get pods,svc,pvc
```

本包对象统一使用 llm-token-stats- 前缀，改名会创建新资源；已有 Kafka/Doris 数据与 PVC 不自动迁移或删除。
升级须先停用旧 Consumer 和 usage-worker，安排数据迁移；再启动对应新工作负载。
从旧包升级时先按旧清单移除旧 EnvoyFilter（包括按 UID、标签摘要或固定名 gateway-observer 命名的资源），避免重复安装；
不要同时保留新旧过滤器。旧配置中的 gateway_instance_id 已移除，必须使用与新 Wasm 配套的配置。

确认 Wasm 下载内容与 manifest.json 的 wasm_sha256 一致、过滤器顺序为 ext_authz → Wasm → router 后，
对已存在的网关应用插件。先应用包根目录汇总的关闭态配置，再启用并重推。关闭态不加载 Wasm，实际加载和采集检查在启用后完成：

```sh
kubectl apply -f envoyfilter.yaml
# 目标网关先关闭 Agent 下载转换并完成滚动（见下文），然后启用采集
kubectl apply -f gateway/enabled/
python3 scripts/reload_gateway_filter.py --context CONTEXT --gateway-namespace {args.gateway_namespace} --envoyfilter-name {args.envoyfilter_name}
# 需要关闭采集时
kubectl apply -f envoyfilter.yaml
```

网关命名空间：{args.gateway_namespace}；工作负载标签：{json.dumps(selector(args.gateway_label), ensure_ascii=False)}。

Observer、Consumer、usage-worker 的 LOG_LEVEL 默认 info，支持 debug/info/warn/error，修改环境变量后重启生效。
日志为单行可读文本；同类故障首次详细输出、每 30 秒汇总重复次数，日志输出有界且不等待采集热路径。
Wasm 仅输出 INFO/WARN/ERROR，debug 与 info 的输出范围相同；EnvoyFilter 只向 VM 透传 LOG_LEVEL。
在既有网关 istio-proxy 容器中设置 LOG_LEVEL=info，并在 Pod 模板的
sidecar.istio.io/componentLogLevel 注解中合并 wasm:info，保留其他组件的既有等级，然后完成滚动。
这使 INFO 不被宿主过滤；不要将整个 Envoy 的日志等级改为 debug。

EnvoyFilter 名称：{args.envoyfilter_name}，同样记录于 manifest.json 的 gateway_filter_name。
代理 NAMESPACE 匹配将作用范围固定在上述命名空间，即使该命名空间是 Istio 根配置命名空间。
默认名称固定为 llm-token-stats-envoyfilter-wasm，不自动添加摘要；启用态、关闭态和版本更新保持名称一致。
同一命名空间多网关需要独立配置时，通过 --envoyfilter-name 显式指定不同名称，例如 llm-token-stats-envoyfilter-wasm-canary。
同名资源变更选择器会更新原对象；正式与灰度网关应使用互斥的标签。
目标网关先设置 ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false 并完成一次滚动，
以保留 Envoy outbound 下载和 mTLS；此开关影响该代理上的所有 ECDS 远程 Wasm，须核对其他插件。
同时在目标网关 Pod 的 proxy.istio.io/config 注解中合并以下规则，保留既有其他设置；缺少指标时重推命令会拒绝报告加载成功：

```yaml
proxy.istio.io/config: |
  proxyStatsMatcher:
    inclusionRegexps:
      - ".*extension_config_discovery.*"
```

完成注解配置后再设置开关并滚动：

```sh
kubectl --context CONTEXT -n {args.gateway_namespace} set env deployment/目标网关 ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false
kubectl --context CONTEXT -n {args.gateway_namespace} rollout status deployment/目标网关
```

网关 Pod 扩容、重建后自动匹配同一过滤器，但先透传，需要再次运行上述重推命令激活采集，无需重新打包。
重推默认最多 120 秒、每 15 秒重试，不启动常驻控制器，不重启网关；超时非零，保留旧有效配置或透传。
命令只修改 ECDS 订阅 revision，用 resourceVersion 防止覆盖并发变更；ECDS 加载后仍需验证真实 SSE 改写与入库。
启用补丁排除已复现崩溃的 Istio 1.13.x；旧代理继续业务转发、不安装采集。1.14.6 仅为候选评估版本，生产需选择受支持的完整版本组合验收。
关闭态直接使用 Lua，无需 Wasm 下载；启用态有透传默认配置，更新被拒绝时保留旧有效配置。
插件参数采用 google.protobuf.Struct 的 YAML 字段，须与支持有界 Struct 解码的新 Wasm 配套；schema_version 仍为 1。
同名 Pod 重建后实例标识相同，不能用于区分 Pod 生命周期。跨集群查询需结合 cluster_name。
若运行时身份字段缺失、非法或 namespace/pod-name 超过 128 字节，插件停止采集并计数
metering_gateway_identity_unavailable_total，业务继续放行，不回退到固定值或截断名称。
envoyfilter.yaml 与 gateway/disabled/ 内容相同，选择其中一个入口即可。
gateway 目录中全部为最终 YAML，不含待替换字段；不要递归同时 apply disabled 和 enabled。
usage-worker 由 k8s/50-usage-worker.yaml 每天北京时间 01:00 调度；Kubernetes 1.22 使用 UTC 控制面和 cron `0 17 * * *`。
已有数据环境须通过 --collection-start-date 指定真实采集起点，不能把包生成日期当作历史覆盖起点。
初始化 Job 只处理本包的单节点 Kafka / Doris；已有旧事件表会拒绝初始化，请使用隔离命名空间 / 数据卷。
数据库只执行 001_init.sql、002_consumer_coordination.sql、003_usage_summaries.sql，
直接创建最终明细、消费协调及日/月物化视图结构；不提供旧开发库兼容升级。
本包在建库时设置单副本策略，表和物化视图继承该策略。生产直接使用仓库迁移，按目标库及集群的副本策略初始化。
包根目录 migrations/ 提供独立 DDL，按 001_init.sql → 002_consumer_coordination.sql → 003_usage_summaries.sql 顺序执行。
独立脚本的库名已按 --database 渲染，副本分配采用目标库及集群策略，文件摘要包含在 SHA256SUMS 中。
PVC 数据在删除 StatefulSet 后仍保留；本包不自动删除 PVC、既有数据或网关资源。
重新 apply 同一包会保留已完成的 Job；升级迁移时需审查 SQL 并单独安排初始化 Job。
'''


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=Path, default=ROOT / 'dist/package')
    p.add_argument('--namespace', type=dns_name, default='metering')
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
                   help='同时归档 Kafka、Doris、Istio proxyv2 镜像；默认归档 Observer、Consumer、usage-worker')
    p.add_argument('--build-network', default='host', help='Docker 构建网络，默认 host；可指定 default')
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
    for value in (args.kafka_storage, args.doris_fe_storage, args.doris_be_storage):
        if not re.fullmatch(r'[1-9][0-9]*(?:Mi|Gi|Ti)', value):
            p.error('存储容量必须为正整数并以 Mi、Gi 或 Ti 结尾')
    os.umask(0o077)
    try:
        package(args)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        p.exit(1, '打包失败：' + str(error) + '\n')


if __name__ == '__main__':
    main()
