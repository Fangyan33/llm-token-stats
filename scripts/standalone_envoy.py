"""Standalone Envoy pool. No Istio control plane or EPP dependencies."""
import hashlib

import standalone_discovery
import standalone_epp as epp
from yaml_block import yaml_block

TYPE = 'type.googleapis.com/'
HTTP = TYPE + 'envoy.extensions.filters.http.'
WASM = HTTP + 'wasm.v3.Wasm'
LUA = HTTP + 'lua.v3.Lua'
CONFIG = '/etc/llm-gateway'
COUNTER = 'counter-service'
MODELS = 'models'
ENTRY_PORT = 8080


def pool_settings(args):
    if args.gateway_label or args.rate_limiter_namespace or args.rate_limiter_legacy_source_names:
        raise ValueError('独立模式请用 --model-label 选择模型，Redis 与网关使用同一命名空间')
    name = 'llm-token-stats-pool-' + (args.pool_name or 'default')
    if len(name) > 50 or not 1 <= args.model_port <= 65535 or args.replicas < 1:
        raise ValueError('池名最多 29 字符，端口范围 1–65535，副本数必须为正数')
    identity = (args.service_id, args.provider_id, args.provider_name)
    if any(identity) and any(not v.strip() or len(v.encode()) > size
                             for v, size in zip(identity, (128, 128, 512))):
        raise ValueError('原生清单的 --service-id、--provider-id、--provider-name 应同时设置，分别最多 128、128、512 字节')
    pairs = args.model_label or [('inference-pool', args.pool_name or 'default')]
    labels = dict(pairs)
    if len(labels) != len(pairs) or any(not value for value in labels.values()):
        raise ValueError('模型标签必须非空且不能有重复键')
    if set(labels.items()) <= {('app', name + '-spool')}:
        raise ValueError('模型选择器不能选中网关自身')
    return name, labels


def address(host, port):
    return {'socket_address': {'address': host, 'port_value': port}}


def cluster(name, host, port, **options):
    return {'name': name, 'connect_timeout': '2s', 'type': 'STATIC',
            'load_assignment': {'cluster_name': name, 'endpoints': [
                {'lb_endpoints': [{'endpoint': {'address': address(host, port)}}]}]}, **options}


def extension(name, root, filename, config, identity):
    # Each plugin has its own file subscription so that one broken VM cannot
    # prevent the other from loading. Default Lua is available before warming.
    vm = {'vm_id': name, 'runtime': 'envoy.wasm.runtime.v8',
          'nack_on_code_cache_miss': True,
          'configuration': {'@type': TYPE + 'google.protobuf.Struct', 'value': identity},
          'code': {'local': {'filename': '/opt/wasm/' + filename}},
          'environment_variables': {'host_env_keys': ['LOG_LEVEL']}}
    if name == 'gateway-observer':
        vm['environment_variables']['host_env_keys'].extend(['GATEWAY_POD_NAMESPACE', 'GATEWAY_POD_NAME'])
    resource = {'@type': TYPE + 'envoy.config.core.v3.TypedExtensionConfig', 'name': name,
                'typed_config': {'@type': WASM, 'config': {
                    'name': name, 'root_id': root, 'fail_open': True,
                    'vm_config': vm, 'configuration': config}}}
    discovery = {'config_source': {'resource_api_version': 'V3',
                                   'path_config_source': {'path': f'{CONFIG}/{name}.yaml'}},
                 'apply_default_config_without_warming': True, 'type_urls': [WASM, LUA],
                 'default_config': {'@type': LUA, 'default_source_code': {
                     'inline_string': 'function envoy_on_request(handle) end'}}}
    return ({'name': name, 'config_discovery': discovery},
            yaml_block({'version_info': '1', 'resources': [resource]}))


def auth_port(args):
    if args.auth_port is None:
        return 8080 if args.auth_host else 8082
    if not 1 <= args.auth_port <= 65535:
        raise ValueError('认证服务端口必须为 1..65535')
    if not args.auth_host and args.auth_port in (8080, 8081, 9090, 9091, 9901, 19002):
        raise ValueError('认证服务端口与 Pod 内已有端口冲突')
    return args.auth_port


def envoy_files(args, name, observer):
    limiter = {key: observer[key] for key in ('accepted_request_hosts', 'api_key_header', 'user_id_header')}
    limiter.update(
        rejection_observer_cluster=observer['observer_cluster'] if observer['enabled'] else '',
        token_quota={'enabled': True, 'cluster': COUNTER, 'timeout_ms': 5000},
        distributed_limit={'enabled': True, 'backend': 'counter_service', 'counter_service': {
            'cluster': COUNTER, 'timeout_ms': 5000, 'lease_ttl_ms': 30000,
            'acquire_path': '/acquire', 'release_path': '/release', 'renew_path': '/renew'}},
        error_response={'status_code': 429, 'message': 'Concurrent request limit exceeded'})
    # Quotas are keyed by the entry Service, independent of model membership.
    identity = {'service_name': f'{args.namespace}/{name}', 'service_port': ENTRY_PORT,
                'service_id': args.service_id, 'provider_id': args.provider_id, 'provider_name': args.provider_name}
    filters, files = [], {}
    for plugin, root, filename, config in (
            ('rate-limiter-wasm', 'rate-limiter-root', 'rate-limiter-plugin.wasm',
             {'@type': TYPE + 'google.protobuf.StringValue', 'value': yaml_block(limiter)}),
            ('gateway-observer', 'gateway-observer', 'gateway-observer-v1.wasm',
             {'@type': TYPE + 'google.protobuf.Struct', 'value': observer})):
        item, content = extension(plugin, root, filename, config, identity)
        filters.append(item)
        files[plugin + '.yaml'] = content
    filters.append({'name': 'envoy.filters.http.router', 'typed_config': {'@type': HTTP + 'router.v3.Router'}})
    clusters = [
        {'name': MODELS, 'connect_timeout': '2s', 'type': 'EDS', 'lb_policy': 'LEAST_REQUEST',
         'eds_cluster_config': {'eds_config': {'resource_api_version': 'V3',
                                               'path_config_source': {'path': '/eds/models.yaml'}}}},
        cluster(observer['observer_cluster'], '127.0.0.1', 9090, http2_protocol_options={}),
        cluster(COUNTER, '127.0.0.1', 8081)]
    if args.auth_host or args.enable_auth:
        host, port = args.auth_host or '127.0.0.1', auth_port(args)
        auth = {key: observer[key] for key in ('api_key_header', 'user_id_header')}
        auth.update(rejection_observer_cluster=limiter['rejection_observer_cluster'],
                    enabled=True, auth_service_cluster='auth-service', timeout_ms=100,
                    authority=f'{host}:{port}')
        item, files['auth-wasm.yaml'] = extension(
            'auth-wasm', 'auth-root', 'auth-plugin.wasm',
            {'@type': TYPE + 'google.protobuf.Struct', 'value': auth}, identity)
        filters.insert(0, item)
        options = dict(type='STRICT_DNS', dns_lookup_family='V4_ONLY') if args.auth_host else {}
        clusters.append(cluster('auth-service', host, port, **options))
    route = {'name': 'inference', 'match': {'prefix': '/'},
             'route': {'cluster': MODELS, 'timeout': '0s'}}
    hcm = {'@type': TYPE + 'envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager',
           'stat_prefix': 'gateway', 'http_filters': filters, 'stream_idle_timeout': '1800s',
           'route_config': {'name': 'pool', 'virtual_hosts': [
               {'name': 'inference', 'domains': ['*'], 'routes': [route]}]}}
    listener = {'name': 'gateway', 'address': address('0.0.0.0', 8080),
                'filter_chains': [{'filters': [{'name': 'envoy.filters.network.http_connection_manager',
                                                'typed_config': hcm}]}]}
    listeners = [listener]
    if args.enable_epp:
        enable_epp(listeners, clusters, filters, args, name)
    files['envoy.yaml'] = yaml_block({'admin': {'address': address('127.0.0.1', 9901)},
                                       'static_resources': {'listeners': listeners, 'clusters': clusters}})
    return files


def resources(args, images, workload, config, labels):
    from observer_storage import configure
    name, _ = pool_settings(args)
    ns = args.namespace

    def obj(kind, suffix='', namespace=ns, **fields):
        return {'apiVersion': 'v1', 'kind': kind, 'metadata': {
            'name': name + suffix, 'namespace': namespace}, **fields}

    entry = obj('Service', spec={'ports': [{'name': 'http', 'port': ENTRY_PORT, 'targetPort': 8080}]})
    workload['metadata']['name'] = name
    spec = workload['spec']
    spec.update(replicas=args.replicas, podManagementPolicy='Parallel')
    template = spec['template']
    pod = template['spec']
    obs = pod['containers'][0]
    # SQLite survives container restarts only for the lifetime of this pool Pod.
    headless = configure(workload, entry, size=None)
    obs.pop('readinessProbe')
    obs['ports'] = [p for p in obs['ports'] if p['name'] == 'health']
    pod.update(automountServiceAccountToken=False, terminationGracePeriodSeconds=90)
    pod['volumes'].append({'name': 'gateway', 'configMap': {'name': name}})
    envoy = {'name': 'envoy', 'image': images['gateway'], 'imagePullPolicy': 'IfNotPresent',
             'command': ['/usr/local/bin/envoy'],
             'args': ['-c', CONFIG + '/envoy.yaml', '--concurrency', '2', '--config-yaml',
                      yaml_block({'node': {'id': '$(GATEWAY_POD_NAME)', 'cluster': name, 'metadata': {
                          'NAME': '$(GATEWAY_POD_NAME)', 'NAMESPACE': '$(GATEWAY_POD_NAMESPACE)'}}})],
             'env': [{'name': key, 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.' + field}}}
                     for key, field in [('GATEWAY_POD_NAME', 'name'), ('GATEWAY_POD_NAMESPACE', 'namespace')]]
                    + [{'name': 'LOG_LEVEL', 'value': 'info'}],
             'ports': [{'name': 'http', 'containerPort': 8080}],
             'readinessProbe': {'tcpSocket': {'port': 8080}, 'periodSeconds': 2},
             'volumeMounts': [{'name': 'gateway', 'mountPath': CONFIG, 'readOnly': True}]}
    counter = {'name': COUNTER, 'image': images[COUNTER], 'imagePullPolicy': 'IfNotPresent',
               'env': [{'name': 'METERING_SERVICE_LOOKUP_TOKEN', 'valueFrom': {'secretKeyRef': {
                           'name': 'llm-token-stats-observer-lookups', 'key': 'METERING_SERVICE_LOOKUP_TOKEN', 'optional': True}}},
                       {'name': 'TOKEN_QUOTA_OBSERVER_CONFIG', 'valueFrom': {'configMapKeyRef': {
                           'name': 'llm-token-stats-observer', 'key': 'observer.json'}}},
                       {'name': 'PORT', 'value': '8081'},
                       {'name': 'COUNTER_LISTEN_HOST', 'value': '127.0.0.1'},
                       {'name': 'REDIS_ADDR', 'value': 'rate-limiter-redis:6379'},
                       {'name': 'REDIS_PASSWORD', 'valueFrom': {'secretKeyRef': {
                           'name': 'rate-limiter-redis-secret', 'key': 'redis-password', 'optional': True}}}]}
    pod['containers'] = [envoy, obs, counter]
    if args.enable_auth and not args.auth_host:
        pod['containers'].append({'name': 'auth-service', 'image': images['auth-simulator'],
                                  'imagePullPolicy': 'IfNotPresent',
                                  'env': [{'name': 'PORT', 'value': str(auth_port(args))}]})
    files = envoy_files(args, name, config)
    discovery, *access = standalone_discovery.configure(args, name, labels, pod, images['gateway'])
    items = [discovery, obj('ConfigMap', data=files), entry, headless, workload, *access]
    template['metadata'].setdefault('annotations', {})['checksum/envoy'] = hashlib.sha256(
        files['envoy.yaml'].encode()).hexdigest()
    if args.enable_epp:
        items.extend(epp.resources(args, name, labels, images))
    return items


def enable_epp(listeners, clusters, filters, args, name):
    def lua(code):
        return {'name': 'envoy.filters.http.lua', 'typed_config': {
            '@type': LUA, 'default_source_code': {'inline_string': code}}}

    # Lua body() buffers only known-size requests within this budget. Larger
    # and chunked requests stay streaming on the original pool route.
    listeners[0]['per_connection_buffer_limit_bytes'] = epp.PICK_LIMIT
    pick = epp.PICK.replace('MAX_BYTES', str(epp.PICK_LIMIT))
    filters.insert(-1, lua(pick))
    clusters.append(cluster('epp-pick', '127.0.0.1', epp.PICK_PORT))
    domain = f'{name}-epp.{args.namespace}.svc.cluster.local.'
    clusters.append(cluster(
        'epp', domain, epp.GRPC, type='STRICT_DNS', dns_lookup_family='V4_ONLY',
        http2_protocol_options={}, connect_timeout='0.25s',
        common_lb_config={'healthy_panic_threshold': {'value': 0}},
        health_checks=[{'timeout': '1s', 'interval': '2s', 'no_traffic_interval': '2s',
                        'healthy_threshold': 1, 'unhealthy_threshold': 1,
                        'grpc_health_check': {'service_name': 'readiness'}}]))
    endpoint = clusters[-1]['load_assignment']['endpoints'][0]['lb_endpoints'][0]['endpoint']
    endpoint['health_check_config'] = {'port_value': epp.HEALTH}
    processor = {'name': 'envoy.filters.http.ext_proc', 'typed_config': {
        '@type': HTTP + 'ext_proc.v3.ExternalProcessor',
        'grpc_service': {'envoy_grpc': {'cluster_name': 'epp'}, 'timeout': '2s'},
        'message_timeout': '1s', 'failure_mode_allow': True,
        'processing_mode': {f'{direction}_{part}_mode': mode
                            for direction in ('request', 'response')
                            for part, mode in [('header', 'SEND'), ('body', 'FULL_DUPLEX_STREAMED'),
                                               ('trailer', 'SEND')]}}}
    hcm = {'@type': TYPE + 'envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager',
           'stat_prefix': 'picker', 'http_filters': [processor, lua(epp.REPLY), filters[-1]],
           'route_config': {'name': 'picker', 'virtual_hosts': [{
               'name': 'local', 'domains': ['scheduler'],
               'routes': [{'match': {'prefix': '/'}, 'direct_response': {'status': 503}}]}]}}
    listeners.append({'name': 'picker', 'address': address('127.0.0.1', epp.PICK_PORT),
                      'per_connection_buffer_limit_bytes': epp.PICK_LIMIT,
                      'filter_chains': [{'filters': [{'name': 'envoy.filters.network.http_connection_manager',
                                                      'typed_config': hcm}]}]})
