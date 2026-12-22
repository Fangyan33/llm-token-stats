"""Render a gateway workload EnvoyFilter; disabled unless --enable is explicit."""
import argparse
import hashlib
import json
import re
from pathlib import Path
from validate_collection_contracts import load, validate_config
from wasm_artifact import remote_source
from yaml_block import scalar, yaml_block
from gateway_workload import DEFAULT_FILTER_NAME, filter_name, label, selector

ROOT = Path(__file__).resolve().parents[1]
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--auth', action='store_true', help='渲染独立的 Istio 认证过滤器，需要指定认证 Wasm 的下载地址和集群')
p.add_argument('--gateway-label', type=label, action='append', help='网关标签 KEY=VALUE，可重复；默认 istio=ingressgateway')
p.add_argument('--gateway-namespace', default='istio-system')
p.add_argument('--envoyfilter-name', type=filter_name,
               help='EnvoyFilter 名称；同一命名空间多网关独立配置时须显式使用不同名称')
p.add_argument('--config', type=Path)
p.add_argument('--enable', action='store_true')
p.add_argument('--omit-proxy-match', action='store_true', help='省略补丁的 match.proxy 条件')
p.add_argument('--wasm-file', type=Path)
p.add_argument('--wasm-url')
p.add_argument('--wasm-cluster')
p.add_argument('--output', type=Path, required=True)
args = p.parse_args()
if args.auth:
    if not args.wasm_url or not args.wasm_cluster:
        p.error('--auth requires --wasm-url and --wasm-cluster')
    args.envoyfilter_name = args.envoyfilter_name or 'llm-token-stats-auth-wasm'
    args.config = args.config or ROOT/'configs/auth-istio.example.json'
    args.wasm_file = args.wasm_file or ROOT/'dist/auth-plugin.wasm'
else:
    args.envoyfilter_name = args.envoyfilter_name or DEFAULT_FILTER_NAME
    args.config = args.config or ROOT/'configs/gateway-observer.example.json'
    args.wasm_file = args.wasm_file or ROOT/'dist/gateway-observer-v1.wasm'
    args.wasm_url = args.wasm_url or 'http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm'
    args.wasm_cluster = args.wasm_cluster or 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local'
if not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', args.gateway_namespace):
    p.error('--gateway-namespace must be a Kubernetes DNS label')
try:
    labels = selector(args.gateway_label)
except ValueError as exc:
    p.error(str(exc))
try:
    remote = remote_source(args.wasm_file, args.wasm_url, args.wasm_cluster)
except ValueError as exc:
    p.error(str(exc))
config = load(args.config)
config['enabled'] = args.enable
if args.auth:
    config['istio'] = True
    if not config.get('auth_service_cluster') or not config.get('api_key_header'):
        p.error('auth_service_cluster and api_key_header are required')
else:
    validate_config(config, release=True)
plugin_yaml = yaml_block(config)
if len(plugin_yaml.encode('utf-8')) > 65536:
    p.error('rendered plugin YAML exceeds 64 KiB')
text = (ROOT/'deploy/gateway/envoyfilter.yaml').read_text()
if args.auth:
    text = text.replace('priority: 0', 'priority: -10').replace('gateway-observer', 'auth-wasm').replace('root_id: auth-wasm', 'root_id: auth-root')
    text = text.replace('鉴权必须位于本过滤器之前', '本过滤器必须位于采集之前')
proxy_match = ''
if not args.omit_proxy_match:
    proxy = {'metadata': {'NAMESPACE': args.gateway_namespace}}
    if args.enable:
        proxy['proxyVersion'] = r'^1\.(1[4-9]|[2-9][0-9])\.'
    proxy_match = yaml_block({'proxy': proxy}, indent=8)
text = text.replace('REPLACE_PROXY_MATCH\n', proxy_match)
text = text.replace('REPLACE_ENVOYFILTER_NAME', args.envoyfilter_name)
# 旧 Envoy 的 ECDS 订阅持有监听器上下文；配置变化必须使用独立订阅，避免复用失效上下文。
ecds_key = json.dumps([args.envoyfilter_name, args.gateway_namespace, config, remote], sort_keys=True)
ecds_name = 'llm-token-stats-ecds-' + hashlib.sha256(ecds_key.encode()).hexdigest()[:16]
text = text.replace('REPLACE_ECDS_NAME', ecds_name if args.enable else args.envoyfilter_name)
text = text.replace('REPLACE_WASM_URL', scalar(remote['http_uri']['uri']))
text = text.replace('REPLACE_WASM_CLUSTER', scalar(remote['http_uri']['cluster']))
text = text.replace('REPLACE_WASM_SHA256', scalar(remote['sha256']))
text = text.replace('REPLACE_GATEWAY_LABELS', '\n'.join('      ' + line for line in yaml_block(labels).splitlines()))
text = text.replace('REPLACE_GATEWAY_NAMESPACE', scalar(args.gateway_namespace))
text = text.replace('REPLACE_PLUGIN_YAML', '\n'.join('                  ' + line for line in plugin_yaml.splitlines()))
if not args.enable:
    start = text.index('    - applyTo: EXTENSION_CONFIG')
    end = text.index('    - applyTo: HTTP_FILTER')
    text = text[:start] + text[end:]
    text = text[:text.index('          config_discovery:')] + '''          typed_config:
            '@type': type.googleapis.com/envoy.extensions.filters.http.lua.v3.Lua
            inline_code: |
              function envoy_on_request(handle)
              end
'''
text = text.replace('# 模板需经 render_gateway_filter.py 渲染；默认关闭时直接使用 Lua 透传。',
                    '# 已渲染，可直接 kubectl apply；关闭态不依赖 Wasm 加载。')
args.output.parent.mkdir(parents=True, exist_ok=True)
args.output.write_text(text)
print(f'Rendered {args.output}; name={args.envoyfilter_name}; enabled={args.enable}; namespace={args.gateway_namespace}; labels={labels}.')
