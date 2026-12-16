"""Pool-local llm-d-router with native Kubernetes Pod discovery."""
import hashlib

from yaml_block import yaml_block

IMAGE = 'ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.1.0'
GRPC = 9002
HEALTH = 9003
SHARED_ACCOUNT = 'sfe-inference-epp'


def pod_access(namespace, models, account, role, binding):
    group = 'rbac.authorization.k8s.io'
    return [
        {'apiVersion': 'v1', 'kind': 'ServiceAccount',
         'metadata': {'name': account, 'namespace': namespace}},
        {'apiVersion': group + '/v1', 'kind': 'Role',
         'metadata': {'name': role, 'namespace': models},
         'rules': [{'apiGroups': [''], 'resources': ['pods'], 'verbs': ['get', 'list', 'watch']}]},
        {'apiVersion': group + '/v1', 'kind': 'RoleBinding',
         'metadata': {'name': binding, 'namespace': models},
         'subjects': [{'kind': 'ServiceAccount', 'name': account, 'namespace': namespace}],
         'roleRef': {'apiGroup': group, 'kind': 'Role', 'name': role}},
    ]


def shared_rbac(namespace):
    return pod_access(namespace, namespace, SHARED_ACCOUNT, SHARED_ACCOUNT, 'sfe-inference-ep')


def resources(args, pool, selector, image):
    namespace = args.namespace
    models = args.model_namespace or namespace
    name = pool + '-epp'
    labels = {'app': name}
    if models == namespace and set(selector.items()) <= set(labels.items()):
        raise ValueError('模型选择器不能选中 EPP 自身')
    # Cross-namespace pools keep dedicated identities to avoid sharing access to other namespaces.
    account = SHARED_ACCOUNT
    access = []
    if models != namespace:
        account = name
        role = name + '-' + hashlib.sha256(namespace.encode()).hexdigest()[:8]
        access = pod_access(namespace, models, account, role, role)

    def obj(kind, **fields):
        return {'apiVersion': 'v1', 'kind': kind,
                'metadata': {'name': name, 'namespace': namespace}, **fields}

    flags = [
        '--endpoint-selector=' + ','.join(f'{k}={v}' for k, v in sorted(selector.items())),
        f'--endpoint-target-ports={args.model_port}', '--pool-namespace=' + models,
        '--config-file=/config/plugins.yaml', f'--grpc-port={GRPC}', f'--grpc-health-port={HEALTH}',
        '--secure-serving=false', '--enable-pprof=false', '--metrics-endpoint-auth=false', '--tracing=false',
    ]
    config = yaml_block(plugins())
    container = {
        'name': 'epp', 'image': image, 'imagePullPolicy': 'IfNotPresent', 'args': flags,
        'ports': [{'name': 'grpc', 'containerPort': GRPC}, {'name': 'health', 'containerPort': HEALTH}],
        'env': [{'name': key, 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.' + field}}}
                for key, field in [('POD_NAME', 'name'), ('NAMESPACE', 'namespace')]],
        'volumeMounts': [{'name': 'plugins', 'mountPath': '/config', 'readOnly': True}],
        # Kubernetes 1.22 has no gRPC probe. Envoy checks the gRPC health service.
        'readinessProbe': {'tcpSocket': {'port': 'grpc'}, 'periodSeconds': 2},
    }
    template = {'metadata': {'labels': labels, 'annotations': {
        'sidecar.istio.io/inject': 'false',
        'checksum/config': hashlib.sha256(config.encode()).hexdigest()}},
        'spec': {'serviceAccountName': account, 'containers': [container],
                 'volumes': [{'name': 'plugins', 'configMap': {'name': name}}]}}
    deployment = obj('Deployment', spec={
        'replicas': 1, 'strategy': {'type': 'Recreate'},
        'selector': {'matchLabels': labels}, 'template': template})
    deployment['apiVersion'] = 'apps/v1'
    return access + [
        obj('ConfigMap', data={'plugins.yaml': config}),
        obj('Service', spec={'selector': labels, 'ports': [
            {'name': 'grpc', 'port': GRPC, 'targetPort': GRPC},
            {'name': 'health', 'port': HEALTH, 'targetPort': HEALTH}]}),
        deployment,
    ]


def plugins():
    scores = [('context-length-aware', 8), ('running-requests-size-scorer', 4),
              ('queue-scorer', 2), ('kv-cache-utilization-scorer', 1)]
    configured = [{'type': name} for name, _ in scores]
    configured[0]['parameters'] = {'label': 'llm-d.ai/context-length-range', 'enableFiltering': True}
    configured.extend([
        {'type': 'metrics-data-source', 'parameters': {'scheme': 'http', 'path': '/metrics'}},
        {'type': 'core-metrics-extractor'}, {'type': 'max-score-picker'}])
    profile = [{'pluginRef': name, 'weight': weight} for name, weight in scores]
    profile.append({'pluginRef': 'max-score-picker'})
    return {'apiVersion': 'llm-d.ai/v1', 'kind': 'EndpointPickerConfig', 'plugins': configured,
            'schedulingProfiles': [{'name': 'default', 'plugins': profile}]}


# Never hand the only copy of the request or an in-flight SSE stream to a
# FULL_DUPLEX_STREAMED processor. The local subrequest has no model route.
PICK_LIMIT = 8 * 1024 * 1024
PICK_PORT = 19002
PICK = """
function envoy_on_request(h)
  local headers = h:headers()
  local remove = {}
  for key, _ in pairs(headers) do
    if key:match("^x%-gateway%-") or key:match("^x%-llm%-d%-") or
       key:match("^x%-prefiller%-") or key:match("^x%-kv%-cache%-") or
       key == "x-data-parallel-host-port" or key == "x-encoder-hosts-ports" or
       key == "x-inference-tier" or key == "x-envoy-original-dst-host" then
      table.insert(remove, key)
    end
  end
  for _, key in ipairs(remove) do headers:remove(key) end
  local path = (headers:get(":path") or ""):match("^[^?]+")
  local size = tonumber(headers:get("content-length"))
  if headers:get(":method") ~= "POST" or not size or size <= 0 or size > MAX_BYTES
     or headers:get("content-encoding") or
     (path ~= "/v1/chat/completions" and path ~= "/v1/completions" and
      path ~= "/v1/embeddings" and path ~= "/v1/responses") then return end
  local body = h:body()
  if not body or body:length() ~= size then return end
  local result = h:httpCall("epp-pick", {
    [":method"]="POST", [":path"]=path, [":authority"]="scheduler",
    ["content-type"]="application/json"
  }, body:getBytes(0, size), 2000)
  if result and result[":status"] == "204" then
    local target = result["x-gateway-destination-endpoint"]
    if target and target:match("^%d+%.%d+%.%d+%.%d+:MODEL_PORT$") then
      h:setUpstreamOverrideHost(target, false)
    end
  end
end
"""

# Terminate the internal request even if EPP did not return a destination.
# The direct_response below is a second guard against accidental forwarding.
REPLY = """
function envoy_on_request(h)
  local key = "x-gateway-destination-endpoint"
  h:respond({[":status"]="204", [key]=h:headers():get(key)})
end
"""
