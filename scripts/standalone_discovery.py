"""File EDS for the standalone pool."""
import hashlib
import os
import subprocess
from pathlib import Path

from yaml_block import yaml_block


def build(directory, arch='amd64'):
    subprocess.run(['go', 'build', '-trimpath', '-o', str(Path(directory) / 'discovery'), './cmd/discovery'],
                   env=dict(os.environ, GOOS='linux', GOARCH=arch, CGO_ENABLED='0'), check=True)


def configure(args, name, labels, pod, image):
    ns, models = args.namespace, args.model_namespace or args.namespace
    account = name + '-discovery'
    cm = name + '-upstreams'
    members = {'pods': [{'namespace': models, 'selector': labels, 'port': args.model_port}], 'external': []}
    resources = [{'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': cm, 'namespace': ns},
                  'data': {'upstreams.yaml': yaml_block(members)}},
                 {'apiVersion': 'v1', 'kind': 'ServiceAccount', 'metadata': {'name': account, 'namespace': ns},
                  'automountServiceAccountToken': False}]
    group = 'rbac.authorization.k8s.io'
    for target, kind in [(ns, 'configmaps'), (models, 'pods')]:
        role = name + ('-members' if kind == 'configmaps' else '-models')
        if target != ns:
            role += '-' + hashlib.sha256(ns.encode()).hexdigest()[:6]
        rule = {'apiGroups': [''], 'resources': [kind], 'verbs': ['list', 'watch']}
        if kind == 'configmaps':
            rule['resourceNames'] = [cm]
        meta = {'name': role, 'namespace': target}
        resources.extend([
            {'apiVersion': group + '/v1', 'kind': 'Role', 'metadata': meta, 'rules': [rule]},
            {'apiVersion': group + '/v1', 'kind': 'RoleBinding', 'metadata': meta,
             'roleRef': {'apiGroup': group, 'kind': 'Role', 'name': role},
             'subjects': [{'kind': 'ServiceAccount', 'name': account, 'namespace': ns}]}])
    mount_discovery(pod, image, ns, models, name)
    return resources


def mount_discovery(pod, image, ns, models, name, picker=False):
    cm = name + '-upstreams'
    pod.update(serviceAccountName=name + '-discovery', automountServiceAccountToken=False,
               securityContext={'fsGroup': 65532})
    pod['volumes'].extend([{'name': 'eds', 'emptyDir': {}}, {'name': 'discovery-api', 'projected': {'sources': [
        {'serviceAccountToken': {'path': 'token', 'expirationSeconds': 3600}},
        {'configMap': {'name': 'kube-root-ca.crt', 'items': [{'key': 'ca.crt', 'path': 'ca.crt'}]}}]}}])
    mount = {'name': 'eds', 'mountPath': '/eds'}
    pod['containers'][0]['volumeMounts'].append(dict(mount, readOnly=True))
    base = {'image': image, 'imagePullPolicy': 'IfNotPresent', 'command': ['/usr/local/bin/discovery'],
            'securityContext': {'runAsUser': 65532, 'allowPrivilegeEscalation': False}}
    pod['initContainers'] = [dict(base, name='init-eds', args=['init'], volumeMounts=[mount])]
    pod['containers'].append(dict(base, name='discovery', env=[
        {'name': 'NAMESPACE', 'value': ns}, {'name': 'MODEL_NAMESPACE', 'value': models},
        {'name': 'CONFIG_MAP', 'value': cm}, {'name': 'POD_IP', 'valueFrom': {'fieldRef': {'fieldPath': 'status.podIP'}}}],
        volumeMounts=[mount, {'name': 'discovery-api', 'readOnly': True,
                              'mountPath': '/var/run/secrets/kubernetes.io/serviceaccount'}]))
    if picker:
        for container in (pod['initContainers'][0], pod['containers'][-1]):
            container.setdefault('env', []).append({'name': 'PICKER', 'value': 'true'})
