"""Render the Observer's per-replica spool volume."""
from copy import deepcopy

CLAIM = 'llm-token-stats-spool'
DIRECTORY = '/var/lib/llm-token-stats/observer'


def configure(workload, service, size, storage_class=None):
    name = workload['metadata']['name']
    labels = {'app': name + '-spool'}
    workload['kind'] = 'StatefulSet'
    spec = workload['spec']
    spec.update(serviceName=name + '-headless', selector={'matchLabels': labels})
    pod = spec['template']['spec']
    if size is None:
        pod.setdefault('volumes', []).append({'name': CLAIM, 'emptyDir': {}})
    else:
        claim = {'accessModes': ['ReadWriteOnce'], 'resources': {'requests': {'storage': size}}}
        if storage_class is not None:
            claim['storageClassName'] = storage_class
        spec['volumeClaimTemplates'] = [{'metadata': {'name': CLAIM}, 'spec': claim}]
    template = spec['template']
    template['metadata']['labels'].update(labels)
    template['spec'].setdefault('securityContext', {})['fsGroup'] = 65532
    template['spec']['containers'][0].setdefault('volumeMounts', []).append({'name': CLAIM, 'mountPath': DIRECTORY})
    service['spec']['selector'] = labels
    headless = deepcopy(service)
    headless['metadata']['name'] = spec['serviceName']
    headless['spec']['clusterIP'] = 'None'
    return headless
