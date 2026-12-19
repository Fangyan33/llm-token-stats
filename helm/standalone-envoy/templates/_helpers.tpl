{{- define "pool.validateSelectors" -}}
{{- range $index, $pod := .Values.upstream.members.pods -}}
{{- with $selector := $pod.selector -}}
{{- range $component := list "envoy" "epp" -}}
  {{- $labels := dict "app.kubernetes.io/instance" $.Release.Name "app.kubernetes.io/component" $component -}}
  {{- $matches := true -}}
  {{- range $k, $v := $selector -}}
    {{- if or (not (hasKey $labels $k)) (ne (get $labels $k) $v) }}{{ $matches = false }}{{ end -}}
  {{- end -}}
  {{- if $matches }}{{ fail (printf "upstream.members.pods[%d].selector 不能选中推理池自身组件" $index) }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "pool.epp" -}}
{{- if or .Values.routing.priority_queue.enabled (has .Values.routing.strategy (list "running_requests" "kv_cache" "context_length" "weighted")) -}}true{{- end -}}
{{- end -}}

{{- define "pool.authPort" -}}
{{- $port := int (default (ternary 8080 8082 (ne .Values.auth.host "")) .Values.auth.port) -}}
{{- if and (not .Values.auth.host) (has $port (list 8080 8081 9090 9091 9901 19002)) -}}
{{- fail "auth.port 与 Pod 内已有端口冲突" -}}
{{- end -}}
{{- $port -}}
{{- end -}}
