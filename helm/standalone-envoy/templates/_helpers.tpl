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

{{- define "pool.authPort" -}}
{{- $port := int (default (ternary 8080 8082 (ne .Values.auth.host "")) .Values.auth.port) -}}
{{- if and (not .Values.auth.host) (has $port (list 8080 8081 9090 9091 9901 19002)) -}}
{{- fail "auth.port 与 Pod 内已有端口冲突" -}}
{{- end -}}
{{- $port -}}
{{- end -}}

{{- define "pool.identityHeaders" -}}
user_id_header: {{ .Values.observer.user_id_header | mustToJson }}
api_key_header: {{ .Values.observer.api_key_header | mustToJson }}
{{- end -}}

{{- define "pool.sessionAffinityEnabled" -}}
{{- if and (eq .Values.routing.strategy "weighted") (hasKey .Values.routing.weights "session_affinity") -}}
true
{{- end -}}
{{- end -}}

{{- define "pool.validateSessionAffinity" -}}
{{- if include "pool.sessionAffinityEnabled" . -}}
  {{- $s := .Values.routing.session_affinity | default dict -}}
  {{- $header := default "x-session-id" $s.header -}}
  {{- $reserved := concat .Values.observer.api_key_header .Values.observer.user_id_header .Values.observer.logical_request_id_headers .Values.observer.extra_request_headers -}}
  {{- range $name := $reserved -}}
    {{- if eq (lower $name) $header }}{{ fail "routing.session_affinity.header 必须是独立的非凭据、非身份或采集请求头" }}{{ end -}}
  {{- end -}}
  {{- range $prefix := list "x-envoy-" "x-gateway-" "x-llm-d-" "x-prefiller-" "x-kv-cache-" "x-auth-" -}}
    {{- if hasPrefix $prefix $header }}{{ fail "routing.session_affinity.header 不能使用保留的请求头前缀" }}{{ end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
