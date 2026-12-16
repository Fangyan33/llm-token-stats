{{- define "pool.selector" -}}
{{- $selector := default (dict "sfe-inference-pool" .Release.Name) .Values.upstream.selector -}}
{{- range $component := list "envoy" "epp" -}}
  {{- $labels := dict "app.kubernetes.io/instance" $.Release.Name "app.kubernetes.io/component" $component -}}
  {{- $matches := true -}}
  {{- range $k, $v := $selector -}}
    {{- if or (not (hasKey $labels $k)) (ne (get $labels $k) $v) }}{{ $matches = false }}{{ end -}}
  {{- end -}}
  {{- if $matches }}{{ fail "upstream.selector 不能选中推理池自身组件" }}{{ end -}}
{{- end -}}
{{- toYaml $selector -}}
{{- end -}}

{{- define "pool.host" -}}
{{- if contains "." .host -}}
{{ .host | quote }}
{{- else -}}
{{ printf "%s.%s.svc.cluster.local." .host .namespace | quote }}
{{- end -}}
{{- end -}}
