{{- define "pool.sidecars" -}}
{{- if and .Values.auth.enabled (not .Values.auth.host) }}
- name: auth-service
  image: {{ printf "%s:%s" .Values.auth.image.repository .Values.auth.image.tag | quote }}
  imagePullPolicy: {{ .Values.auth.image.pull_policy }}
  resources:
    {{- toYaml .Values.auth.resources | nindent 4 }}
  env:
    - name: PORT
      value: {{ include "pool.authPort" . | quote }}
    {{- with .Values.auth.env }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end }}
{{- range $name := list "observer" "counter-service" }}
{{- $cfg := ternary $.Values.observer $.Values.counter_service (eq $name "observer") }}
- name: {{ $name }}
  image: {{ printf "%s:%s" $cfg.image.repository $cfg.image.tag | quote }}
  imagePullPolicy: {{ $cfg.image.pull_policy }}
  resources:
    {{- toYaml $cfg.resources | nindent 4 }}
  {{- if eq $name "observer" }}
  args:
    - --config
    - /config/observer.json
  ports:
    - name: health
      containerPort: 9091
  livenessProbe:
    httpGet:
      path: /livez
      port: health
  volumeMounts:
    - name: observer-config
      mountPath: /config
      readOnly: true
    - name: llm-token-stats-spool
      mountPath: /var/lib/llm-token-stats/observer
  envFrom:
    - secretRef:
        name: {{ $cfg.lookups_secret | quote }}
        optional: true
  env:
    - name: POD_UID
      valueFrom:
        fieldRef:
          fieldPath: metadata.uid
    - name: LOG_LEVEL
      value: info
    - name: DORIS_DSN
      valueFrom:
        secretKeyRef:
          name: llm-token-stats-common-credentials
          key: DORIS_DSN
    {{- range $key := list "DORIS_FE_URL" "DORIS_DATABASE" }}
    - name: {{ $key }}
      valueFrom:
        configMapKeyRef:
          name: llm-token-stats-common
          key: {{ $key }}
    {{- end }}
    {{- range $key := list "KAFKA_BOOTSTRAP_SERVERS" "KAFKA_TOPIC" }}
    - name: {{ $key }}
      valueFrom:
        configMapKeyRef:
          name: llm-token-stats-common
          key: {{ $key }}
          optional: true
    {{- end }}
  {{- else }}
  env:
    {{- with $.Values.observer.config.service_lookup }}
    {{- if and .uri .credential_env }}
    - name: {{ .credential_env | quote }}
      valueFrom:
        secretKeyRef:
          name: {{ $.Values.observer.lookups_secret | quote }}
          key: {{ .credential_env | quote }}
          optional: true
    {{- end }}
    {{- end }}
    - name: TOKEN_QUOTA_OBSERVER_CONFIG
      valueFrom:
        configMapKeyRef:
          name: {{ $.Release.Name }}-observer
          key: observer.json
    - name: PORT
      value: "8081"
    - name: COUNTER_LISTEN_HOST
      value: "127.0.0.1"
  {{- end }}
    - name: {{ ternary "TOKEN_QUOTA_REDIS_ADDR" "REDIS_ADDR" (eq $name "observer") }}
      valueFrom:
        configMapKeyRef:
          name: llm-token-stats-common
          key: REDIS_ADDR
    - name: REDIS_USERNAME
      valueFrom:
        secretKeyRef:
          name: llm-token-stats-common-credentials
          key: REDIS_USERNAME
          optional: true
    - name: REDIS_PASSWORD
      valueFrom:
        secretKeyRef:
          name: llm-token-stats-common-credentials
          key: REDIS_PASSWORD
{{- end }}
{{- end }}
