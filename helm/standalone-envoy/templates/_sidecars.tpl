{{- define "pool.sidecars" -}}
{{- $redis := .Values.redis -}}
{{- $addr := printf "%s:%d" $redis.host (int $redis.port) -}}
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
    - secretRef:
        name: {{ $cfg.doris_secret | quote }}
  env:
    - name: POD_UID
      valueFrom:
        fieldRef:
          fieldPath: metadata.uid
    - name: LOG_LEVEL
      value: info
    - name: TOKEN_QUOTA_REDIS_ADDR
      value: {{ $addr | quote }}
  {{- else }}
  env:
    - name: PORT
      value: "8081"
    - name: COUNTER_LISTEN_HOST
      value: "127.0.0.1"
    - name: REDIS_ADDR
      value: {{ $addr | quote }}
  {{- end }}
    - name: REDIS_PASSWORD
      valueFrom:
        secretKeyRef:
          name: {{ $redis.password_secret | quote }}
          key: {{ $redis.password_key | quote }}
          optional: true
{{- end }}
{{- end }}
