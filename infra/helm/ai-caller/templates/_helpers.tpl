{{/*
Expand the name of the chart.
*/}}
{{- define "ai-caller.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Full name helper
*/}}
{{- define "ai-caller.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "ai-caller.labels" -}}
helm.sh/chart: {{ include "ai-caller.name" . }}-{{ .Chart.Version }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "ai-caller.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ai-caller.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Image reference helper
*/}}
{{- define "ai-caller.image" -}}
{{- $registry := .global.imageRegistry -}}
{{- $repo := .image.repository -}}
{{- $tag := .image.tag | default .global.imageTag -}}
{{- printf "%s/%s:%s" $registry $repo $tag -}}
{{- end }}

{{/*
Common environment variables injected into every service pod
*/}}
{{- define "ai-caller.commonEnv" -}}
- name: KAFKA_BOOTSTRAP_SERVERS
  value: {{ .Values.global.kafkaBootstrapServers | quote }}
- name: REDIS_URL
  value: {{ .Values.global.redisUrl | quote }}
- name: QDRANT_URL
  value: {{ .Values.global.qdrantUrl | quote }}
- name: VAULT_ADDR
  value: {{ .Values.global.vaultAddr | quote }}
- name: VAULT_ROLE_ID
  valueFrom:
    secretKeyRef:
      name: vault-approle
      key: role-id
- name: VAULT_SECRET_ID
  valueFrom:
    secretKeyRef:
      name: vault-approle
      key: secret-id
{{- end }}
