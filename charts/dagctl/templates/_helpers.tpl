{{- define "dagctl.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "dagctl.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" }}
{{- else if contains (include "dagctl.name" .) .Release.Name }}
{{- .Release.Name | trunc 52 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "dagctl.name" .) | trunc 52 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "dagctl.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
app.kubernetes.io/name: {{ include "dagctl.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "dagctl.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dagctl.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: scheduler
{{- end }}

{{- define "dagctl.schedulerServiceAccount" -}}
{{- default (include "dagctl.fullname" .) .Values.scheduler.serviceAccount.name }}
{{- end }}

{{- define "dagctl.workerServiceAccount" -}}
{{- default (printf "%s-worker" (include "dagctl.fullname" .)) .Values.worker.serviceAccount.name }}
{{- end }}

{{- define "dagctl.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $tag := required "image.tag is required" .Values.image.tag -}}
{{- printf "%s:%s" $repo (toString $tag) }}
{{- end }}

{{- define "dagctl.environment" -}}
{{- required "project.environment is required" .Values.project.environment }}
{{- end }}

{{/* The project config file is mounted over <project.path>/dagctl.yaml. */}}
{{- define "dagctl.configMount" -}}
- name: dagctl-config
  mountPath: {{ printf "%s/dagctl.yaml" (trimSuffix "/" .Values.project.path) }}
  subPath: dagctl.yaml
  readOnly: true
{{- end }}
