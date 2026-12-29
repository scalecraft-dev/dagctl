{{- define "dagctl.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "dagctl.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 44 | trimSuffix "-" }}
{{- else if contains (include "dagctl.name" .) .Release.Name }}
{{- .Release.Name | trunc 44 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "dagctl.name" .) | trunc 44 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{- define "dagctl.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
app.kubernetes.io/name: {{ include "dagctl.name" . }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "dagctl.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dagctl.name" . }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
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
{{- if not (kindIs "string" $tag) -}}
{{- fail "image.tag must be a string: quote it in your values file, or pass it with --set-string" -}}
{{- end -}}
{{- printf "%s:%s" $repo $tag }}
{{- end }}

{{- define "dagctl.environment" -}}
{{- required "project.environment is required" .Values.project.environment }}
{{- end }}

{{- define "dagctl.cachePath" -}}
{{- printf "%s/.cache" (trimSuffix "/" .Values.project.path) }}
{{- end }}

{{/* Volumes and mounts every project-loading pod gets: user-supplied, plus the cache. */}}
{{- define "dagctl.sharedVolumes" -}}
{{- $volumes := .Values.volumes | default list -}}
{{- if .Values.project.cacheVolume.enabled -}}
{{- range $volumes -}}
{{- if eq (toString .name) "project-cache" -}}
{{- fail "volumes: the name project-cache is used by the chart's cache volume; rename yours or set project.cacheVolume.enabled=false" -}}
{{- end -}}
{{- end -}}
{{- $volumes = append $volumes (dict "name" "project-cache" "emptyDir" dict) -}}
{{- end -}}
{{- toJson $volumes -}}
{{- end }}

{{- define "dagctl.sharedVolumeMounts" -}}
{{- $mounts := .Values.volumeMounts | default list -}}
{{- if .Values.project.cacheVolume.enabled -}}
{{- $mounts = append $mounts (dict "name" "project-cache" "mountPath" (include "dagctl.cachePath" .)) -}}
{{- end -}}
{{- toJson $mounts -}}
{{- end }}

{{- define "dagctl.workerResource" -}}
{{- $section := index (.root.Values.worker.resources | default dict) .section | default dict -}}
{{- required (printf "worker.resources.%s.%s is required" .section .key) (index $section .key) | toString | quote -}}
{{- end }}

{{/* The project config file is mounted over <project.path>/dagctl.yaml. */}}
{{- define "dagctl.configMount" -}}
- name: dagctl-config
  mountPath: {{ printf "%s/dagctl.yaml" (trimSuffix "/" .Values.project.path) }}
  subPath: dagctl.yaml
  readOnly: true
{{- end }}
