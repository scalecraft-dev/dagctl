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

{{/*
The whole spec of the apply Job. Kept in one place because the Job's name is
derived from it: a Job cannot be changed once created, so any change here has
to produce a Job with a different name.
*/}}
{{- define "dagctl.applyJobSpec" -}}
backoffLimit: 0
activeDeadlineSeconds: {{ int .Values.apply.activeDeadlineSeconds }}
template:
  metadata:
    labels:
      app.kubernetes.io/name: {{ include "dagctl.name" . }}
      app.kubernetes.io/instance: {{ .Release.Name | quote }}
      app.kubernetes.io/component: apply
  spec:
    serviceAccountName: {{ include "dagctl.workerServiceAccount" . }}
    restartPolicy: Never
    {{- with .Values.imagePullSecrets }}
    imagePullSecrets:
      {{- range . }}
      - name: {{ . | quote }}
      {{- end }}
    {{- end }}
    {{- with .Values.podSecurityContext }}
    securityContext:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    {{- with .Values.initContainers }}
    initContainers:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    containers:
      - name: apply
        image: {{ include "dagctl.image" . | quote }}
        imagePullPolicy: {{ .Values.image.pullPolicy }}
        command: ["dagctl", "apply"]
        args:
          - --project-path={{ .Values.project.path }}
          - --environment={{ include "dagctl.environment" . }}
          - --executor={{ .Values.project.executor }}
          {{- if .Values.apply.skipBackfill }}
          - --skip-backfill
          {{- end }}
          {{- if .Values.apply.skipTests }}
          - --skip-tests
          {{- end }}
        env:
          - name: PYTHONUNBUFFERED
            value: "1"
          - name: MAX_FORK_WORKERS
            value: {{ int .Values.apply.loadProcesses | quote }}
          {{- with .Values.env }}
          {{- toYaml . | nindent 10 }}
          {{- end }}
        {{- with .Values.envFrom }}
        envFrom:
          {{- toYaml . | nindent 10 }}
        {{- end }}
        {{- with .Values.containerSecurityContext }}
        securityContext:
          {{- toYaml . | nindent 10 }}
        {{- end }}
        resources:
          {{- toYaml .Values.apply.resources | nindent 10 }}
        {{- with (include "dagctl.sharedVolumeMounts" . | fromJsonArray) }}
        volumeMounts:
          {{- toYaml . | nindent 10 }}
        {{- end }}
    {{- with (include "dagctl.sharedVolumes" . | fromJsonArray) }}
    volumes:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    {{- with .Values.nodeSelector }}
    nodeSelector:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    {{- with .Values.tolerations }}
    tolerations:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    {{- with .Values.affinity }}
    affinity:
      {{- toYaml . | nindent 6 }}
    {{- end }}
{{- end }}
