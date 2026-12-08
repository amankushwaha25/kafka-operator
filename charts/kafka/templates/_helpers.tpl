{{/* Base name for every object: the release name, plus "-kafka" unless it already says kafka. */}}
{{- define "kafka.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Labels used to find pods. These can't change after install. */}}
{{- define "kafka.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "kafka.labels" -}}
{{ include "kafka.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{/* Stable DNS name of the only broker, provided by the headless service. */}}
{{- define "kafka.brokerHost" -}}
{{- $name := include "kafka.fullname" . -}}
{{- printf "%s-0.%s-headless.%s.svc.cluster.local" $name $name .Release.Namespace -}}
{{- end -}}
