{{/* 52 characters leave room for the hash in the labels of the pod. */}}
{{- define "chunkdb.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 52 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 52 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 52 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "chunkdb.selectorLabels" -}}
app.kubernetes.io/name: {{ default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "chunkdb.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "chunkdb.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | trunc 63 | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "chunkdb.image" -}}
{{- if .Values.image.digest -}}
{{ .Values.image.repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}
{{- end -}}

{{- define "chunkdb.backupImage" -}}
{{- if .Values.backup.image.digest -}}
{{ .Values.backup.image.repository }}@{{ .Values.backup.image.digest }}
{{- else -}}
{{ .Values.backup.image.repository }}:{{ .Values.backup.image.tag | default .Chart.Version }}
{{- end -}}
{{- end -}}

{{/* The network policy lets these pods in. They must not have the labels of the server, or the Services would choose them. */}}
{{- define "chunkdb.backupPodLabels" -}}
chunkdb.eventvoid.dev/backup-of: {{ include "chunkdb.fullname" . }}
{{- end -}}

{{/* A CronJob has a shorter name than other objects. The hash keeps two names apart that differ only in the part that is cut. */}}
{{- define "chunkdb.backupName" -}}
{{- $fullname := include "chunkdb.fullname" . -}}
{{- if gt (len $fullname) 45 -}}
{{- printf "%s-%s-backup" ($fullname | trunc 36 | trimSuffix "-") ($fullname | sha256sum | trunc 8) -}}
{{- else -}}
{{- $fullname }}-backup
{{- end -}}
{{- end -}}

{{/* The name in the certificate. It also reaches a server that is not ready. */}}
{{- define "chunkdb.podAddress" -}}
{{- $fullname := include "chunkdb.fullname" . -}}
{{ $fullname }}-0.{{ include "chunkdb.membersService" . }}.{{ .Release.Namespace }}.svc:4242
{{- end -}}

{{- define "chunkdb.membersService" -}}
{{ include "chunkdb.fullname" . }}-members
{{- end -}}

{{- define "chunkdb.adminSecret" -}}
{{- .Values.auth.existingSecret | default (printf "%s-admin" (include "chunkdb.fullname" .)) -}}
{{- end -}}

{{- define "chunkdb.tlsSecret" -}}
{{- if .Values.tls.secretName -}}
{{- if .Values.tls.certManager.issuerRef.name -}}
{{- fail "set tls.secretName or tls.certManager.issuerRef.name, not both" -}}
{{- end -}}
{{- .Values.tls.secretName -}}
{{- else -}}
{{- if not .Values.tls.certManager.issuerRef.name -}}
{{- fail "tls.enabled needs tls.secretName or tls.certManager.issuerRef.name" -}}
{{- end -}}
{{- include "chunkdb.fullname" . }}-tls
{{- end -}}
{{- end -}}

{{/* Values files turn whole numbers into floating point numbers, which would print large ones with an exponent. */}}
{{- define "chunkdb.flagValue" -}}
{{- if kindIs "float64" . -}}
{{- if eq . (floor .) }}{{ printf "%.0f" . }}{{ else }}{{ toString . }}{{ end -}}
{{- else -}}
{{- toString . -}}
{{- end -}}
{{- end -}}

{{- define "chunkdb.args" -}}
- --listen-uri
- {{ printf "%s://%s:4242/" (ternary "chunks" "chunk" .Values.tls.enabled) .Values.listenAddress | quote }}
- --data-dir
- /var/lib/chunkdb/data
- --admin-user
- {{ .Values.auth.adminUser | quote }}
- --admin-password-file
- {{ printf "/run/chunkdb/admin/%s" .Values.auth.passwordKey | quote }}
{{- if .Values.tls.enabled }}
- --tls-cert
- /run/chunkdb/tls/tls.crt
- --tls-key
- /run/chunkdb/tls/tls.key
{{- end }}
{{- if (.Values.group).enabled }}
{{ include "chunkdb.groupArgs" . }}
{{- end }}
{{- range $name, $value := .Values.flags }}
{{- if not (or (kindIs "invalid" $value) (and (kindIs "bool" $value) (not $value))) }}
- --{{ $name }}
{{- if not (kindIs "bool" $value) }}
- {{ include "chunkdb.flagValue" $value | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}
