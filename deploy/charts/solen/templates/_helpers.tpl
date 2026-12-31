{{/*
Expand the name of the chart.
*/}}
{{- define "solen.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "solen.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "solen.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "solen.labels" -}}
helm.sh/chart: {{ include "solen.chart" . }}
{{ include "solen.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels for solen StatefulSet pods
*/}}
{{- define "solen.selectorLabels" -}}
app.kubernetes.io/name: {{ include "solen.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Headless service name for stable per-pod StatefulSet DNS
*/}}
{{- define "solen.headlessServiceName" -}}
{{- printf "%s-headless" (include "solen.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
ServiceAccount name for solen pods
*/}}
{{- define "solen.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "solen.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Autoscaler resource and ServiceAccount name
*/}}
{{- define "solen.autoscalerName" -}}
{{- printf "%s-autoscaler" (include "solen.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Autoscaler selector labels
*/}}
{{- define "solen.autoscalerSelectorLabels" -}}
app.kubernetes.io/name: {{ include "solen.name" . }}-autoscaler
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Resolved solen container image
*/}}
{{- define "solen.image" -}}
{{- $tag := .Values.image.tag | default (printf "v%s" .Chart.AppVersion) -}}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}

{{/*
Resolved autoscaler container image
*/}}
{{- define "solen.autoscalerImage" -}}
{{- $tag := .Values.autoscaler.image.tag | default (printf "v%s" .Chart.AppVersion) -}}
{{- printf "%s:%s" .Values.autoscaler.image.repository $tag }}
{{- end }}

{{/*
Initial seed peers CSV for ordinals 0..(rf-1):
  0=<fullname>-0.<headless>:<clientPort>:<clusterBase>,...
Pods with ordinal >= rf dynamically extend this list with rf..ordinal and pass --join.
*/}}
{{- define "solen.seedPeers" -}}
{{- $fullname := include "solen.fullname" . -}}
{{- $headless := include "solen.headlessServiceName" . -}}
{{- $ns := .Release.Namespace -}}
{{- $domain := .Values.clusterDomain | default "cluster.local" -}}
{{- $clientPort := int .Values.ports.client -}}
{{- $clusterBase := int .Values.ports.clusterBase -}}
{{- $rf := int .Values.rf -}}
{{- $peers := list -}}
{{- range $i := until $rf -}}
{{- $peers = append $peers (printf "%d=%s-%d.%s.%s.svc.%s:%d:%d" $i $fullname $i $headless $ns $domain $clientPort $clusterBase) -}}
{{- end -}}
{{- join "," $peers }}
{{- end }}

{{/*
Auth helpers: returns non-empty string when requirepass or existingSecret is set
*/}}
{{- define "solen.authEnabled" -}}
{{- if or .Values.auth.existingSecret .Values.auth.requirepass -}}
true
{{- end -}}
{{- end }}

{{- define "solen.authSecretName" -}}
{{- if .Values.auth.existingSecret -}}
{{- .Values.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-auth" (include "solen.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{- define "solen.authSecretKey" -}}
{{- if .Values.auth.existingSecret -}}
{{- default "password" .Values.auth.existingSecretPasswordKey -}}
{{- else -}}
password
{{- end -}}
{{- end }}

{{/*
Cluster bus secret helpers: enabled whenever auth.clusterSecretEnabled is true or auth.clusterSecretName is explicitly set (all replica counts >= 1)
*/}}
{{- define "solen.clusterSecretEnabled" -}}
{{- if or .Values.auth.clusterSecretEnabled .Values.auth.clusterSecretName -}}
true
{{- end -}}
{{- end }}

{{- define "solen.clusterSecretName" -}}
{{- if .Values.auth.clusterSecretName -}}
{{- .Values.auth.clusterSecretName -}}
{{- else -}}
{{- printf "%s-cluster-secret" (include "solen.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end }}

{{- define "solen.clusterSecretKey" -}}
{{- default "cluster-secret" .Values.auth.clusterSecretKey -}}
{{- end }}

{{/*
Fail-closed validation of critical cluster invariants at render time
*/}}
{{- define "solen.validateValues" -}}
{{- $replicas := int .Values.replicas -}}
{{- $rf := int .Values.rf -}}
{{- $cores := int .Values.cores -}}
{{- $groups := int .Values.groups -}}
{{- $validRf := list 1 3 5 -}}
{{- if not (has $rf $validRf) }}
{{- fail (printf "rf (%d) must be 1, 3, or 5 to preserve Multi-VSR+ quorum" $rf) }}
{{- end }}
{{- if lt $replicas $rf }}
{{- fail (printf "replicas (%d) must be >= rf (%d) to satisfy Multi-VSR+ quorum" $replicas $rf) }}
{{- end }}
{{- if lt $cores 1 }}
{{- fail (printf "cores (%d) must be >= 1" $cores) }}
{{- end }}
{{- if or (lt $groups 1) (gt $groups 16384) }}
{{- fail (printf "groups (%d) must be in 1..16384" $groups) }}
{{- end }}
{{- $validDur := list "quorum-ram" "quorum-ram-wal" "quorum-durable" -}}
{{- if not (has .Values.durability $validDur) }}
{{- fail (printf "durability %q must be one of: quorum-ram, quorum-ram-wal, quorum-durable" .Values.durability) }}
{{- end }}
{{- if and (ne .Values.durability "quorum-ram") (not .Values.persistence.enabled) }}
{{- fail (printf "persistence.enabled must be true when durability is %q (refusing ephemeral emptyDir storage)" .Values.durability) }}
{{- end }}
{{- $validEviction := list "noeviction" "sieve" "s3fifo" "volatile-ttl" "allkeys-lru" "volatile-lru" "allkeys-lfu" "volatile-lfu" "allkeys-random" "volatile-random" -}}
{{- if not (has .Values.eviction $validEviction) }}
{{- fail (printf "eviction %q must be one of: %s" .Values.eviction (join ", " $validEviction)) }}
{{- end }}
{{- $clusterSecretKey := include "solen.clusterSecretKey" . -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" $clusterSecretKey) }}
{{- fail (printf "auth.clusterSecretKey %q must match ^[A-Za-z0-9._-]+$" $clusterSecretKey) }}
{{- end }}
{{- if .Values.auth.clusterSecretTransition }}
{{- $auth := .Values.auth | default dict -}}
{{- $tls := .Values.tls | default dict -}}
{{- $extraArgsStr := join " " (.Values.extraArgs | default list) -}}
{{- $clientAuth := or (include "solen.authEnabled" .) $auth.enabled (contains "--requirepass" $extraArgsStr) (contains "--acl-file" $extraArgsStr) -}}
{{- $hasMtls := or (and $tls.enabled $tls.requireClientCert) (and (contains "--cluster-tls" $extraArgsStr) (or (contains "--tls-client-auth required" $extraArgsStr) (contains "--tls-client-auth=required" $extraArgsStr))) -}}
{{- if and $clientAuth (not $hasMtls) }}
{{- fail "auth.clusterSecretTransition requires cluster mTLS (--cluster-tls + --tls-client-auth required, or tls.enabled + tls.requireClientCert) when client auth is enabled; without mTLS, perform a coordinated restart with auth.clusterSecret or auth.clusterSecretName" }}
{{- end }}
{{- end }}
{{- end }}
