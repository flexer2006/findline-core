{{/*
Expand the name of the chart (DNS-1035 safe).
*/}}
{{- define "findline.name" -}}
{{- default .Chart.Name .Values.nameOverride | lower | replace "." "-" | trunc 63 | trimAll "-" }}
{{- end }}

{{/*
Create a default fully qualified app name (DNS-1035 safe: dots normalized to hyphens, leading letter ensured).
*/}}
{{- define "findline.fullname" -}}
{{- $raw := "" -}}
{{- if .Values.fullnameOverride -}}
{{- $raw = .Values.fullnameOverride -}}
{{- else -}}
{{- $name := include "findline.name" . -}}
{{- $rel := .Release.Name | lower | replace "." "-" | trimAll "-" -}}
{{- if contains $name $rel -}}
{{- $raw = $rel -}}
{{- else -}}
{{- $raw = printf "%s-%s" $rel $name -}}
{{- end -}}
{{- end -}}
{{- $clean := $raw | lower | replace "." "-" | trimAll "-" -}}
{{- if regexMatch "^[0-9]" $clean -}}
{{- $clean = printf "fl-%s" $clean -}}
{{- end -}}
{{- $clean | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "findline.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels (all string values explicitly quoted to prevent YAML 1.1 bool/int coercion).
*/}}
{{- define "findline.labels" -}}
helm.sh/chart: {{ include "findline.chart" . | quote }}
{{ include "findline.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "findline.selectorLabels" -}}
app.kubernetes.io/name: {{ include "findline.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{/*
Component labels and selector labels
*/}}
{{- define "findline.apiLabels" -}}
{{ include "findline.labels" . }}
app.kubernetes.io/component: "api"
{{- end }}

{{- define "findline.apiSelectorLabels" -}}
{{ include "findline.selectorLabels" . }}
app.kubernetes.io/component: "api"
{{- end }}

{{- define "findline.elasticsearchLabels" -}}
{{ include "findline.labels" . }}
app.kubernetes.io/component: "elasticsearch"
{{- end }}

{{- define "findline.elasticsearchSelectorLabels" -}}
{{ include "findline.selectorLabels" . }}
app.kubernetes.io/component: "elasticsearch"
{{- end }}

{{- define "findline.esBootstrapLabels" -}}
{{ include "findline.labels" . }}
app.kubernetes.io/component: "es-bootstrap"
{{- end }}

{{- define "findline.esBootstrapSelectorLabels" -}}
{{ include "findline.selectorLabels" . }}
app.kubernetes.io/component: "es-bootstrap"
{{- end }}

{{- define "findline.postgresLabels" -}}
{{ include "findline.labels" . }}
app.kubernetes.io/component: "postgresql"
{{- end }}

{{- define "findline.postgresSelectorLabels" -}}
{{ include "findline.selectorLabels" . }}
app.kubernetes.io/component: "postgresql"
{{- end }}

{{/*
Bounded DNS-1035 prefix for suffixed component names (<= 38 chars so StatefulSet "<prefix>-elasticsearch" <= 52 chars
and Kubernetes controller-revision-hash "<statefulset>-<10-char-hash>" stays <= 63 chars).
*/}}
{{- define "findline.componentPrefix" -}}
{{- $base := include "findline.fullname" . -}}
{{- if le (len $base) 38 -}}
{{- $base -}}
{{- else -}}
{{- printf "%s-%s" ($base | trunc 29 | trimSuffix "-") ($base | sha256sum | trunc 8) -}}
{{- end -}}
{{- end }}

{{/*
Component fullnames
*/}}
{{- define "findline.apiFullname" -}}
{{- printf "%s-api" (include "findline.componentPrefix" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "findline.postgresFullname" -}}
{{- printf "%s-postgresql" (include "findline.componentPrefix" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "findline.postgresHeadlessFullname" -}}
{{- printf "%s-headless" (include "findline.postgresFullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "findline.elasticsearchFullname" -}}
{{- printf "%s-elasticsearch" (include "findline.componentPrefix" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "findline.elasticsearchHeadlessFullname" -}}
{{- printf "%s-headless" (include "findline.elasticsearchFullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "findline.esBootstrapFullname" -}}
{{- printf "%s-es-bootstrap" (include "findline.componentPrefix" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Unified multi-node check for Elasticsearch (consistent across StatefulSet, Service, and NetworkPolicy).
*/}}
{{- define "findline.elasticsearchMultiNode" -}}
{{- if or (gt (int .Values.elasticsearch.replicas) 1) (eq .Values.elasticsearch.discoveryType "multi-node") -}}
true
{{- end -}}
{{- end }}

{{/*
Render container image reference supporting optional tag and digest.
Expects dict: "image" (imageSpec), "defaultTag" (optional string).
*/}}
{{- define "findline.image" -}}
{{- $img := .image -}}
{{- $repo := $img.repository -}}
{{- $digest := $img.digest | default "" -}}
{{- $tag := $img.tag | default (.defaultTag | default "") -}}
{{- if $digest -}}
  {{- if and $tag (not (contains "@sha256:" $tag)) -}}
    {{- printf "%s:%s@%s" $repo $tag $digest -}}
  {{- else -}}
    {{- printf "%s@%s" $repo $digest -}}
  {{- end -}}
{{- else if $tag -}}
  {{- printf "%s:%s" $repo $tag -}}
{{- else -}}
  {{- $repo -}}
{{- end -}}
{{- end }}

{{/*
Render YAML port reference safely (quotes string named ports, leaves integers numeric).
*/}}
{{- define "findline.renderPort" -}}
{{- if kindIs "string" . -}}
{{- . | quote -}}
{{- else -}}
{{- int . -}}
{{- end -}}
{{- end }}

{{/*
Render podSecurityContext cleanly including optional fsGroupChangePolicy and seccompProfile.localhostProfile.
Expects podSecurityContext object as context.
*/}}
{{- define "findline.renderPodSecurityContext" -}}
runAsNonRoot: {{ .runAsNonRoot }}
runAsUser: {{ .runAsUser }}
runAsGroup: {{ .runAsGroup }}
fsGroup: {{ .fsGroup }}
{{- if .fsGroupChangePolicy }}
fsGroupChangePolicy: {{ .fsGroupChangePolicy | quote }}
{{- end }}
seccompProfile:
  type: {{ .seccompProfile.type | quote }}
  {{- if and (eq .seccompProfile.type "Localhost") .seccompProfile.localhostProfile }}
  localhostProfile: {{ .seccompProfile.localhostProfile | quote }}
  {{- end }}
{{- end }}

{{/*
Parse positive duration string (ms|s|m|h) into integer milliseconds.
*/}}
{{- define "findline.durationToMs" -}}
{{- $v := trim . -}}
{{- if hasSuffix "ms" $v -}}
{{- int64 (trimSuffix "ms" $v) -}}
{{- else if hasSuffix "s" $v -}}
{{- mul (int64 (trimSuffix "s" $v)) 1000 -}}
{{- else if hasSuffix "m" $v -}}
{{- mul (int64 (trimSuffix "m" $v)) 60000 -}}
{{- else if hasSuffix "h" $v -}}
{{- mul (int64 (trimSuffix "h" $v)) 3600000 -}}
{{- else -}}
{{- fail (printf "unsupported duration literal %q" $v) -}}
{{- end -}}
{{- end }}

{{/*
Parse Kubernetes or Go memory quantity string into integer bytes.
*/}}
{{- define "findline.memoryToBytes" -}}
{{- $v := trim . -}}
{{- if hasSuffix "GiB" $v -}}
{{- mul (int64 (trimSuffix "GiB" $v)) 1073741824 -}}
{{- else if hasSuffix "MiB" $v -}}
{{- mul (int64 (trimSuffix "MiB" $v)) 1048576 -}}
{{- else if hasSuffix "KiB" $v -}}
{{- mul (int64 (trimSuffix "KiB" $v)) 1024 -}}
{{- else if hasSuffix "Ti" $v -}}
{{- mul (int64 (trimSuffix "Ti" $v)) 1099511627776 -}}
{{- else if hasSuffix "Gi" $v -}}
{{- mul (int64 (trimSuffix "Gi" $v)) 1073741824 -}}
{{- else if hasSuffix "Mi" $v -}}
{{- mul (int64 (trimSuffix "Mi" $v)) 1048576 -}}
{{- else if hasSuffix "Ki" $v -}}
{{- mul (int64 (trimSuffix "Ki" $v)) 1024 -}}
{{- else if hasSuffix "T" $v -}}
{{- mul (int64 (trimSuffix "T" $v)) 1000000000000 -}}
{{- else if hasSuffix "G" $v -}}
{{- mul (int64 (trimSuffix "G" $v)) 1000000000 -}}
{{- else if hasSuffix "M" $v -}}
{{- mul (int64 (trimSuffix "M" $v)) 1000000 -}}
{{- else if hasSuffix "K" $v -}}
{{- mul (int64 (trimSuffix "K" $v)) 1000 -}}
{{- else if hasSuffix "B" $v -}}
{{- int64 (trimSuffix "B" $v) -}}
{{- else -}}
{{- fail (printf "unsupported memory quantity %q" $v) -}}
{{- end -}}
{{- end }}

{{/*
Parse Kubernetes CPU quantity string into integer millicores.
*/}}
{{- define "findline.cpuToMillicores" -}}
{{- $v := trim . -}}
{{- if hasSuffix "m" $v -}}
{{- int64 (trimSuffix "m" $v) -}}
{{- else -}}
{{- int64 (round (mulf (float64 $v) 1000.0) 0) -}}
{{- end -}}
{{- end }}

{{/*
Parse and strictly validate TCP port(s) from elasticsearch.externalUrl (supports comma-separated URLs).
Validates scheme, non-empty host, balanced IPv6 brackets, and numeric port in 1..65535.
Returns deduplicated comma-separated base-10 ports (http:// -> 80, https:// -> 443 unless explicit :port).
*/}}
{{- define "findline.externalElasticsearchPorts" -}}
{{- $raw := trim .Values.elasticsearch.externalUrl -}}
{{- $ipv6Re := `^\[(([0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,7}:|([0-9a-fA-F]{1,4}:){1,6}:[0-9a-fA-F]{1,4}|([0-9a-fA-F]{1,4}:){1,5}(:[0-9a-fA-F]{1,4}){1,2}|([0-9a-fA-F]{1,4}:){1,4}(:[0-9a-fA-F]{1,4}){1,3}|([0-9a-fA-F]{1,4}:){1,3}(:[0-9a-fA-F]{1,4}){1,4}|([0-9a-fA-F]{1,4}:){1,2}(:[0-9a-fA-F]{1,4}){1,5}|[0-9a-fA-F]{1,4}:((:[0-9a-fA-F]{1,4}){1,6})|:((:[0-9a-fA-F]{1,4}){1,7}|:))\](:[1-9][0-9]*)?$` -}}
{{- $hostRe := `^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$` -}}
{{- $ipv4Re := `^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])\.){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$` -}}
{{- $ports := list -}}
{{- range $entry := splitList "," $raw -}}
  {{- $esUrl := trim $entry -}}
  {{- if not $esUrl -}}
    {{- fail (printf "elasticsearch.externalUrl contains an empty entry in %q" $raw) -}}
  {{- end -}}
  {{- if not (or (hasPrefix "http://" $esUrl) (hasPrefix "https://" $esUrl)) -}}
    {{- fail (printf "elasticsearch.externalUrl entry %q must start with http:// or https://" $esUrl) -}}
  {{- end -}}
  {{- $esPort := 80 -}}
  {{- if hasPrefix "https://" $esUrl -}}
    {{- $esPort = 443 -}}
  {{- end -}}
  {{- $authority := regexReplaceAll "[/?#].*$" ($esUrl | trimPrefix "https://" | trimPrefix "http://") "" -}}
  {{- $hostPort := regexReplaceAll "^.*@" $authority "" -}}
  {{- if eq $hostPort "" -}}
    {{- fail (printf "elasticsearch.externalUrl entry %q has an empty host" $esUrl) -}}
  {{- end -}}
  {{- if or (contains "[" $hostPort) (contains "]" $hostPort) -}}
    {{- if not (regexMatch $ipv6Re $hostPort) -}}
      {{- fail (printf "elasticsearch.externalUrl entry %q has an invalid IPv6 host/port %q" $esUrl $hostPort) -}}
    {{- end -}}
    {{- if regexMatch `\]:[0-9]+$` $hostPort -}}
      {{- $portStr := regexReplaceAll `^.*\]:` $hostPort "" -}}
      {{- $esPort = atoi $portStr -}}
      {{- if or (lt $esPort 1) (gt $esPort 65535) -}}
        {{- fail (printf "elasticsearch.externalUrl port %q must be between 1 and 65535" $portStr) -}}
      {{- end -}}
    {{- end -}}
  {{- else if contains ":" $hostPort -}}
    {{- if not (regexMatch `^[^:]+:[1-9][0-9]*$` $hostPort) -}}
      {{- fail (printf "elasticsearch.externalUrl entry %q has an invalid host:port %q" $esUrl $hostPort) -}}
    {{- end -}}
    {{- $host := regexReplaceAll `:[0-9]+$` $hostPort "" -}}
    {{- if or (not (regexMatch $hostRe $host)) (and (regexMatch `^[0-9.]+$` $host) (not (regexMatch $ipv4Re $host))) -}}
      {{- fail (printf "elasticsearch.externalUrl entry %q has an invalid host %q" $esUrl $host) -}}
    {{- end -}}
    {{- $portStr := regexReplaceAll `^.*:` $hostPort "" -}}
    {{- $esPort = atoi $portStr -}}
    {{- if or (lt $esPort 1) (gt $esPort 65535) -}}
      {{- fail (printf "elasticsearch.externalUrl port %q must be between 1 and 65535" $portStr) -}}
    {{- end -}}
  {{- else -}}
    {{- if or (not (regexMatch $hostRe $hostPort)) (and (regexMatch `^[0-9.]+$` $hostPort) (not (regexMatch $ipv4Re $hostPort))) -}}
      {{- fail (printf "elasticsearch.externalUrl entry %q has an invalid host %q" $esUrl $hostPort) -}}
    {{- end -}}
  {{- end -}}
  {{- $ports = append $ports (printf "%d" $esPort) -}}
{{- end -}}
{{- if eq (len $ports) 0 -}}
  {{- fail "elasticsearch.externalUrl must contain at least one valid http(s) URL" -}}
{{- end -}}
{{- join "," (uniq $ports) -}}
{{- end }}

{{/*
Deterministic cursor HMAC secret resolution (preserves existing secret via lookup on live upgrade;
uses deterministic 64-char SHA-256 hex fallback only when secrets.allowDeterministicDevSecret is enabled).
*/}}
{{- define "findline.cursorHmacSecret" -}}
{{- if .Values.secrets.cursorHmacSecret -}}
{{- .Values.secrets.cursorHmacSecret -}}
{{- else -}}
{{- $secretName := include "findline.fullname" . -}}
{{- $existing := (lookup "v1" "Secret" .Release.Namespace $secretName) -}}
{{- if and $existing $existing.data (hasKey $existing.data "FINDLINE_CURSOR_HMAC_SECRET") -}}
{{- index $existing.data "FINDLINE_CURSOR_HMAC_SECRET" | b64dec -}}
{{- else -}}
{{- printf "findline-dev-hmac-%s-%s-%s" .Release.Namespace .Release.Name $secretName | sha256sum -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Validate a single probe's timeoutSeconds <= periodSeconds invariant.
*/}}
{{- define "findline.validateProbeTiming" -}}
{{- if gt (int .probe.timeoutSeconds) (int .probe.periodSeconds) -}}
{{- fail (printf "%s.timeoutSeconds (%d) must be less than or equal to periodSeconds (%d)" .name (int .probe.timeoutSeconds) (int .probe.periodSeconds)) -}}
{{- end -}}
{{- end }}

{{/*
Validate resource requests <= limits for a workload.
*/}}
{{- define "findline.validateResourceBounds" -}}
{{- $reqCpu := int64 (include "findline.cpuToMillicores" .resources.requests.cpu) -}}
{{- $limCpu := int64 (include "findline.cpuToMillicores" .resources.limits.cpu) -}}
{{- if gt $reqCpu $limCpu -}}
{{- fail (printf "%s.requests.cpu (%s) must be less than or equal to limits.cpu (%s)" .name .resources.requests.cpu .resources.limits.cpu) -}}
{{- end -}}
{{- $reqMem := int64 (include "findline.memoryToBytes" .resources.requests.memory) -}}
{{- $limMem := int64 (include "findline.memoryToBytes" .resources.limits.memory) -}}
{{- if gt $reqMem $limMem -}}
{{- fail (printf "%s.requests.memory (%s) must be less than or equal to limits.memory (%s)" .name .resources.requests.memory .resources.limits.memory) -}}
{{- end -}}
{{- end }}

{{/*
Validate user-supplied podLabels/podAnnotations do not collide with chart-managed reserved keys.
*/}}
{{- define "findline.validateReservedKeys" -}}
{{- if .map -}}
{{- range $k := .reserved -}}
  {{- if hasKey $.map $k -}}
    {{- fail (printf "%s must not override reserved chart key %q" $.name $k) -}}
  {{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Cross-field value validations enforcing runtime Go limits, INV-OPS-001, INV-SEARCH-001, INV-AUTH-007, and K8s HA safety.
*/}}
{{- define "findline.validateValues" -}}
{{- /* Reserved pod label & annotation collision guards */ -}}
{{- $reservedLabels := list "helm.sh/chart" "app.kubernetes.io/name" "app.kubernetes.io/instance" "app.kubernetes.io/component" "app.kubernetes.io/version" "app.kubernetes.io/managed-by" -}}
{{- $reservedAnnotations := list "checksum/config" "checksum/secret" -}}
{{- include "findline.validateReservedKeys" (dict "name" "podLabels" "map" .Values.podLabels "reserved" $reservedLabels) -}}
{{- include "findline.validateReservedKeys" (dict "name" "podAnnotations" "map" .Values.podAnnotations "reserved" $reservedAnnotations) -}}
{{- include "findline.validateReservedKeys" (dict "name" "postgresql.podLabels" "map" .Values.postgresql.podLabels "reserved" $reservedLabels) -}}
{{- include "findline.validateReservedKeys" (dict "name" "elasticsearch.podLabels" "map" .Values.elasticsearch.podLabels "reserved" $reservedLabels) -}}
{{- /* INV-OPS-001: Probe separation (defense-in-depth with trailing-slash normalization) */ -}}
{{- $livePath := trimSuffix "/" .Values.probes.liveness.path -}}
{{- $readyPath := trimSuffix "/" .Values.probes.readiness.path -}}
{{- if eq $livePath $readyPath -}}
{{- fail (printf "INV-OPS-001 violation: probes.liveness.path (%q) must not equal probes.readiness.path (%q)" .Values.probes.liveness.path .Values.probes.readiness.path) -}}
{{- end -}}
{{- if eq $livePath "/readyz" -}}
{{- fail "INV-OPS-001 violation: probes.liveness.path must not target /readyz" -}}
{{- end -}}
{{- /* API probe/service numeric port parity with config.serverPort */ -}}
{{- $serverPort := int .Values.config.serverPort -}}
{{- range $entry := list (dict "n" "probes.liveness.port" "v" .Values.probes.liveness.port) (dict "n" "probes.readiness.port" "v" .Values.probes.readiness.port) (dict "n" "probes.startup.port" "v" .Values.probes.startup.port) (dict "n" "service.targetPort" "v" .Values.service.targetPort) -}}
  {{- if and (not (kindIs "string" $entry.v)) (ne (int $entry.v) $serverPort) -}}
    {{- fail (printf "%s (%d) must match config.serverPort (%d) or be \"http\"" $entry.n (int $entry.v) $serverPort) -}}
  {{- end -}}
{{- end -}}
{{- /* Probe timeoutSeconds <= periodSeconds across all workloads + readinessTimeout <= readiness.timeoutSeconds */ -}}
{{- include "findline.validateProbeTiming" (dict "name" "probes.liveness" "probe" .Values.probes.liveness) -}}
{{- include "findline.validateProbeTiming" (dict "name" "probes.readiness" "probe" .Values.probes.readiness) -}}
{{- include "findline.validateProbeTiming" (dict "name" "probes.startup" "probe" .Values.probes.startup) -}}
{{- $readinessTimeoutMs := int64 (include "findline.durationToMs" .Values.config.readinessTimeout) -}}
{{- $readinessProbeMs := mul (int64 .Values.probes.readiness.timeoutSeconds) 1000 -}}
{{- if gt $readinessTimeoutMs $readinessProbeMs -}}
{{- fail (printf "config.readinessTimeout (%s) must be <= probes.readiness.timeoutSeconds (%ds)" .Values.config.readinessTimeout (int .Values.probes.readiness.timeoutSeconds)) -}}
{{- end -}}
{{- if .Values.postgresql.enabled -}}
  {{- include "findline.validateProbeTiming" (dict "name" "postgresql.probes.startup" "probe" .Values.postgresql.probes.startup) -}}
  {{- include "findline.validateProbeTiming" (dict "name" "postgresql.probes.liveness" "probe" .Values.postgresql.probes.liveness) -}}
  {{- include "findline.validateProbeTiming" (dict "name" "postgresql.probes.readiness" "probe" .Values.postgresql.probes.readiness) -}}
{{- end -}}
{{- if .Values.elasticsearch.enabled -}}
  {{- include "findline.validateProbeTiming" (dict "name" "elasticsearch.probes.startup" "probe" .Values.elasticsearch.probes.startup) -}}
  {{- if .Values.elasticsearch.probes.liveness.enabled -}}
    {{- include "findline.validateProbeTiming" (dict "name" "elasticsearch.probes.liveness" "probe" .Values.elasticsearch.probes.liveness) -}}
  {{- end -}}
  {{- include "findline.validateProbeTiming" (dict "name" "elasticsearch.probes.readiness" "probe" .Values.elasticsearch.probes.readiness) -}}
{{- end -}}
{{- /* Graceful shutdown math: terminationGracePeriodSeconds >= preStop + shutdownTimeout + 5s */ -}}
{{- $shutdownMs := int64 (include "findline.durationToMs" .Values.config.shutdownTimeout) -}}
{{- $preStopMs := mul (int64 .Values.lifecycle.preStopSleepSeconds) 1000 -}}
{{- $graceMs := mul (int64 .Values.terminationGracePeriodSeconds) 1000 -}}
{{- $requiredGraceMs := add (add $preStopMs $shutdownMs) 5000 -}}
{{- if lt $graceMs $requiredGraceMs -}}
{{- fail (printf "terminationGracePeriodSeconds (%ds) must be >= lifecycle.preStopSleepSeconds (%ds) + config.shutdownTimeout (%s) + 5s headroom" (int .Values.terminationGracePeriodSeconds) (int .Values.lifecycle.preStopSleepSeconds) .Values.config.shutdownTimeout) -}}
{{- end -}}
{{- /* Runtime Go validation parity (internal/config/validate.go) */ -}}
{{- if gt (int .Values.config.search.defaultPageSize) (int .Values.config.search.maxPageSize) -}}
{{- fail (printf "config.search.defaultPageSize (%d) must be less than or equal to config.search.maxPageSize (%d)" (int .Values.config.search.defaultPageSize) (int .Values.config.search.maxPageSize)) -}}
{{- end -}}
{{- $queryTimeoutMs := int64 (include "findline.durationToMs" .Values.config.search.queryTimeout) -}}
{{- if gt $queryTimeoutMs 3000 -}}
{{- fail (printf "INV-SEARCH-001 violation: config.search.queryTimeout (%s) must be <= 3000ms" .Values.config.search.queryTimeout) -}}
{{- end -}}
{{- $pitKeepAliveMs := int64 (include "findline.durationToMs" .Values.config.security.pitKeepAlive) -}}
{{- if gt $pitKeepAliveMs 300000 -}}
{{- fail (printf "config.security.pitKeepAlive (%s) must be <= 5m" .Values.config.security.pitKeepAlive) -}}
{{- end -}}
{{- $cursorLifetimeMs := int64 (include "findline.durationToMs" .Values.config.security.cursorLifetime) -}}
{{- if gt $pitKeepAliveMs $cursorLifetimeMs -}}
{{- fail (printf "config.security.pitKeepAlive (%s) must be <= config.security.cursorLifetime (%s)" .Values.config.security.pitKeepAlive .Values.config.security.cursorLifetime) -}}
{{- end -}}
{{- if gt (int .Values.config.postgres.minConns) (int .Values.config.postgres.maxConns) -}}
{{- fail (printf "config.postgres.minConns (%d) cannot exceed config.postgres.maxConns (%d)" (int .Values.config.postgres.minConns) (int .Values.config.postgres.maxConns)) -}}
{{- end -}}
{{- $pgMaxLifeMs := int64 (include "findline.durationToMs" .Values.config.postgres.maxConnLifetime) -}}
{{- $pgMaxIdleMs := int64 (include "findline.durationToMs" .Values.config.postgres.maxConnIdleTime) -}}
{{- if gt $pgMaxIdleMs $pgMaxLifeMs -}}
{{- fail (printf "config.postgres.maxConnIdleTime (%s) must be <= config.postgres.maxConnLifetime (%s)" .Values.config.postgres.maxConnIdleTime .Values.config.postgres.maxConnLifetime) -}}
{{- end -}}
{{- $pgStmtMs := int64 (include "findline.durationToMs" .Values.config.postgres.statementTimeout) -}}
{{- if gt $pgStmtMs 5000 -}}
{{- fail (printf "INV-AUTH-007 violation: config.postgres.statementTimeout (%s) must be <= 5s" .Values.config.postgres.statementTimeout) -}}
{{- end -}}
{{- $esTimeoutMs := int64 (include "findline.durationToMs" .Values.config.elasticsearch.timeout) -}}
{{- if gt $esTimeoutMs 5000 -}}
{{- fail (printf "config.elasticsearch.timeout (%s) must be <= 5s" .Values.config.elasticsearch.timeout) -}}
{{- end -}}
{{- /* Secrets production fail-closed guard & explicit cursorHmacSecret entropy checks */ -}}
{{- $isHelmLint := and (eq .Release.Name "RELEASE-NAME") (eq .Release.Namespace "default") (not .Release.IsInstall) (not .Release.IsUpgrade) -}}
{{- if not .Values.secrets.existingSecret -}}
  {{- $allowDevSecret := false -}}
  {{- if hasKey .Values.secrets "allowDeterministicDevSecret" -}}
    {{- $allowDevSecret = .Values.secrets.allowDeterministicDevSecret -}}
  {{- end -}}
  {{- if and (not $allowDevSecret) (not $isHelmLint) -}}
    {{- if not .Values.secrets.cursorHmacSecret -}}
      {{- fail "secrets.cursorHmacSecret or secrets.existingSecret is required when secrets.allowDeterministicDevSecret is false" -}}
    {{- end -}}
    {{- if or (not .Values.secrets.postgresPassword) (eq .Values.secrets.postgresPassword "postgrespassword") -}}
      {{- fail "secrets.postgresPassword must be set to a non-default password when secrets.allowDeterministicDevSecret is false" -}}
    {{- end -}}
    {{- if or (lt (len .Values.secrets.elasticPassword) 6) (eq .Values.secrets.elasticPassword "elasticpassword") -}}
      {{- fail "secrets.elasticPassword must be at least 6 characters and not the default development password when secrets.allowDeterministicDevSecret is false" -}}
    {{- end -}}
  {{- end -}}
  {{- if and .Values.secrets.elasticPassword (lt (len .Values.secrets.elasticPassword) 6) -}}
    {{- fail "secrets.elasticPassword must be at least 6 characters" -}}
  {{- end -}}
  {{- if .Values.secrets.cursorHmacSecret -}}
    {{- $sec := .Values.secrets.cursorHmacSecret -}}
    {{- if eq (trim $sec) "" -}}
      {{- fail "secrets.cursorHmacSecret must not be whitespace-only" -}}
    {{- end -}}
    {{- $secLower := lower $sec -}}
    {{- range $sub := list "default-insecure" "insecure-cursor" "change-in-prod" -}}
      {{- if contains $sub $secLower -}}
        {{- fail (printf "secrets.cursorHmacSecret must not contain insecure placeholder %q" $sub) -}}
      {{- end -}}
    {{- end -}}
    {{- $distinctCount := len (uniq (splitList "" $sec)) -}}
    {{- if lt $distinctCount 8 -}}
      {{- fail (printf "secrets.cursorHmacSecret has insufficient entropy (%d distinct characters, minimum 8)" $distinctCount) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- /* Untagged image guards (prevent implicit :latest) */ -}}
{{- if and .Values.postgresql.enabled (not .Values.postgresql.image.tag) (not .Values.postgresql.image.digest) -}}
{{- fail "postgresql.image must specify either tag or digest" -}}
{{- end -}}
{{- if and (or .Values.elasticsearch.enabled .Values.elasticsearch.bootstrapTemplates.enabled) (not .Values.elasticsearch.image.tag) (not .Values.elasticsearch.image.digest) -}}
{{- fail "elasticsearch.image must specify either tag or digest" -}}
{{- end -}}
{{- if and .Values.elasticsearch.enabled .Values.elasticsearch.sysctlInitContainer.enabled (not .Values.elasticsearch.sysctlInitContainer.image.tag) (not .Values.elasticsearch.sysctlInitContainer.image.digest) -}}
{{- fail "elasticsearch.sysctlInitContainer.image must specify either tag or digest" -}}
{{- end -}}
{{- /* Resource requests <= limits and GOMEMLIMIT < limits.memory */ -}}
{{- include "findline.validateResourceBounds" (dict "name" "resources" "resources" .Values.resources) -}}
{{- if .Values.env.GOMEMLIMIT -}}
  {{- $goMemBytes := int64 (include "findline.memoryToBytes" .Values.env.GOMEMLIMIT) -}}
  {{- $apiLimBytes := int64 (include "findline.memoryToBytes" .Values.resources.limits.memory) -}}
  {{- if ge $goMemBytes $apiLimBytes -}}
    {{- fail (printf "env.GOMEMLIMIT (%s) must be strictly less than resources.limits.memory (%s) to prevent kernel OOMKill" .Values.env.GOMEMLIMIT .Values.resources.limits.memory) -}}
  {{- end -}}
{{- end -}}
{{- if .Values.postgresql.enabled -}}
  {{- include "findline.validateResourceBounds" (dict "name" "postgresql.resources" "resources" .Values.postgresql.resources) -}}
{{- end -}}
{{- if .Values.elasticsearch.enabled -}}
  {{- include "findline.validateResourceBounds" (dict "name" "elasticsearch.resources" "resources" .Values.elasticsearch.resources) -}}
  {{- if .Values.elasticsearch.configInitResources -}}
    {{- include "findline.validateResourceBounds" (dict "name" "elasticsearch.configInitResources" "resources" .Values.elasticsearch.configInitResources) -}}
  {{- end -}}
  {{- if .Values.elasticsearch.sysctlInitContainer.enabled -}}
    {{- include "findline.validateResourceBounds" (dict "name" "elasticsearch.sysctlInitContainer.resources" "resources" .Values.elasticsearch.sysctlInitContainer.resources) -}}
  {{- end -}}
{{- end -}}
{{- if .Values.elasticsearch.bootstrapTemplates.enabled -}}
  {{- include "findline.validateResourceBounds" (dict "name" "elasticsearch.bootstrapTemplates.resources" "resources" .Values.elasticsearch.bootstrapTemplates.resources) -}}
{{- end -}}
{{- /* Service nodePort check */ -}}
{{- if and .Values.service.nodePort (ne .Values.service.type "NodePort") -}}
{{- fail (printf "service.nodePort (%d) is only valid when service.type is NodePort (current: %s)" (int .Values.service.nodePort) .Values.service.type) -}}
{{- end -}}
{{- /* HPA checks */ -}}
{{- if .Values.autoscaling.enabled -}}
  {{- if gt (int .Values.autoscaling.minReplicas) (int .Values.autoscaling.maxReplicas) -}}
    {{- fail (printf "autoscaling.minReplicas (%d) must be less than or equal to autoscaling.maxReplicas (%d)" (int .Values.autoscaling.minReplicas) (int .Values.autoscaling.maxReplicas)) -}}
  {{- end -}}
  {{- if and (not .Values.autoscaling.targetCPUUtilizationPercentage) (not .Values.autoscaling.targetMemoryUtilizationPercentage) -}}
    {{- fail "autoscaling.enabled=true requires at least one of autoscaling.targetCPUUtilizationPercentage or autoscaling.targetMemoryUtilizationPercentage" -}}
  {{- end -}}
{{- end -}}
{{- /* API PDB drain-deadlock & mutual exclusion checks (int + percentage) */ -}}
{{- if .Values.podDisruptionBudget.enabled -}}
  {{- $hasMin := not (kindIs "invalid" .Values.podDisruptionBudget.minAvailable) -}}
  {{- $hasMax := not (kindIs "invalid" .Values.podDisruptionBudget.maxUnavailable) -}}
  {{- if and $hasMin $hasMax -}}
    {{- fail "podDisruptionBudget cannot specify both minAvailable and maxUnavailable" -}}
  {{- end -}}
  {{- if and (not $hasMin) (not $hasMax) -}}
    {{- fail "podDisruptionBudget.enabled=true requires either minAvailable or maxUnavailable" -}}
  {{- end -}}
  {{- $effMinReplicas := int .Values.replicaCount -}}
  {{- if .Values.autoscaling.enabled -}}
    {{- $effMinReplicas = int .Values.autoscaling.minReplicas -}}
  {{- end -}}
  {{- if $hasMin -}}
    {{- if kindIs "string" .Values.podDisruptionBudget.minAvailable -}}
      {{- $pct := atoi (trimSuffix "%" .Values.podDisruptionBudget.minAvailable) -}}
      {{- $minRequired := div (add (mul $pct $effMinReplicas) 99) 100 -}}
      {{- if ge $minRequired $effMinReplicas -}}
        {{- fail (printf "podDisruptionBudget.minAvailable (%s => %d of %d replicas) allows 0 disruptions and blocks voluntary node drains" .Values.podDisruptionBudget.minAvailable $minRequired $effMinReplicas) -}}
      {{- end -}}
    {{- else if ge (int .Values.podDisruptionBudget.minAvailable) $effMinReplicas -}}
      {{- fail (printf "podDisruptionBudget.minAvailable (%d) must be strictly less than effective replica count (%d) to prevent voluntary node drain deadlocks" (int .Values.podDisruptionBudget.minAvailable) $effMinReplicas) -}}
    {{- end -}}
  {{- end -}}
  {{- if $hasMax -}}
    {{- if kindIs "string" .Values.podDisruptionBudget.maxUnavailable -}}
      {{- $pct := atoi (trimSuffix "%" .Values.podDisruptionBudget.maxUnavailable) -}}
      {{- if eq $pct 0 -}}
        {{- fail "podDisruptionBudget.maxUnavailable (0%) allows 0 disruptions and blocks voluntary node drains" -}}
      {{- end -}}
    {{- else if le (int .Values.podDisruptionBudget.maxUnavailable) 0 -}}
      {{- fail "podDisruptionBudget.maxUnavailable must be >= 1 to avoid blocking voluntary node drains" -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- /* Elasticsearch multi-node PDB quorum protection */ -}}
{{- if and .Values.elasticsearch.enabled .Values.elasticsearch.podDisruptionBudget.enabled -}}
  {{- $esReplicas := int .Values.elasticsearch.replicas -}}
  {{- if lt $esReplicas 3 -}}
    {{- fail (printf "elasticsearch.podDisruptionBudget.enabled=true requires elasticsearch.replicas >= 3 (current: %d)" $esReplicas) -}}
  {{- end -}}
  {{- $maxSafe := div (sub $esReplicas 1) 2 -}}
  {{- $esMaxUnavail := .Values.elasticsearch.podDisruptionBudget.maxUnavailable -}}
  {{- if kindIs "invalid" $esMaxUnavail -}}
    {{- fail "elasticsearch.podDisruptionBudget.maxUnavailable is required when enabled" -}}
  {{- else if kindIs "string" $esMaxUnavail -}}
    {{- $pct := atoi (trimSuffix "%" $esMaxUnavail) -}}
    {{- $allowed := div (add (mul $pct $esReplicas) 99) 100 -}}
    {{- if or (lt $allowed 1) (gt $allowed $maxSafe) -}}
      {{- fail (printf "elasticsearch.podDisruptionBudget.maxUnavailable (%s => %d of %d nodes) must allow between 1 and %d unavailable nodes to preserve quorum" $esMaxUnavail $allowed $esReplicas $maxSafe) -}}
    {{- end -}}
  {{- else if or (lt (int $esMaxUnavail) 1) (gt (int $esMaxUnavail) $maxSafe) -}}
    {{- fail (printf "elasticsearch.podDisruptionBudget.maxUnavailable (%d) must be between 1 and %d for %d Elasticsearch replicas to preserve quorum" (int $esMaxUnavail) $maxSafe $esReplicas) -}}
  {{- end -}}
{{- end -}}
{{- /* PostgreSQL connection pool sizing vs max_connections */ -}}
{{- if .Values.postgresql.enabled -}}
  {{- $effMaxReplicas := int .Values.replicaCount -}}
  {{- if .Values.autoscaling.enabled -}}
    {{- $effMaxReplicas = int .Values.autoscaling.maxReplicas -}}
  {{- end -}}
  {{- $totalConns := mul $effMaxReplicas (int .Values.config.postgres.maxConns) -}}
  {{- $pgMaxConns := int .Values.postgresql.config.maxConnections -}}
  {{- if ge $totalConns $pgMaxConns -}}
    {{- fail (printf "total API PostgreSQL connections (%d replicas * %d config.postgres.maxConns = %d) must be strictly less than postgresql.config.maxConnections (%d) to prevent connection exhaustion (INV-AUTH-007)" $effMaxReplicas (int .Values.config.postgres.maxConns) $totalConns $pgMaxConns) -}}
  {{- end -}}
{{- end -}}
{{- /* Elasticsearch disk watermarks ordering (low < high < floodStage) */ -}}
{{- if and .Values.elasticsearch.enabled .Values.elasticsearch.diskWatermarks -}}
  {{- $wmLow := atoi (trimSuffix "%" .Values.elasticsearch.diskWatermarks.low) -}}
  {{- $wmHigh := atoi (trimSuffix "%" .Values.elasticsearch.diskWatermarks.high) -}}
  {{- $wmFlood := atoi (trimSuffix "%" .Values.elasticsearch.diskWatermarks.floodStage) -}}
  {{- if not (and (lt $wmLow $wmHigh) (lt $wmHigh $wmFlood)) -}}
    {{- fail (printf "elasticsearch.diskWatermarks must satisfy low (%s) < high (%s) < floodStage (%s)" .Values.elasticsearch.diskWatermarks.low .Values.elasticsearch.diskWatermarks.high .Values.elasticsearch.diskWatermarks.floodStage) -}}
  {{- end -}}
{{- end -}}
{{- /* Elasticsearch multi-node, TLS, and external URL/NetworkPolicy checks */ -}}
{{- if .Values.elasticsearch.enabled -}}
  {{- if and (not .Values.elasticsearch.security.enabled) (or .Values.elasticsearch.security.httpTls.enabled .Values.elasticsearch.security.transportTls.enabled) -}}
    {{- fail "elasticsearch.security.httpTls.enabled and elasticsearch.security.transportTls.enabled require elasticsearch.security.enabled=true" -}}
  {{- end -}}
  {{- if and .Values.elasticsearch.security.transportTls.enabled (not .Values.elasticsearch.security.transportTls.existingSecret) -}}
    {{- fail "elasticsearch.security.transportTls.existingSecret is required when elasticsearch.security.transportTls.enabled=true" -}}
  {{- end -}}
  {{- if and .Values.elasticsearch.security.httpTls.enabled (not .Values.elasticsearch.security.httpTls.existingSecret) -}}
    {{- fail "elasticsearch.security.httpTls.existingSecret is required when elasticsearch.security.httpTls.enabled=true" -}}
  {{- end -}}
  {{- if eq .Values.elasticsearch.discoveryType "multi-node" -}}
    {{- if lt (int .Values.elasticsearch.replicas) 3 -}}
      {{- fail "elasticsearch.discoveryType=multi-node requires elasticsearch.replicas >= 3 for master quorum fault tolerance" -}}
    {{- end -}}
    {{- if and .Values.elasticsearch.security.enabled (or (not .Values.elasticsearch.security.transportTls.enabled) (not .Values.elasticsearch.security.transportTls.existingSecret)) -}}
      {{- fail "elasticsearch.security.transportTls.enabled=true and elasticsearch.security.transportTls.existingSecret are required when elasticsearch.discoveryType=multi-node and elasticsearch.security.enabled=true" -}}
    {{- end -}}
  {{- end -}}
{{- else -}}
  {{- if not .Values.elasticsearch.externalUrl -}}
    {{- fail "elasticsearch.externalUrl is required when elasticsearch.enabled is false" -}}
  {{- end -}}
  {{- $_ := include "findline.externalElasticsearchPorts" . -}}
  {{- $esCidrs := .Values.networkPolicy.externalElasticsearchCIDRs | default list -}}
  {{- $esExcepts := .Values.networkPolicy.externalElasticsearchExceptCIDRs | default list -}}
  {{- if and .Values.networkPolicy.enabled (gt (len $esCidrs) 1) (gt (len $esExcepts) 0) -}}
    {{- fail "networkPolicy.externalElasticsearchExceptCIDRs cannot be combined with multiple externalElasticsearchCIDRs; use networkPolicy.externalElasticsearchTo with per-cidr ipBlock.except" -}}
  {{- end -}}
  {{- if and .Values.networkPolicy.enabled (eq (len $esCidrs) 0) (eq (len (.Values.networkPolicy.externalElasticsearchTo | default list)) 0) -}}
    {{- fail "networkPolicy.externalElasticsearchCIDRs or networkPolicy.externalElasticsearchTo is required when elasticsearch.enabled=false and networkPolicy.enabled=true" -}}
  {{- end -}}
{{- end -}}
{{- /* NetworkPolicy fail-closed API ingress guard (ARCH-003) */ -}}
{{- if and .Values.networkPolicy.enabled (not .Values.networkPolicy.allowAllApiIngress) (eq (len (.Values.networkPolicy.apiIngressFrom | default list)) 0) -}}
  {{- fail "networkPolicy.apiIngressFrom must not be empty when networkPolicy.enabled=true unless networkPolicy.allowAllApiIngress=true" -}}
{{- end -}}
{{- /* PostgreSQL TLS guard (ARCH-009) */ -}}
{{- if and ((.Values.postgresql.tls).enabled) (not (.Values.postgresql.tls).existingSecret) -}}
  {{- fail "postgresql.tls.existingSecret is required when postgresql.tls.enabled=true" -}}
{{- end -}}
{{- /* External PostgreSQL checks */ -}}
{{- if not .Values.postgresql.enabled -}}
  {{- $extPgHost := trim ((.Values.postgresql.external).host | default "") -}}
  {{- if and (not .Values.secrets.existingSecret) (eq $extPgHost "") -}}
    {{- fail "postgresql.external.host or secrets.existingSecret is required when postgresql.enabled is false" -}}
  {{- end -}}
  {{- $pgCidrs := .Values.networkPolicy.externalPostgresqlCIDRs | default list -}}
  {{- $pgExcepts := .Values.networkPolicy.externalPostgresqlExceptCIDRs | default list -}}
  {{- if and .Values.networkPolicy.enabled (gt (len $pgCidrs) 1) (gt (len $pgExcepts) 0) -}}
    {{- fail "networkPolicy.externalPostgresqlExceptCIDRs cannot be combined with multiple externalPostgresqlCIDRs; use networkPolicy.externalPostgresqlTo with per-cidr ipBlock.except" -}}
  {{- end -}}
  {{- if and .Values.networkPolicy.enabled (eq (len $pgCidrs) 0) (eq (len (.Values.networkPolicy.externalPostgresqlTo | default list)) 0) -}}
    {{- fail "networkPolicy.externalPostgresqlCIDRs or networkPolicy.externalPostgresqlTo is required when postgresql.enabled=false and networkPolicy.enabled=true" -}}
  {{- end -}}
{{- end -}}
{{- end }}

{{/*
ServiceAccount names
*/}}
{{- define "findline.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "findline.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "findline.postgresServiceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- include "findline.postgresFullname" . }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "findline.elasticsearchServiceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- include "findline.elasticsearchFullname" . }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Secret name
*/}}
{{- define "findline.secretName" -}}
{{- if .Values.secrets.existingSecret }}
{{- .Values.secrets.existingSecret }}
{{- else }}
{{- include "findline.fullname" . }}
{{- end }}
{{- end }}

{{/*
Resolved Elasticsearch URL (single primary URL or externalUrl)
*/}}
{{- define "findline.elasticsearchUrl" -}}
{{- if and (not .Values.elasticsearch.enabled) .Values.elasticsearch.externalUrl -}}
{{- .Values.elasticsearch.externalUrl -}}
{{- else -}}
{{- $scheme := "http" -}}
{{- if and .Values.elasticsearch.security.enabled .Values.elasticsearch.security.httpTls.enabled -}}
  {{- $scheme = "https" -}}
{{- end -}}
{{- printf "%s://%s:%d" $scheme (include "findline.elasticsearchFullname" .) (int .Values.elasticsearch.service.port) -}}
{{- end -}}
{{- end }}

{{/*
Resolved Elasticsearch CA cert secret name & key for findline-api (FINDLINE_ES_CA_CERT_FILE)
*/}}
{{- define "findline.esCaCertSecretName" -}}
{{- if and .Values.elasticsearch.enabled .Values.elasticsearch.security.enabled .Values.elasticsearch.security.httpTls.enabled .Values.elasticsearch.security.httpTls.existingSecret -}}
{{- .Values.elasticsearch.security.httpTls.existingSecret -}}
{{- else if .Values.elasticsearch.caCert.existingSecret -}}
{{- .Values.elasticsearch.caCert.existingSecret -}}
{{- end -}}
{{- end }}

{{- define "findline.esCaCertFileName" -}}
{{- if and .Values.elasticsearch.enabled .Values.elasticsearch.security.enabled .Values.elasticsearch.security.httpTls.enabled .Values.elasticsearch.security.httpTls.existingSecret -}}
{{- .Values.elasticsearch.security.httpTls.caCertFile -}}
{{- else -}}
{{- .Values.elasticsearch.caCert.caCertFile | default "ca.crt" -}}
{{- end -}}
{{- end }}
