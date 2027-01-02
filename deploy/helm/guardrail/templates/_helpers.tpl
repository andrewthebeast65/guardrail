{{- define "guardrail.fullname" -}}
{{- if contains "guardrail" .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-guardrail" (.Release.Name | trunc 30 | trimSuffix "-") -}}
{{- end -}}
{{- end -}}

{{- define "guardrail.selector" -}}
app.kubernetes.io/name: guardrail
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "guardrail.labels" -}}
app.kubernetes.io/part-of: guardrail
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "guardrail.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: { drop: [ALL] }
{{- end -}}

{{/* The platform's config file: .Values.config, the paths this chart decides, and the demo services. */}}
{{- define "guardrail.config" -}}
{{- $config := deepCopy .Values.config -}}
{{- range list "policy" "workdir" "control_host" "control_port" -}}
{{- if hasKey $config . -}}{{- fail (printf "config.%s is set by the chart" .) -}}{{- end -}}
{{- end -}}
{{- $services := $config.services | default list -}}
{{- if .Values.demo.enabled -}}
{{- $name := include "guardrail.fullname" . -}}
{{- $git := .Values.demo.git -}}
{{- $services = concat $services (list
      (dict "name" "checkout" "url" (printf "http://%s-checkout:8080" $name)
            "git" (dict "url" $git.url "branch" $git.branch "subdir" "demo_service"))
      (dict "name" "storefront" "url" (printf "http://%s-storefront:8080" $name) "depends_on" (list "checkout")
            "git" (dict "url" $git.url "branch" $git.branch "subdir" "storefront_service"))) -}}
{{- end -}}
{{- if not $services -}}{{- fail "nothing to monitor: list config.services, or set demo.enabled=true" -}}{{- end -}}
{{- $_ := set $config "services" $services -}}
{{- $_ := set $config "policy" "policy.yaml" -}}
{{- $_ := set $config "workdir" "/data" -}}
{{- $_ := set $config "control_host" "127.0.0.1" -}}
{{- $_ := set $config "control_port" 8100 -}}
{{- toYaml $config -}}
{{- end -}}

{{- define "guardrail.policy" -}}
{{- toYaml (mergeOverwrite (.Files.Get "files/policy.yaml" | fromYaml) (deepCopy .Values.policy)) -}}
{{- end -}}
