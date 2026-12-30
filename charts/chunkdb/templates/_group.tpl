{{- define "chunkdb.peerSecret" -}}
{{- .Values.group.peerSecret.existingSecret | default (printf "%s-peer" (include "chunkdb.fullname" .)) -}}
{{- end -}}

{{/* The number of servers. */}}
{{- define "chunkdb.members" -}}
{{- if (.Values.group).enabled }}{{ int .Values.group.members }}{{ else }}1{{ end -}}
{{- end -}}

{{- define "chunkdb.membersDomain" -}}
{{ include "chunkdb.membersService" . }}.{{ .Release.Namespace }}.svc
{{- end -}}

{{/* The first lines of a peer secret, as JSON. A member sends the first one and accepts two. */}}
{{- define "chunkdb.peerLines" -}}
{{- $lines := splitList "\n" (. | b64dec | replace "\r\n" "\n") -}}
{{- dict "sent" (index $lines 0) "accepted" (slice $lines 0 (min 2 (len $lines) | int)) | toJson -}}
{{- end -}}

{{/*
Refuses what the chart cannot do. The checks that look into the cluster see nothing if the chart is rendered without access to it.
Then the servers still keep the group safe: they create no group beside another one, and no pod restarts by itself.
*/}}
{{- define "chunkdb.validate" -}}
{{- $root := . -}}
{{- $fullname := include "chunkdb.fullname" . -}}
{{- $group := .Values.group | default dict -}}
{{- $flags := .Values.flags | default dict -}}
{{- if $group.enabled -}}
{{- if not (and $group.members $group.peerSecret $group.probe) -}}
{{- fail "the release has no default values for group, because an older chart made it: use helm upgrade --reset-then-reuse-values" -}}
{{- end -}}
{{- /* A list from a cluster is never empty, also if it has no items. */ -}}
{{- if and (not (and .Values.auth.existingSecret $group.peerSecret.existingSecret)) (not (lookup "apps/v1" "StatefulSet" .Release.Namespace "")) -}}
{{- fail "The chart is rendered without access to the cluster, so each time it would make a new peer secret and a new password, and members with different secrets lose each other. Set group.peerSecret.existingSecret and auth.existingSecret to Secrets of yours. To look at the objects of the chart with access to the cluster, use --dry-run=server." -}}
{{- end -}}
{{- if not .Values.tls.enabled -}}
{{- fail "group.enabled needs tls.enabled, because the members of a group talk to each other only over TLS" -}}
{{- end -}}
{{- if or (not .Values.persistence.enabled) .Values.persistence.existingClaim -}}
{{- fail "group.enabled needs persistence.enabled and no persistence.existingClaim, because each member needs a volume of its own that outlives its pod" -}}
{{- end -}}
{{- range $name := list "read-only" "proxy-protocol" "archive-dir" "archive-command" -}}
{{- $value := get $flags $name -}}
{{- if and (hasKey $flags $name) (not (kindIs "invalid" $value)) (ne (toString $value) "false") (ne (toString $value) "off") -}}
{{- fail (printf "a member of a group cannot use the flag %s" $name) -}}
{{- end -}}
{{- end -}}
{{- $handover := include "chunkdb.flagValue" (get $flags "replication-handover-ms" | default 5000) | int -}}
{{- if lt (mul .Values.terminationGracePeriodSeconds 1000 | int) (add $handover 30000 | int) -}}
{{- fail "terminationGracePeriodSeconds has to be at least 30 seconds longer than the flag replication-handover-ms, or Kubernetes kills a leader that hands over" -}}
{{- end -}}
{{- else -}}
{{- range $name, $value := $flags -}}
{{- if hasPrefix "replication-" $name -}}
{{- fail (printf "the flag %s needs group.enabled" $name) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* Another name would start new servers on empty volumes beside the old ones. */ -}}
{{- $prefix := printf "%s-" .Chart.Name -}}
{{- range (lookup "apps/v1" "StatefulSet" .Release.Namespace "").items -}}
{{- $release := get (.metadata.annotations | default dict) "meta.helm.sh/release-name" -}}
{{- $chart := get (.metadata.labels | default dict) "helm.sh/chart" -}}
{{- if and (eq $release $root.Release.Name) (hasPrefix $prefix $chart) (ne .metadata.name $fullname) -}}
{{- fail (printf "This release runs as %s and would become %s with new, empty volumes. Set fullnameOverride to %s." .metadata.name $fullname .metadata.name) -}}
{{- end -}}
{{- end -}}

{{- $set := lookup "apps/v1" "StatefulSet" .Release.Namespace $fullname -}}
{{- if $set -}}
{{- $annotations := $set.metadata.annotations | default dict -}}
{{- $old := get $annotations "chunkdb.eventvoid.dev/members" -}}
{{- $id := get $annotations "chunkdb.eventvoid.dev/group-id" -}}
{{- if and $group.enabled (not $old) -}}
{{- fail (printf "%s is a standalone server, and an upgrade cannot turn it into a group. The guide has the steps: docs/GROUP.md" $fullname) -}}
{{- end -}}
{{- if and $old (not $group.enabled) -}}
{{- fail (printf "%s is a group, and nothing turns it back into a standalone server. Set group.enabled, for example with --reset-then-reuse-values." $fullname) -}}
{{- end -}}
{{- if $old -}}
{{- if lt (int $group.members) (int $old) -}}
{{- fail (printf "group.members is %s and cannot shrink to %d, because the servers that go would keep their votes" $old (int $group.members)) -}}
{{- end -}}
{{- if and (gt (int $group.members) (int $old)) (not $group.id) -}}
{{- fail "set group.id before you raise group.members, so that the new servers can only join this group" -}}
{{- end -}}
{{- if and $id (not $group.id) -}}
{{- fail (printf "group.id is %s and cannot go. Set it, for example with --reset-then-reuse-values." $id) -}}
{{- end -}}
{{- if and $id (ne $id $group.id) (ne $id $group.replacesID) -}}
{{- fail (printf "group.id is %s and cannot change. If it was wrong, name it in group.replacesID." $id) -}}
{{- end -}}
{{- /* Members with different peer secrets lose each other, so another Secret has to begin with the present line and change after that. */ -}}
{{- range $volume := $set.spec.template.spec.volumes -}}
{{- if and (eq $volume.name "peer") (ne $volume.secret.secretName (include "chunkdb.peerSecret" $root)) -}}
{{- $present := lookup "v1" "Secret" $root.Release.Namespace $volume.secret.secretName -}}
{{- $next := lookup "v1" "Secret" $root.Release.Namespace (include "chunkdb.peerSecret" $root) -}}
{{- $key := base (get (include "chunkdb.oldArgs" $set | fromJson) "--replication-peer-secret-file") -}}
{{- $value := get ($next.data | default dict) $group.peerSecret.key -}}
{{- if not $value -}}
{{- fail (printf "Secret %s has no key %s" (include "chunkdb.peerSecret" $root) $group.peerSecret.key) -}}
{{- end -}}
{{- if get ($present.data | default dict) $key -}}
{{- $a := include "chunkdb.peerLines" (get $present.data $key) | fromJson -}}
{{- $b := include "chunkdb.peerLines" $value | fromJson -}}
{{- if not (and (has $a.sent $b.accepted) (has $b.sent $a.accepted)) -}}
{{- fail (printf "Secret %s has another peer secret than %s, and members with the one would not reach members with the other. Copy the present value first, and change it later as docs/GROUP.md says." (include "chunkdb.peerSecret" $root) $volume.secret.secretName) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- else if and (not $group.enabled) (not .Values.persistence.existingClaim) (lookup "v1" "PersistentVolumeClaim" .Release.Namespace (printf "data-%s-1" $fullname)) -}}
{{- fail (printf "Volume claim data-%s-1 belongs to a group with this name. Set group.enabled, or install under another name." $fullname) -}}
{{- else if and $group.enabled (lookup "v1" "PersistentVolumeClaim" .Release.Namespace (printf "data-%s-%d" $fullname (int $group.members))) -}}
{{- fail (printf "Volume claim data-%s-%d exists, so the group with this name had more than %d members. Set group.members to their number, or delete the claim if no member used it." $fullname (int $group.members) (int $group.members)) -}}
{{- end -}}
{{- end -}}

{{/* The flags and values of the server in a StatefulSet, as JSON. */}}
{{- define "chunkdb.oldArgs" -}}
{{- $found := dict -}}
{{- range $container := .spec.template.spec.containers -}}
{{- if eq $container.name "chunkdb" -}}
{{- $flag := "" -}}
{{- range $arg := $container.args -}}
{{- if $flag }}{{ $_ := set $found $flag $arg }}{{ end -}}
{{- $flag = $arg -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $found -}}
{{- end -}}

{{/* All members get equal flags. While there is no group, the servers agree who creates it, and only after all of them have answered. */}}
{{- define "chunkdb.groupArgs" -}}
{{- $domain := include "chunkdb.membersDomain" . -}}
{{- $peers := list -}}
{{- range $number := until (int .Values.group.members) -}}
{{- $peers = append $peers (printf "chunks://%s-%d.%s:4242/" (include "chunkdb.fullname" $) $number $domain) -}}
{{- end -}}
- --replication-member
- $(POD_NAME)
- --replication-endpoint
- {{ printf "chunks://$(POD_NAME).%s:4242/" $domain | quote }}
- --replication-peers
- {{ join "," $peers | quote }}
- --replication-peer-secret-file
- {{ printf "/run/chunkdb/peer/%s" .Values.group.peerSecret.key | quote }}
- --replication-peer-ca-file
- /run/chunkdb/tls/ca.crt
{{- if .Values.group.id }}
- --replication-group
- {{ .Values.group.id | quote }}
{{- else }}
- --replication-create
{{- end }}
{{- end -}}

{{- define "chunkdb.affinity" -}}
{{- $affinity := deepCopy (.Values.affinity | default dict) -}}
{{- if and (.Values.group).enabled (not (hasKey $affinity "podAntiAffinity")) -}}
{{- $term := dict "topologyKey" "kubernetes.io/hostname" "labelSelector" (dict "matchLabels" (include "chunkdb.selectorLabels" . | fromYaml)) -}}
{{- if eq .Values.group.hosts "Require" -}}
{{- $_ := set $affinity "podAntiAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (list $term)) -}}
{{- else -}}
{{- $_ := set $affinity "podAntiAffinity" (dict "preferredDuringSchedulingIgnoredDuringExecution" (list (dict "weight" 100 "podAffinityTerm" $term))) -}}
{{- end -}}
{{- end -}}
{{- if $affinity -}}{{ toYaml $affinity }}{{- end -}}
{{- end -}}

{{- define "chunkdb.groupNotes" -}}
{{- $fullname := include "chunkdb.fullname" . -}}
{{- $namespace := .Release.Namespace -}}
{{- $user := .Values.auth.adminUser -}}
{{- if .Release.IsUpgrade -}}
The upgrade of the group {{ $fullname }} is prepared, but no member has restarted. If the pods have changed, restart them one after another:

  scripts/restart-group.sh {{ $namespace }} {{ $fullname }}

Do not delete two pods at once. The script waits for each member and stops if one does not come back.
{{- else -}}
A group of {{ .Values.group.members }} servers is installed as {{ $fullname }} in the namespace {{ $namespace }}.

Wait until all members have caught up. helm --wait does not wait for them:

  kubectl -n {{ $namespace }} wait statefulset/{{ $fullname }} --for=jsonpath='{.status.readyReplicas}'={{ .Values.group.members }} --timeout=10m
{{- end }}

Programs in the cluster connect to this address with a client that follows the leader, such as chunk-cli --managed:

  chunks://{{ $user }}@{{ $fullname }}.{{ $namespace }}.svc:{{ .Values.service.port }}/

They need the certificate of the CA, which is ca.crt in the Secret {{ include "chunkdb.tlsSecret" . }}. The first password of {{ $user }}:

  kubectl -n {{ $namespace }} get secret {{ include "chunkdb.adminSecret" . }} -o go-template='{{ printf "{{index .data %q | base64decode}}" .Values.auth.passwordKey }}'

To look at the group from your machine, connect to one member. It names the leader, and only the leader takes writes:

  kubectl -n {{ $namespace }} get secret {{ include "chunkdb.tlsSecret" . }} -o go-template='{{ `{{index .data "ca.crt" | base64decode}}` }}' > ca.crt
  kubectl -n {{ $namespace }} port-forward pod/{{ $fullname }}-0 4242
  chunk-cli --uri chunks://{{ $user }}@localhost:4242/ --tls-ca ca.crt "SHOW REPLICATION GROUP"
{{- if ne .Values.service.type "ClusterIP" }}

WARNING: the Service is open to the outside, but a client there cannot follow the leader. The members name each other by addresses inside the cluster, so writes from outside fail whenever the Service leads to a follower.
{{- end }}
{{- if not .Values.group.id }}

NOW SET group.id. Use the group_id that the last command prints. Until then, a group that loses all its volumes starts again as a new, empty one:

  helm -n {{ $namespace }} upgrade {{ .Release.Name }} CHART --reset-then-reuse-values --set group.id=GROUP_ID
  scripts/restart-group.sh {{ $namespace }} {{ $fullname }}
{{- end }}

Never scale the StatefulSet. The guide docs/GROUP.md says how to upgrade, grow and replace a lost volume.

helm uninstall keeps the volume claims data-{{ $fullname }}-N and the Secrets that the chart made. A new install with the same name and values uses them again.
{{- end -}}

{{/* Where a job finds the server: for a group all members, because any of them can be away. */}}
{{- define "chunkdb.addresses" -}}
{{- if (.Values.group).enabled -}}
{{- $addresses := list -}}
{{- range $number := until (int .Values.group.members) -}}
{{- $addresses = append $addresses (printf "%s-%d.%s:4242" (include "chunkdb.fullname" $) $number (include "chunkdb.membersDomain" $)) -}}
{{- end -}}
{{- join "," $addresses -}}
{{- else -}}
{{- include "chunkdb.podAddress" . -}}
{{- end -}}
{{- end -}}
