#!/usr/bin/env bash
# Tests the operator in a kind cluster with three workers: it creates a group while its own pods are deleted, keeps the
# status and the Services after the loss of a leader, makes backups, and takes the volumes of a deleted group over.
#
# Needs kubectl, helm and jq, and three images that the cluster has.
#   CHUNKDB_IMAGE         the server image, default chunkdb:e2e
#   CHUNKDB_CLIENT_IMAGE  the same image with chunk-cli in it, default chunkdb-client:e2e
#   OPERATOR_IMAGE        the image of the operator, default chunkdb-operator:e2e
set -euo pipefail
cd "$(dirname "$0")/../.."

image=${CHUNKDB_IMAGE:-chunkdb:e2e}
client_image=${CHUNKDB_CLIENT_IMAGE:-chunkdb-client:e2e}
operator_image=${OPERATOR_IMAGE:-chunkdb-operator:e2e}
operators=chunkdb-operators
namespace=chunkdb-managed

context=$(kubectl config current-context)
if [[ $context != kind-* ]]; then
    echo "The present context is $context. This test runs only in a kind cluster." >&2
    exit 1
fi

kube() { kubectl -n "$namespace" "$@"; }
finish() {
    local status=$?
    if [[ $status != 0 ]]; then
        echo "--- failed, the state of the cluster:" >&2
        kube get chunkdbgroups -o yaml >&2 || true
        kube get all,pvc,poddisruptionbudgets,networkpolicies -o wide >&2 || true
        kube get events --sort-by=.lastTimestamp >&2 || true
        for pod in $(kube get pods -o name); do
            echo "--- $pod" >&2
            kube describe "$pod" >&2 || true
            kube logs "$pod" --all-containers --tail=60 >&2 || true
            kube logs "$pod" --all-containers --previous --tail=60 >&2 || true
        done
        kubectl -n "$operators" get pods -o wide >&2 || true
        kubectl -n "$operators" logs -l app.kubernetes.io/instance=operator --prefix --tail=200 >&2 || true
    fi
}
trap finish EXIT

step() { echo "--- $(date -u +%T) $*"; }
fail() { echo "$*" >&2; exit 1; }
same() { if [[ $2 != "$3" ]]; then fail "$1: got '$2', want '$3'"; fi; }

# Repeats a check until it passes: eventually SECONDS TEXT COMMAND...
eventually() {
    local deadline=$((SECONDS + $1)) text=$2
    shift 2
    until "$@"; do
        if ((SECONDS >= deadline)); then fail "not within the time: $text"; fi
        sleep 2
    done
}

status() { kube get chunkdbgroup world -o json | jq -r ".status$1"; }
condition() { [[ $(status "| .conditions[]? | select(.type == \"$1\") | .status" 2>/dev/null) == "$2" ]]; }
healthy() { condition Available True && condition Healthy True && condition NeedsDecision False; }
founder_known() { [[ $(status '.bootstrap.founder // empty' 2>/dev/null) == world-0 ]]; }
members_exist() { [[ $(kube get statefulsets -o name | wc -l) -ge $1 ]]; }
leader() { status '.leader // empty'; }
other_leader() { [[ -n $(leader) && $(leader) != "$1" ]]; }
# The pods behind a Service, by name.
behind() { kube get endpointslices -l "kubernetes.io/service-name=$1" -o json | jq -r '[.items[].endpoints[]? | select(.conditions.ready) | .targetRef.name] | sort | join(" ")'; }
serves() { [[ $(behind "$1") == "$2" ]]; }
schedules_backups() { kube get cronjob world-backup > /dev/null 2>&1; }
last_backup() { [[ $(status '.lastBackup.name // empty') == group-"$(status .groupID)"/* ]]; }
leads_service() { [[ -n $(leader) && $(behind world-leader) == "$(leader)-0" ]]; }
pods_gone() { [[ -z $(kube get pods -l chunkdb.eventvoid.dev/group=world -o name) ]]; }
claims() { kube get pvc -l chunkdb.eventvoid.dev/group=world -o jsonpath='{.items[*].metadata.uid}'; }
claims_gone() { [[ -z $(claims) ]]; }
holder() { kubectl -n "$operators" get lease chunkdb-operator -o jsonpath='{.spec.holderIdentity}'; }
holder_changed() { [[ -n $(holder) && $(holder) != "$1" ]]; }

cli() {
    kube exec client -- chunk-cli --uri "chunks://admin@world-leader.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt --managed "$@"
}
answers() { cli "SHOW REPLICATION GROUP" > /dev/null 2>&1; }
write() { cli --id "$(cat /proc/sys/kernel/random/uuid)" --retry-id 30s "SET BLOCK $1 0 IN numbers n = $1" > /dev/null; }
check_blocks() { same "blocks" "$(cli "AGGREGATE BLOCKS 1 0 TO 100 0 FROM numbers COUNT(*)")" "count(*) = $1"; }

apply_group() {
    kube apply -f - <<EOF
apiVersion: chunkdb.eventvoid.dev/v1beta1
kind: ChunkdbGroup
metadata: {name: world}
spec:
  image: $image
  storage: {size: 1Gi}
  volumes: {onDelete: $1}
EOF
}

step "install the operator"
kubectl create namespace "$operators"
kubectl create namespace "$namespace"
for name in "$operators" "$namespace"; do
    kubectl label namespace "$name" pod-security.kubernetes.io/enforce=restricted
done
helm install operator charts/chunkdb-operator --namespace "$operators" --wait --timeout 3m \
    --set image.repository="${operator_image%:*}" --set image.tag="${operator_image##*:}" --set watchNamespaces="{$namespace}"

step "create a group, and delete the operator three times meanwhile"
apply_group Retain
eventually 60 "the operator knows the founder" founder_known
kubectl -n "$operators" delete pods --all --grace-period=0 --force
eventually 120 "the StatefulSet of the founder" members_exist 1
kubectl -n "$operators" delete pods --all --grace-period=0 --force
eventually 300 "all StatefulSets" members_exist 3
kubectl -n "$operators" delete pods --all
eventually 400 "a healthy group" healthy
same "members" "$(status '.members | map(.name) | join(" ")')" "world-0 world-1 world-2"
same "failures tolerated" "$(status .failuresTolerated)" 1
same "claims" "$(claims | wc -w | tr -d ' ')" 3
group=$(status .groupID)
eventually 60 "the Service of the leader" leads_service
eventually 60 "the Service of all members" serves world "world-0-0 world-1-0 world-2-0"
same "minAvailable" "$(kube get poddisruptionbudget world -o jsonpath='{.spec.minAvailable}')" 2

step "write"
kube apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata: {name: client}
spec:
  terminationGracePeriodSeconds: 1
  securityContext: {runAsNonRoot: true, runAsUser: 999, runAsGroup: 999, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: client
      image: $client_image
      command: [sleep, infinity]
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      env:
        - name: CHUNKDB_PASSWORD
          valueFrom: {secretKeyRef: {name: world-admin, key: password}}
      volumeMounts:
        - {name: ca, mountPath: /run/ca, readOnly: true}
  volumes:
    - name: ca
      configMap: {name: world-ca}
EOF
kube wait pod/client --for=condition=Ready --timeout=2m
eventually 60 "a connection to the leader" answers
cli "CREATE TABLE numbers (n u32) CHUNK 16 x 16"
for number in {1..10}; do write "$number"; done
check_blocks 10

step "delete the pod of the leader"
old=$(leader)
kube delete pod "$old-0"
eventually 90 "another leader in the status" other_leader "$old"
eventually 60 "the Service of the new leader" leads_service
eventually 60 "a connection to the leader" answers
for number in {11..20}; do write "$number"; done
eventually 300 "a healthy group" healthy
check_blocks 20

step "back up to a claim, and restore into an empty volume"
kube apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: backups}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF
kube patch chunkdbgroup world --type=merge -p '{"spec": {"backup": {"schedule": "0 0 1 1 *", "destination": {"claimName": "backups"}}}}'
eventually 60 "the CronJob for backups" schedules_backups
kube create job backup-now --from=cronjob/world-backup
kube wait job/backup-now --for=condition=complete --timeout=5m
eventually 60 "the backup in the status" last_backup
eventually 60 "the condition for backups" condition BackupRecent True
backup=$(status .lastBackup.name)
kube apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata: {name: restore}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  hostname: other-0-0
  securityContext: {runAsNonRoot: true, runAsUser: 999, runAsGroup: 999, fsGroup: 999, seccompProfile: {type: RuntimeDefault}}
  initContainers:
    - name: install
      image: $operator_image
      command: [/chunkdb-restore, install, /tools/chunkdb-restore]
      securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: tools, mountPath: /tools}]
  containers:
    - name: restore
      image: $image
      command: [bash, -euc]
      args:
        - |
          for _ in 1 2; do
              /tools/chunkdb-restore run --name "$backup" --dir /backups --data-dir /restored/data --require-host other-0-0 \
                  --admin-user admin --admin-password-file /run/admin/password
          done
          chunkdb_verify --data-dir /restored/data
          test -z "\$(find /backups -name '*.hold')"
      securityContext: {allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: {drop: [ALL]}}
      volumeMounts:
        - {name: tools, mountPath: /tools, readOnly: true}
        - {name: backups, mountPath: /backups}
        - {name: restored, mountPath: /restored}
        - {name: admin, mountPath: /run/admin, readOnly: true}
  volumes:
    - {name: tools, emptyDir: {}}
    - {name: restored, emptyDir: {}}
    - {name: backups, persistentVolumeClaim: {claimName: backups}}
    - {name: admin, secret: {secretName: world-admin, defaultMode: 0440}}
EOF
if ! kube wait pod/restore --for=jsonpath='{.status.phase}'=Succeeded --timeout=3m; then
    kube logs restore >&2
    exit 1
fi
kube logs restore

step "the other replica of the operator takes over"
kubectl -n "$operators" rollout status deployment/operator-chunkdb-operator --timeout=3m
eventually 60 "a replica has the lease" holder_changed ""
old=$(holder)
kubectl -n "$operators" delete pod "${old%%_*}" --grace-period=0 --force
eventually 90 "another replica has the lease" holder_changed "$old"
old=$(leader)
kube delete pod "$old-0"
eventually 90 "another leader in the status" other_leader "$old"
eventually 300 "a healthy group" healthy

step "delete the resource, and make it again"
before=$(claims)
kube delete chunkdbgroup world --timeout=5m
eventually 180 "all pods are gone" pods_gone
same "claims" "$(claims)" "$before"
apply_group Retain
eventually 400 "a healthy group" healthy
same "group" "$(status .groupID)" "$group"
same "claims" "$(claims)" "$before"
eventually 60 "the Service of the leader" leads_service
eventually 60 "a connection to the leader" answers
check_blocks 20

step "no password in the status, the events or the logs"
# Each command stands alone, because the shell ignores a failure inside a list of a for loop.
objects=$(kube get chunkdbgroups,events,statefulsets,configmaps,cronjobs,jobs -o yaml)
logs=$(kubectl -n "$operators" logs -l app.kubernetes.io/instance=operator --tail=-1)
values=$(kube get secrets -l chunkdb.eventvoid.dev\/group=world -o json |
    jq -r '.items[].data | (.password, .secret) | select(. != null) | @base64d')
same "values in the Secrets" "$(wc -l <<< "$values" | tr -d ' ')" 6
if [[ $objects != *world-0* || -z $logs ]]; then fail "there is nothing to search"; fi
while read -r value; do
    if grep -qF -- "$value" <<< "$objects$logs"; then fail "a password or the peer secret is visible"; fi
done <<< "$values"

step "delete the group with its volumes"
apply_group Delete
kube delete chunkdbgroup world --timeout=5m
eventually 180 "all claims are gone" claims_gone

step "passed"
