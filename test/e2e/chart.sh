#!/usr/bin/env bash
# Tests the chart chunkdb in a kind cluster: install, write, restart, install again on the same volume, read, back up, then TLS with the exporter.
#
# Needs kubectl, helm, jq, openssl, curl and chunk-cli, and two images that the cluster has.
#   CHUNKDB_IMAGE  the server image, default chunkdb:e2e
#   BACKUP_IMAGE   the image with chunkdb-backup, default chunkdb-operator:e2e
#   CHUNK_CLI      the client, default chunk-cli
set -euo pipefail
cd "$(dirname "$0")/../.."

image=${CHUNKDB_IMAGE:-chunkdb:e2e}
backup_image=${BACKUP_IMAGE:-chunkdb-operator:e2e}
cli=${CHUNK_CLI:-chunk-cli}
namespace=chunkdb-e2e
release=world
name=world-chunkdb
claim=data-$name-0
secret=$name-admin

context=$(kubectl config current-context)
if [[ $context != kind-* ]]; then
    echo "The present context is $context. This test runs only in a kind cluster." >&2
    exit 1
fi

work=$(mktemp -d)
forward=
stop_forward() {
    if [[ -n $forward ]]; then
        kill "$forward" 2>/dev/null || true
        wait "$forward" 2>/dev/null || true
        forward=
    fi
}
finish() {
    local status=$?
    stop_forward
    if [[ $status != 0 ]]; then
        echo "--- failed, the state of the cluster:" >&2
        kubectl -n "$namespace" get all,pvc,events >&2 || true
        kubectl -n "$namespace" describe pods >&2 || true
        kubectl -n "$namespace" logs --selector "chunkdb.eventvoid.dev/backup-of=$name" --all-containers --tail=200 >&2 || true
        kubectl -n "$namespace" logs "$name-0" --all-containers --tail=200 >&2 || true
        kubectl -n "$namespace" logs "$name-0" --all-containers --previous --tail=200 >&2 || true
    fi
    rm -rf "$work"
}
trap finish EXIT

step() { echo "--- $*"; }

same() {
    if [[ $2 != "$3" ]]; then
        echo "$1: got '$2', want '$3'" >&2
        exit 1
    fi
}

# The chart as it was before it had backups and groups, to upgrade from its values.
cp -R charts/chunkdb "$work/old-chart"
awk '/^(backup|group):/ {skip = 1; next} /^[^ ]/ {skip = 0} !skip' charts/chunkdb/values.yaml > "$work/old-chart/values.yaml"
chart=charts/chunkdb

install() {
    helm install "$release" "$chart" --namespace "$namespace" --wait --timeout 5m \
        --set image.repository="${image%:*}" --set image.tag="${image##*:}" --set persistence.size=1Gi "$@"
}

password() { kubectl -n "$namespace" get secret "$secret" -o go-template='{{.data.password | base64decode}}'; }
claim_uid() { kubectl -n "$namespace" get pvc "$claim" -o jsonpath='{.metadata.uid}'; }

# The server answers on localhost:14243 afterwards. A new pod needs a new connection.
connect() {
    stop_forward
    kubectl -n "$namespace" port-forward "service/$name" 14243:4242 > "$work/forward.log" 2>&1 &
    forward=$!
    local attempt
    for attempt in {1..30}; do
        if "$cli" "$@" PING > "$work/ping.log" 2>&1; then return; fi
        sleep 1
    done
    echo "no connection after $attempt attempts" >&2
    cat "$work/forward.log" "$work/ping.log" >&2
    exit 1
}

# Runs the backup job once and waits for its end, which is Complete or Failed.
backup_now() {
    kubectl -n "$namespace" create job "$1" --from="cronjob/$name-backup"
    local end=
    for _ in {1..150}; do
        end=$(kubectl -n "$namespace" get job "$1" -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
        case $end in *Complete* | *Failed*) break ;; esac
        sleep 2
    done
    kubectl -n "$namespace" logs "job/$1" --container backup
    if [[ $end != *"$2"* ]]; then
        echo "the job $1 ended as '$end', want $2" >&2
        exit 1
    fi
}

# Runs a shell script on the claim with the backups, in the server image and with the rights of the server.
on_backups() {
    kubectl -n "$namespace" delete pod look --ignore-not-found --wait > /dev/null
    kubectl -n "$namespace" create -f - > /dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: look}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 999, runAsGroup: 999, fsGroup: 999, seccompProfile: {type: RuntimeDefault}}
  containers:
    - name: look
      image: $image
      imagePullPolicy: IfNotPresent
      command: [bash, -euo, pipefail, -c, $(printf '%s' "$1" | jq -Rs .)]
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: backups, mountPath: /backups}]
  volumes: [{name: backups, persistentVolumeClaim: {claimName: backups}}]
EOF
    if ! kubectl -n "$namespace" wait --for=jsonpath='{.status.phase}'=Succeeded --timeout=2m pod/look > /dev/null; then
        kubectl -n "$namespace" logs look >&2
        exit 1
    fi
    kubectl -n "$namespace" logs look
}

plain=(--uri chunk://admin@localhost:14243/ --password-file "$work/admin.password")

kubectl create namespace "$namespace"
# The strictest level of the Pod Security Standards. Kubernetes refuses a pod that breaks it.
kubectl label namespace "$namespace" pod-security.kubernetes.io/enforce=restricted

step "install and write"
install
(umask 077 && password > "$work/admin.password")
connect "${plain[@]}"
"$cli" "${plain[@]}" "CREATE TABLE world (kind u8) CHUNK 16 x 16"
"$cli" "${plain[@]}" "SET BLOCK 1 2 IN world kind = 7"
first_claim=$(claim_uid)

step "restart the pod and read"
kubectl -n "$namespace" delete pod "$name-0" --wait
kubectl -n "$namespace" rollout status "statefulset/$name" --timeout=5m
connect "${plain[@]}"
same "block after a restart" "$("$cli" "${plain[@]}" "GET BLOCK 1 2 FROM world")" "kind = 7"

step "uninstall, install again on the same volume and read"
stop_forward
helm uninstall "$release" --namespace "$namespace" --wait --timeout 5m
kubectl -n "$namespace" wait --for=delete "pod/$name-0" --timeout=3m
same "volume claim after uninstall" "$(claim_uid)" "$first_claim"
chart=$work/old-chart
install
chart=charts/chunkdb
same "volume claim after the second install" "$(claim_uid)" "$first_claim"
same "password after the second install" "$(password)" "$(cat "$work/admin.password")"
connect "${plain[@]}"
same "block after the second install" "$("$cli" "${plain[@]}" "GET BLOCK 1 2 FROM world")" "kind = 7"

step "back up to a claim"
(umask 077 && openssl rand -hex 24 > "$work/backup.password")
"$cli" "${plain[@]}" --new-password-file "$work/backup.password" "CREATE USER backup PASSWORD"
"$cli" "${plain[@]}" "GRANT BACKUP ON * TO backup"
kubectl -n "$namespace" create secret generic backup --from-file=password="$work/backup.password"
kubectl -n "$namespace" create -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: backups}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF
helm upgrade "$release" charts/chunkdb --namespace "$namespace" --reset-then-reuse-values --wait --timeout 5m \
    --set backup.enabled=true --set backup.existingSecret=backup --set backup.existingClaim=backups \
    --set backup.staging.size=1Gi --set backup.retention.keep=2 --set backup.schedule="0 0 1 1 *" \
    --set backup.image.repository="${backup_image%:*}" --set backup.image.tag="${backup_image##*:}"
backup_now backup-1 Complete
backup_now backup-2 Complete
backup_now backup-3 Complete
# Two complete backups stay. Each has the SHA-256 sum of its record, and passes the checks of a restore. One is restored.
on_backups '
    cd /backups/server-*/
    test "$(ls | wc -l)" = 4
    for record in *.json; do
        sum=$(sed -n "s/.*\"sha256\": \"\\([0-9a-f]*\\)\".*/\\1/p" "$record")
        echo "$sum  ${record%.json}.ckst" | sha256sum --check
        chunkdb_restore --check "${record%.json}.ckst"
    done
    chunkdb_restore "${record%.json}.ckst" /tmp/restored
    chunkdb_verify --data-dir /tmp/restored'
kept=$(on_backups 'ls /backups/server-*/')

step "refuse a wrong password and keep the old backups"
kubectl -n "$namespace" create secret generic wrong --from-literal=password=wrong
helm upgrade "$release" charts/chunkdb --namespace "$namespace" --reset-then-reuse-values --wait --timeout 5m --set backup.existingSecret=wrong
backup_now backup-4 Failed
same "backups after a failure" "$(on_backups 'ls /backups/server-*/')" "$kept"
helm upgrade "$release" charts/chunkdb --namespace "$namespace" --reset-then-reuse-values --wait --timeout 5m --set backup.existingSecret=backup

step "upgrade to TLS with the exporter"
(umask 077 && openssl rand -hex 24 > "$work/monitor.password")
"$cli" "${plain[@]}" --new-password-file "$work/monitor.password" "CREATE USER monitor PASSWORD"
"$cli" "${plain[@]}" "GRANT MONITOR ON * TO monitor"
kubectl -n "$namespace" create secret generic monitor --from-file=password="$work/monitor.password"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=chunkdb-e2e \
    -addext "subjectAltName=DNS:localhost,DNS:$name.$namespace.svc,DNS:$name-0.$name-members.$namespace.svc" \
    -keyout "$work/tls.key" -out "$work/tls.crt" 2> "$work/openssl.log"
kubectl -n "$namespace" create secret generic certificate \
    --from-file="$work/tls.crt" --from-file="$work/tls.key" --from-file=ca.crt="$work/tls.crt"
stop_forward
helm upgrade "$release" charts/chunkdb --namespace "$namespace" --reset-then-reuse-values --wait --timeout 5m \
    --set tls.enabled=true --set tls.secretName=certificate --set metrics.enabled=true --set metrics.existingSecret=monitor
kubectl -n "$namespace" rollout status "statefulset/$name" --timeout=5m
encrypted=(--uri chunks://admin@localhost:14243/ --password-file "$work/admin.password" --tls-ca "$work/tls.crt")
connect "${encrypted[@]}"
same "block over TLS" "$("$cli" "${encrypted[@]}" "GET BLOCK 1 2 FROM world")" "kind = 7"
stop_forward
kubectl -n "$namespace" port-forward "pod/$name-0" 14244:14242 > "$work/forward.log" 2>&1 &
forward=$!
up=
for _ in {1..60}; do
    up=$(curl -s http://localhost:14244/metrics | grep '^chunkdb_up ' || true)
    if [[ $up == "chunkdb_up 1" ]]; then break; fi
    sleep 1
done
same "exporter" "$up" "chunkdb_up 1"

step "back up over TLS"
backup_now backup-5 Complete
same "number of files after a backup over TLS" "$(on_backups 'ls /backups/server-*/ | wc -l')" 4

step "refuse a new password for an old volume"
stop_forward
helm uninstall "$release" --namespace "$namespace" --wait --timeout 5m
kubectl -n "$namespace" delete secret "$secret"
if install > "$work/install.log" 2>&1; then
    echo "the chart made a new password for a volume with users" >&2
    exit 1
fi
if ! grep -q "Set auth.existingSecret" "$work/install.log"; then
    cat "$work/install.log" >&2
    exit 1
fi

step "passed"
