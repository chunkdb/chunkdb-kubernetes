#!/usr/bin/env bash
# Tests a restore with the operator in a kind cluster with three workers: a client writes one block after another to a
# group, a backup is made meanwhile, and the group is lost with all its volumes. A new group with the same name begins with
# the backup, while the operator is killed. It must have every write that was acknowledged before the backup began, no
# later one without those before it, new passwords, and nothing of the identity of the old group.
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
namespace=chunkdb-restore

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
        kube get all,pvc,poddisruptionbudgets -o wide >&2 || true
        kube get events --sort-by=.lastTimestamp >&2 || true
        for pod in $(kube get pods -o name); do
            echo "--- $pod" >&2
            kube logs "$pod" --all-containers --tail=60 >&2 || true
            kube logs "$pod" --all-containers --previous --tail=60 >&2 || true
        done
        kube exec client -- sh -c 'tail -n 20 /tmp/errors' >&2 || true
        kubectl -n "$operators" logs -l app.kubernetes.io/instance=operator --prefix --tail=300 >&2 || true
    fi
    rm -rf "$work"
}
work=$(mktemp -d)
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
        sleep 1
    done
}

status() { kube get chunkdbgroup world -o json | jq -r ".status$1"; }
condition() { [[ $(status "| .conditions[]? | select(.type == \"$1\") | .status" 2>/dev/null) == "$2" ]]; }
leader() { status '.leader // empty'; }
healthy() { [[ $(status '.operation // empty') == "" && $(status '.bootstrap // empty') == "" ]] && condition Available True && condition Healthy True; }
asks() { [[ $(status '| .conditions[]? | select(.type == "NeedsDecision" and .status == "True") | .reason' 2>/dev/null) == "$1" ]]; }
exists() { kube get "$1" > /dev/null 2>&1; }
gone() { ! exists "$1"; }
last_backup() { [[ $(status '.lastBackup.name // empty') == group-"$(status .groupID)"/* ]]; }
kill_operators() { kubectl -n "$operators" delete pods --all --grace-period=0 --force; }
password_of() { kube get secret "$1" -o json | jq -r '.data.password | @base64d'; }

member_cli() {
    local member=$1
    shift
    kube exec client -- chunk-cli --uri "chunks://admin@$member-0.world-members.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt "$@"
}
answers() { member_cli "$(leader)" "SHOW REPLICATION GROUP" > /dev/null 2>&1; }

# The number of the last acknowledged write. Repeats a failed read, because it says nothing about the writes.
acknowledged() {
    local number attempt
    for attempt in {1..30}; do
        if number=$(kube exec client -- cat /tmp/acknowledged 2>/dev/null) && [[ $number =~ ^[1-9][0-9]*$ ]]; then
            echo "$number"
            return
        fi
        sleep 2
    done
    echo "cannot read the acknowledged writes after $attempt attempts" >&2
    return 1
}
wrote_until() {
    local now
    now=$(acknowledged) || exit 1
    ((now >= $1))
}
stopped_writing() { kube exec client -- test -e /tmp/stopped; }
# The number and the sum of the blocks on a member.
blocks() { member_cli "$1" "AGGREGATE BLOCKS 1 0 TO $((after + 100)) 0 FROM numbers COUNT(*), SUM(n)" | sed -n 's/^.*= //p' | paste -sd ' ' -; }

apply_group() {
    kube apply -f - <<EOF
apiVersion: chunkdb.eventvoid.dev/v1beta1
kind: ChunkdbGroup
metadata: {name: world}
spec:
  image: $image
  storage: {size: 1Gi}
  volumes: {onDelete: Delete}
  backup: {schedule: "0 0 1 1 *", destination: {claimName: backups}}
$1
EOF
}

# A new pod takes the present password from the Secret.
start_client() {
    kube delete pod client --ignore-not-found --wait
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
}

step "install the operator"
kubectl create namespace "$operators"
kubectl create namespace "$namespace"
helm install operator charts/chunkdb-operator --namespace "$operators" --wait --timeout 3m \
    --set image.repository="${operator_image%:*}" --set image.tag="${operator_image##*:}" --set watchNamespaces="{$namespace}"

kube apply -f - <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: backups}
spec:
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
EOF

step "create a group, and write all the time"
apply_group ""
eventually 400 "a healthy group" healthy
group=$(status .groupID)
identities=$(status '.members | map(.identity) | join(" ")')
start_client
kube exec client -- chunk-cli --uri "chunks://admin@world-leader.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt --managed \
    "CREATE TABLE numbers (n u32) CHUNK 16 x 16"
kube exec -i client -- sh -c 'cat > /tmp/write.sh' <<EOF
# A write that finds no leader for 30 seconds fails. No single step here may take the writes away for so long.
n=1
while [ ! -e /tmp/stop ]; do
    if chunk-cli --uri chunks://admin@world.$namespace.svc:4242/ --tls-ca /run/ca/ca.crt --managed \\
        --id "\$(cat /proc/sys/kernel/random/uuid)" --retry-id 30s "SET BLOCK \$n 0 IN numbers n = \$n" > /dev/null 2>> /tmp/errors; then
        echo "\$n" > /tmp/acknowledged.new
        mv /tmp/acknowledged.new /tmp/acknowledged
        n=\$((n + 1))
    else
        echo "write \$n failed" >> /tmp/failed
        sleep 1
    fi
done
touch /tmp/stopped
EOF
kube exec client -- sh -c 'nohup sh /tmp/write.sh > /dev/null 2>&1 &'
eventually 60 "the first writes" wrote_until 20
(umask 077; head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n') > "$work/reader.password"
kube exec -i client -- sh -c 'umask 077; cat > /tmp/reader.password' < "$work/reader.password"
member_cli "$(leader)" --new-password-file /tmp/reader.password "CREATE USER reader PASSWORD"

step "back up while the client writes"
eventually 60 "the CronJob for backups" exists cronjob/world-backup
before=$(acknowledged)
kube create job backup-now --from=cronjob/world-backup
kube wait job/backup-now --for=condition=complete --timeout=5m
eventually 60 "the backup in the status" last_backup
backup=$(status .lastBackup.name)
eventually 60 "writes after the backup" wrote_until "$(($(acknowledged) + 5))"
kube exec client -- touch /tmp/stop
eventually 60 "the end of the writes" stopped_writing
after=$(acknowledged)
for name in admin operator probe monitor backup; do password_of "world-$name" > "$work/$name.old"; done

step "lose the group with all volumes, and restore under the same name"
kube delete chunkdbgroup world --timeout=5m
for number in 0 1 2; do eventually 180 "no claim of world-$number" gone "pvc/world-$number-data"; done
apply_group "  restoreFrom: {name: $backup, source: {claimName: backups}}"
eventually 60 "a question about the old Secrets" asks OldSecrets
gone job/world-restore || fail "the restore began with the old passwords"
kube delete secret world-admin world-operator world-probe world-monitor world-backup world-peer
eventually 120 "the restore job" exists job/world-restore
kill_operators
eventually 300 "the first server" exists statefulset/world-0
kill_operators
eventually 600 "a healthy group" healthy
eventually 60 "no restore job" gone job/world-restore

step "the group is a new one"
if [[ $(status .groupID) == "$group" ]]; then fail "the group has the ID of the old one"; fi
for identity in $(status '.members | map(.identity) | join(" ")'); do
    if [[ " $identities " == *" $identity "* ]]; then fail "the identity $identity is of the old group"; fi
done
for name in admin operator probe monitor backup; do
    if [[ $(password_of "world-$name") == "$(cat "$work/$name.old")" ]]; then fail "the user of world-$name has its old password"; fi
done
kube exec -i client -- sh -c 'umask 077; cat > /tmp/admin.old' < "$work/admin.old"
if member_cli "$(leader)" --password-file /tmp/admin.old PING > /dev/null 2>&1; then fail "the old password of admin works"; fi
start_client
eventually 60 "the new password of admin works" answers
kube exec -i client -- sh -c 'umask 077; cat > /tmp/reader.password' < "$work/reader.password"
kube exec client -- env -u CHUNKDB_PASSWORD chunk-cli --uri "chunks://reader@$(leader)-0.world-members.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt \
    --password-file /tmp/reader.password PING

step "it has every write from before the backup"
read -r count sum <<< "$(blocks "$(leader)")"
if ((count < before || count > after + 1)); then fail "$count blocks, but $before were acknowledged before the backup and $after in all"; fi
# The client writes one block after another, so a gap changes the sum.
same "the sum of $count blocks" "$sum" "$((count * (count + 1) / 2))"
for member in world-0 world-1 world-2; do
    eventually 120 "$member has the same blocks" eval '[[ $(blocks '"$member"') == "'"$count $sum"'" ]]'
done

step "it takes writes, and its own backups go to another folder"
member_cli "$(leader)" "SET BLOCK 999999 0 IN numbers n = 1"
eventually 60 "the CronJob for backups" exists cronjob/world-backup
kube create job backup-again --from=cronjob/world-backup
kube wait job/backup-again --for=condition=complete --timeout=5m
eventually 60 "the backup in the status" last_backup

step "passed with $count writes, $before of them from before the backup"
