#!/usr/bin/env bash
# Tests the operator while the members of a group change, in a kind cluster with three workers: it grows a group from
# three to five members and shrinks it again, replaces a member whose claim is deleted, and replaces the leader. A client
# writes one block after another all the time, and the operator is killed in the middle of each change. At the end every
# member must have every acknowledged write.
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
namespace=chunkdb-members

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
        sleep 1
    done
}

status() { kube get chunkdbgroup world -o json | jq -r ".status$1"; }
condition() { [[ $(status "| .conditions[]? | select(.type == \"$1\") | .status" 2>/dev/null) == "$2" ]]; }
voters() { status '.members | map(select(.voter) | .name) | join(" ")' 2>/dev/null; }
leader() { status '.leader // empty'; }
# A group is done when it has these voters, no work is open, and all of them keep up.
settled() { [[ $(voters) == "$1" && $(status '.operation // empty') == "" ]] && condition Available True && condition Healthy True; }
operation() { [[ $(status '.operation.kind // empty') == "$1" ]]; }
exists() { kube get "$1" > /dev/null 2>&1; }
kill_operators() { kubectl -n "$operators" delete pods --all --grace-period=0 --force; }
min_available() { kube get poddisruptionbudget world -o jsonpath='{.spec.minAvailable}'; }
budget_full() { [[ $(min_available) -ge $(voters | wc -w) ]]; }
retired() { [[ -n $(kube get pvc "$1" -o json | jq -r '.metadata.annotations["chunkdb.eventvoid.dev/retired-at"] // empty') ]]; }

member_cli() {
    local member=$1
    shift
    kube exec client -- chunk-cli --uri "chunks://admin@$member-0.world-members.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt "$@"
}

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
no_failed_write() {
    local failed
    failed=$(kube exec client -- sh -c 'if [ -e /tmp/failed ]; then cat /tmp/failed; else echo none; fi')
    if [[ $failed != none ]]; then
        kube exec client -- tail -n 20 /tmp/errors >&2
        fail "$1: $failed"
    fi
}
# After each change new writes have to be acknowledged, and none may have failed in spite of its repeats.
writes_go_on() {
    local before
    before=$(acknowledged)
    eventually 60 "writes after: $1" wrote_until "$((before + 5))"
    no_failed_write "$1"
}

# Every member has all blocks from 1 to the last acknowledged one, with their values.
has_all() {
    [[ $(member_cli "$1" "AGGREGATE BLOCKS 1 0 TO $2 0 FROM numbers COUNT(*), SUM(n)" 2>/dev/null) == \
        "count(*) = $2"$'\n'"sum(n) = $(($2 * ($2 + 1) / 2))" ]]
}
stopped_writing() { kube exec client -- test -e /tmp/stopped; }

apply_group() {
    kube apply -f - <<EOF
apiVersion: chunkdb.eventvoid.dev/v1beta1
kind: ChunkdbGroup
metadata: {name: world}
spec:
  members: $1
  image: $image
  storage: {size: 1Gi}
  placement: {hosts: Prefer}
EOF
}

# Kills the operator as soon as an operation has begun, and once more after this check: interrupt KIND COMMAND...
interrupt() {
    local kind=$1
    shift
    eventually 120 "the operation $kind" operation "$kind"
    eventually 60 "a budget that lets no drain stop a voter" budget_full
    kill_operators
    eventually 300 "the middle of the operation $kind" "$@"
    kill_operators
}

step "install the operator"
kubectl create namespace "$operators"
kubectl create namespace "$namespace"
helm install operator charts/chunkdb-operator --namespace "$operators" --wait --timeout 3m \
    --set image.repository="${operator_image%:*}" --set image.tag="${operator_image##*:}" --set watchNamespaces="{$namespace}"

step "create a group of three"
apply_group 3
eventually 400 "three voters" settled "world-0 world-1 world-2"
group=$(status .groupID)

step "write all the time"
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
writes_go_on "the start"

step "grow to five"
apply_group 5
interrupt Grow exists statefulset/world-3
eventually 600 "five voters" settled "world-0 world-1 world-2 world-3 world-4"
same "failures tolerated" "$(status .failuresTolerated)" 2
same "minAvailable" "$(min_available)" 4
writes_go_on "growing"

step "shrink to three"
apply_group 3
eventually 120 "the operation Shrink" operation Shrink
kill_operators
eventually 600 "three voters" eval '[[ $(voters | wc -w) -eq 3 && $(status ".operation // empty") == "" ]] && condition Healthy True'
kept=$(voters)
for member in world-0 world-1 world-2 world-3 world-4; do
    if [[ " $kept " != *" $member "* ]]; then
        eventually 60 "no StatefulSet of $member" eval "! exists statefulset/$member"
        eventually 60 "the volume of $member stays with a time" retired "$member-data"
    fi
done
writes_go_on "shrinking"

step "delete a claim, and the operator replaces the member by itself"
victim=
for member in $kept; do
    if [[ $member != "$(leader)" ]]; then victim=$member; fi
done
kube delete pvc "$victim-data" --wait=false
kube delete pod "$victim-0"
interrupt Replace exists statefulset/world-5
want=$(tr ' ' '\n' <<< "$kept world-5" | grep -vx "$victim" | sort | paste -sd ' ' -)
eventually 600 "the voters $want" settled "$want"
eventually 60 "no claim of $victim" eval "! exists pvc/$victim-data"
writes_go_on "a deleted claim"

step "replace the leader"
kept=$(voters)
old=$(leader)
kube annotate statefulset "$old" chunkdb.eventvoid.dev/replace=true
interrupt Replace exists statefulset/world-6
want=$(tr ' ' '\n' <<< "$kept world-6" | grep -vx "$old" | sort | paste -sd ' ' -)
eventually 600 "the voters $want" settled "$want"
eventually 60 "the volume of $old stays with a time" retired "$old-data"
writes_go_on "a replaced leader"

step "every member has every acknowledged write"
kube exec client -- touch /tmp/stop
eventually 60 "the end of the writes" stopped_writing
no_failed_write "the whole test"
last=$(acknowledged)
for member in $(voters); do
    eventually 120 "$member has the $last acknowledged writes" has_all "$member" "$last"
done
same "group" "$(status .groupID)" "$group"

step "passed with $last writes"
