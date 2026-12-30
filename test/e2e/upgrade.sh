#!/usr/bin/env bash
# Tests restarts and upgrades by the operator in a kind cluster with three workers: a changed flag, a newer image, an image
# that cannot start and the way back, a pause, and a drained node. A client writes one block after another all the time, and
# the operator is killed in the middle. At the end every member must have every acknowledged write.
#
# Needs kubectl, helm and jq, and five images that the cluster has.
#   CHUNKDB_IMAGE         the server image, default chunkdb:e2e
#   CHUNKDB_CLIENT_IMAGE  the same image with chunk-cli in it, default chunkdb-client:e2e
#   OPERATOR_IMAGE        the image of the operator, default chunkdb-operator:e2e
# It also needs chunkdb-next:e2e, a server under another name, and chunkdb-bad:e2e, which cannot start.
set -euo pipefail
cd "$(dirname "$0")/../.."

image=${CHUNKDB_IMAGE:-chunkdb:e2e}
client_image=${CHUNKDB_CLIENT_IMAGE:-chunkdb-client:e2e}
operator_image=${OPERATOR_IMAGE:-chunkdb-operator:e2e}
operators=chunkdb-operators
namespace=chunkdb-upgrade

context=$(kubectl config current-context)
if [[ $context != kind-* ]]; then
    echo "The present context is $context. This test runs only in a kind cluster." >&2
    exit 1
fi

work=$(mktemp -d)
watcher=
kube() { kubectl -n "$namespace" "$@"; }
finish() {
    local status=$?
    stop_watch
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

# Writes every state of the group to a file from now on. Work that is over after a second is in it too.
watch_group() {
    stop_watch
    : > "$work/states"
    kube get chunkdbgroup world --watch -o json >> "$work/states" 2> /dev/null &
    watcher=$!
    eventually 30 "the watch" test -s "$work/states"
}
stop_watch() {
    if [[ -n $watcher ]]; then
        kill "$watcher" 2> /dev/null || true
        wait "$watcher" 2> /dev/null || true
        watcher=
    fi
}
saw_operation() { grep -q "\"kind\": \"$1\"" "$work/states"; }
handed_over() {
    local count
    count=$(kube get events -o json | jq --arg text "hand the leadership from $1 to " '[.items[] | select(.reason == "Transfer" and (.message | startswith($text)))] | length') && ((count > 0))
}

status() { kube get chunkdbgroup world -o json | jq -r ".status$1"; }
condition() { [[ $(status "| .conditions[]? | select(.type == \"$1\") | .status" 2>/dev/null) == "$2" ]]; }
voters() { status '.members | map(select(.voter) | .name) | join(" ")' 2>/dev/null; }
leader() { status '.leader // empty'; }
# A group is done when it has these voters, no work is open, and all of them keep up.
settled() { [[ $(voters) == "$1" && $(status '.operation // empty') == "" ]] && condition Available True && condition Healthy True; }
operation() { [[ $(status '.operation.kind // empty') == "$1" ]]; }
exists() { kube get "$1" > /dev/null 2>&1; }
# A question that fails is no answer.
gone() {
    local left
    left=$(kube get "$1" --ignore-not-found -o name) && [[ -z $left ]]
}
kill_operators() { kubectl -n "$operators" delete pods --all --grace-period=0 --force; }
min_available() { kube get poddisruptionbudget world -o jsonpath='{.spec.minAvailable}'; }
budget_full() {
    local least voting
    least=$(min_available) && voting=$(voters | wc -w) && [[ -n $least && $voting -gt 0 && $least -ge $voting ]]
}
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
  image: $1
  storage: {size: 1Gi}
  flags: {workers: "$2"}
  paused: ${3:-false}
  update: {soak: 20s}
EOF
}

# The members with the image, by name.
with_image() { kube get pods -l chunkdb.eventvoid.dev/group=world -o json | jq -r --arg image "$1" '[.items[] | select(.spec.containers[] | select(.name == "chunkdb") | .image == $image) | .metadata.labels["chunkdb.eventvoid.dev/member"]] | sort | join(" ")'; }
with_flag() { kube get pods -l chunkdb.eventvoid.dev/group=world -o json | jq -r --arg flag "$1" '[.items[] | select(.spec.containers[] | select(.name == "chunkdb") | (.args | index("--workers")) as $i | .args[$i + 1] == $flag)] | length'; }
all_have() { settled "world-0 world-1 world-2" && [[ $(with_image "$1") == "world-0 world-1 world-2" && $(with_flag "$2") == 3 ]]; }
uids() { kube get pods -l chunkdb.eventvoid.dev/group=world -o jsonpath='{.items[*].metadata.uid}'; }
one_has() { [[ $(with_image "$1" | wc -w) -eq 1 ]]; }
progressing_because() { [[ $(status '.conditions[] | select(.type == "Progressing") | .reason') == "$1" ]]; }
cordoned_member_gone() {
    local node
    node=$(kube get pod "$1" --ignore-not-found -o jsonpath='{.spec.nodeName}') && [[ $node != "$2" ]]
}

step "install the operator"
kubectl create namespace "$operators"
kubectl create namespace "$namespace"
helm install operator charts/chunkdb-operator --namespace "$operators" --wait --timeout 3m \
    --set image.repository="${operator_image%:*}" --set image.tag="${operator_image##*:}" --set watchNamespaces="{$namespace}" --set nodes.read=true

step "create a group of three"
apply_group "$image" 4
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

step "change a flag, and kill the operator in the middle"
before=$(uids)
watch_group
apply_group "$image" 6
eventually 120 "the operation Restart" saw_operation Restart
eventually 60 "a budget that lets no drain stop a voter" budget_full
kill_operators
eventually 600 "the flag on all members" all_have "$image" 6
for uid in $before; do
    if [[ " $(uids) " == *" $uid "* ]]; then fail "the pod $uid did not restart"; fi
done
writes_go_on "a changed flag"

step "a newer image, with a pause in the middle"
first_leader=$(leader)
watch_group
apply_group chunkdb-next:e2e 6
eventually 300 "the first member with the newer image" one_has chunkdb-next:e2e
apply_group chunkdb-next:e2e 6 true
eventually 30 "the operator pauses" progressing_because Paused
before=$(uids)
sleep 45
same "pods during the pause" "$(uids)" "$before"
writes_go_on "the pause"
apply_group chunkdb-next:e2e 6
kill_operators
eventually 600 "the newer image on all members" all_have chunkdb-next:e2e 6
same "members that are done" "$(status '.update.done | length')" 3
same "the way back" "$(status .update.rollbackPossible)" true
# The two members that had the newer image first are not the one that led at the beginning.
early=$(jq -r '.status.update.done // [] | select(length == 2) | join(" ")' "$work/states" 2> /dev/null | head -n 1 || true)
[[ -n $early && " $early " != *" $first_leader "* ]] || fail "the leader $first_leader did not come last: $early"
handed_over "$first_leader" || fail "$first_leader restarted without a hand-over"
grep -q '"reason": "Soak"' "$work/states" || fail "no pause before the last member"
stop_watch
writes_go_on "a newer image"

step "an image that cannot start takes one member, and goes back"
apply_group chunkdb-bad:e2e 6
eventually 300 "the first member with the bad image" one_has chunkdb-bad:e2e
sleep 60
same "members with the bad image" "$(with_image chunkdb-bad:e2e | wc -w | tr -d ' ')" 1
condition Available True || fail "the group does not take writes"
broken=$(with_image chunkdb-bad:e2e)
others=$(kube get pods -l chunkdb.eventvoid.dev/group=world -o json | jq -r --arg name "$broken-0" '[.items[] | select(.metadata.name != $name) | .metadata.uid] | sort | join(" ")')
writes_go_on "a bad image"
apply_group chunkdb-next:e2e 6
eventually 600 "the last good image on all members" all_have chunkdb-next:e2e 6
for uid in $others; do
    if [[ " $(uids) " != *" $uid "* ]]; then fail "the pod $uid of a good member restarted"; fi
done
writes_go_on "the way back"

step "drain the node of the leader"
old=$(leader)
node=$(kube get pod "$old-0" -o jsonpath='{.spec.nodeName}')
kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout=3m \
    --pod-selector=chunkdb.eventvoid.dev/group=world
eventually 60 "the pod of $old left $node" cordoned_member_gone "$old-0" "$node"
eventually 60 "a budget that lets no drain stop a second member" budget_full
second=$(leader)
second_node=$(kube get pod "$second-0" -o jsonpath='{.spec.nodeName}')
if kubectl drain "$second_node" --ignore-daemonsets --delete-emptydir-data --timeout=20s \
    --pod-selector=chunkdb.eventvoid.dev/group=world > "$work/drain" 2>&1; then
    fail "a second drain stopped another member"
fi
grep -q "violate the pod's disruption budget" "$work/drain" || fail "the second drain failed for another reason: $(cat "$work/drain")"
kubectl uncordon "$node"
kubectl uncordon "$second_node"
eventually 300 "a healthy group after the drain" all_have chunkdb-next:e2e 6
writes_go_on "a drained node"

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
