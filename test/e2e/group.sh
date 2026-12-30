#!/usr/bin/env bash
# Tests a group of the chart chunkdb in a kind cluster with three workers. A client writes one block after another all the time,
# while members are deleted, killed, restarted, replaced and added. At the end every member must have every acknowledged write.
#
# Needs kubectl, helm, openssl and jq, and two images that the cluster has.
#   CHUNKDB_IMAGE         the server image, default chunkdb:e2e
#   CHUNKDB_CLIENT_IMAGE  the same image with chunk-cli in it, default chunkdb-client:e2e
set -euo pipefail
cd "$(dirname "$0")/../.."

image=${CHUNKDB_IMAGE:-chunkdb:e2e}
client_image=${CHUNKDB_CLIENT_IMAGE:-chunkdb-client:e2e}
namespace=chunkdb-group
release=world
name=world-chunkdb
domain=$name-members.$namespace.svc

context=$(kubectl config current-context)
if [[ $context != kind-* ]]; then
    echo "The present context is $context. This test runs only in a kind cluster." >&2
    exit 1
fi

work=$(mktemp -d)
kube() { kubectl -n "$namespace" "$@"; }
finish() {
    local status=$?
    if [[ $status != 0 ]]; then
        echo "--- failed, the state of the cluster:" >&2
        kube get all,pvc,poddisruptionbudgets -o wide >&2 || true
        kube get events --sort-by=.lastTimestamp >&2 || true
        for pod in $(kube get pods -o name); do
            echo "--- $pod" >&2
            kube describe "$pod" >&2 || true
            kube logs "$pod" --all-containers --tail=100 >&2 || true
            kube logs "$pod" --all-containers --previous --tail=100 >&2 || true
        done
        kube exec client -- sh -c 'tail -n 20 /tmp/errors' >&2 || true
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
        sleep 2
    done
}

leader_cli() {
    kube exec client -- chunk-cli --uri "chunks://admin@$name.$namespace.svc:4242/" --tls-ca /run/ca/ca.crt --managed "$@"
}
member_cli() {
    local pod=$1
    shift
    kube exec client -- chunk-cli --uri "chunks://admin@$pod.$domain:4242/" --tls-ca /run/ca/ca.crt "$@"
}

# What the leader reports. Empty while there is none.
report() {
    local pod view
    for pod in $(kube get pods -l app.kubernetes.io/instance="$release" -o jsonpath='{.items[*].metadata.name}'); do
        view=$(member_cli "$pod" --json "SHOW REPLICATION GROUP" 2>/dev/null) || continue
        if [[ $(jq -r '.role == "leader" and .writes_fenced == false' <<< "$view" 2>/dev/null) == true ]]; then
            echo "$view"
            return
        fi
    done
}
leader() { report | jq -r '.leader_id'; }
group_id() { report | jq -r '.group_id'; }
tolerates() { [[ $(report | jq -r '.failures_tolerated') == "$1" ]]; }
voters() { [[ $(report | jq -r '.voters | length') == "$1" ]]; }
waits_for_place() { [[ $(report | jq -r '.joining[]?.member_id') == "$1" ]]; }
has_leader() { [[ -n $(leader) ]]; }

uid() { kube get "$1" --ignore-not-found -o jsonpath='{.metadata.uid}'; }
uids() { kube get pods -l app.kubernetes.io/instance="$release" -o jsonpath='{.items[*].metadata.uid}'; }
replaced() { [[ -n $(uid "$1") && $(uid "$1") != "$2" ]]; }
ready_members() { kube wait "statefulset/$name" --for=jsonpath='{.status.readyReplicas}'="$1" --timeout=10m; }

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
# After each disturbance new writes have to be acknowledged, and none may have failed in spite of its repeats.
writes_go_on() {
    local before
    before=$(acknowledged)
    eventually 60 "writes after: $1" wrote_until "$((before + 5))"
    no_failed_write "$1"
}
no_failed_write() {
    local failed
    failed=$(kube exec client -- sh -c 'if [ -e /tmp/failed ]; then cat /tmp/failed; else echo none; fi')
    if [[ $failed != none ]]; then
        kube exec client -- tail -n 20 /tmp/errors >&2
        fail "$1: $failed"
    fi
}

# Every member has all blocks from 1 to the last acknowledged one, with their values.
has_all() {
    [[ $(member_cli "$1" "AGGREGATE BLOCKS 1 0 TO $2 0 FROM numbers COUNT(*), SUM(n)" 2>/dev/null) == \
        "count(*) = $2"$'\n'"sum(n) = $(($2 * ($2 + 1) / 2))" ]]
}
check_writes() {
    local last number
    last=$(acknowledged)
    for ((number = 0; number < $1; number++)); do
        eventually 120 "$name-$number has the $last acknowledged writes" has_all "$name-$number" "$last"
    done
    echo "$1 members have all $last acknowledged writes"
}

chart=(--namespace "$namespace" --set image.repository="${image%:*}" --set image.tag="${image##*:}"
    --set persistence.size=1Gi --set tls.enabled=true --set tls.secretName=certificate
    --set group.enabled=true --set group.hosts=Prefer --set flags.workers=8)

kubectl create namespace "$namespace"
kubectl label namespace "$namespace" pod-security.kubernetes.io/enforce=restricted
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=chunkdb-e2e \
    -addext "subjectAltName=DNS:localhost,DNS:$name.$namespace.svc,DNS:*.$domain" \
    -keyout "$work/tls.key" -out "$work/tls.crt" 2> "$work/openssl.log"
kube create secret generic certificate \
    --from-file="$work/tls.crt" --from-file="$work/tls.key" --from-file=ca.crt="$work/tls.crt"

step "create a group"
helm install "$release" charts/chunkdb "${chart[@]}"
ready_members 3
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
          valueFrom: {secretKeyRef: {name: $name-admin, key: password}}
      volumeMounts:
        - {name: ca, mountPath: /run/ca, readOnly: true}
  volumes:
    - name: ca
      secret: {secretName: certificate, items: [{key: ca.crt, path: ca.crt}]}
EOF
kube wait pod/client --for=condition=Ready --timeout=2m
eventually 120 "the group tolerates one failure" tolerates 1
same "voters" "$(report | jq -r '[.voters[].member_id] | join(" ")')" "$name-0 $name-1 $name-2"
group=$(group_id)

step "set group.id, which restarts nothing by itself"
before=$(uids)
helm upgrade "$release" charts/chunkdb "${chart[@]}" --set group.id="$group"
chart+=(--set group.id="$group")
sleep 20
same "pods after an upgrade" "$(uids)" "$before"

step "write all the time"
leader_cli "CREATE TABLE numbers (n u32) CHUNK 16 x 16"
kube exec -i client -- sh -c 'cat > /tmp/write.sh' <<EOF
# A write that finds no leader for 30 seconds fails. No single step here may take the writes away for so long.
n=1
while [ ! -e /tmp/stop ]; do
    if chunk-cli --uri chunks://admin@$name.$namespace.svc:4242/ --tls-ca /run/ca/ca.crt --managed \\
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

step "restart all members, so that they know the ID of the group"
scripts/restart-group.sh "$namespace" "$name"
eventually 120 "the group tolerates one failure" tolerates 1
same "group" "$(group_id)" "$group"
writes_go_on "a rolling restart"

step "delete the pod of the leader"
old=$(leader)
pod_uid=$(uid "pod/$old")
kube delete pod "$old"
eventually 60 "another leader" has_leader
eventually 120 "a new pod $old" replaced "pod/$old" "$pod_uid"
ready_members 3
eventually 120 "the group tolerates one failure" tolerates 1
writes_go_on "a deleted leader"

step "kill the leader without a clean stop"
old=$(leader)
pod_uid=$(uid "pod/$old")
kube delete pod "$old" --grace-period=0 --force
eventually 120 "a new pod $old" replaced "pod/$old" "$pod_uid"
ready_members 3
eventually 120 "the group tolerates one failure" tolerates 1
writes_go_on "a killed leader"

step "roll a changed flag out, and go back with an upgrade"
helm upgrade "$release" charts/chunkdb "${chart[@]}" --set flags.workers=6
scripts/restart-group.sh "$namespace" "$name"
helm upgrade "$release" charts/chunkdb "${chart[@]}"
scripts/restart-group.sh "$namespace" "$name"
writes_go_on "an upgrade and the way back"

# The script has to stop with this text and leave all pods alone.
script_refuses() {
    local text=$1 before
    shift
    before=$(uids)
    if scripts/restart-group.sh "$@" "$namespace" "$name" > "$work/script.log" 2>&1; then fail "the script did not refuse: $text"; fi
    grep -q -- "$text" "$work/script.log" || fail "another refusal: $(cat "$work/script.log")"
    same "pods after a refusal" "$(uids)" "$before"
}

step "restart nobody without the right ID of the group"
helm rollback "$release" 1 --namespace "$namespace"
script_refuses "does not know the ID" --all
wrong=${group//[0-9a-f]/a}
helm upgrade "$release" charts/chunkdb "${chart[@]}" --set group.id="$wrong"
script_refuses "but the ID of the group is $group" --all
helm upgrade "$release" charts/chunkdb "${chart[@]}" --set group.replacesID="$wrong"
scripts/restart-group.sh "$namespace" "$name"
writes_go_on "a wrong ID"

step "stop at a member that does not start, and repair it"
helm upgrade "$release" charts/chunkdb "${chart[@]}" --set flags.workers=many
if scripts/restart-group.sh --timeout 60 "$namespace" "$name"; then fail "the script went on after a member that does not start"; fi
same "ready members" "$(kube get "statefulset/$name" -o jsonpath='{.status.readyReplicas}')" 2
helm upgrade "$release" charts/chunkdb "${chart[@]}"
scripts/restart-group.sh "$namespace" "$name"
eventually 120 "the group tolerates one failure" tolerates 1
writes_go_on "a member that did not start"

step "change the peer secret with the commands of the guide"
mkdir "$work/rotation"
awk '/^```sh$/ {block = ""; inside = 1; next} /^```$/ {if (inside && block ~ /arrived step1/) printf "%s", block; inside = 0} inside {block = block $0 "\n"}' docs/GROUP.md |
    sed "s/-n maps/-n $namespace/g" > "$work/rotation.sh"
grep -q "arrived step2" "$work/rotation.sh" || fail "the guide has no commands for the peer secret"
secret_before=$(kube get "secret/$name-peer" -o jsonpath='{.data.secret}')
peer_secret() { kube get "secret/$name-peer" -o go-template='{{.data.secret | base64decode}}'; }
# One member after another logs in to the others and takes their logins: while the pods still have different files, and when all have the same.
last_peer_secret=$(peer_secret)
new_logins() {
    local now pod uid_before sent accepted
    now=$(peer_secret)
    # Pods can have the last value and this one at the same time, so each has to accept what the other sends.
    for sent in "$(head -n 1 <<< "$now")|$last_peer_secret" "$(head -n 1 <<< "$last_peer_secret")|$now"; do
        accepted=$(head -n 2 <<< "${sent#*|}")
        grep -qxF -- "${sent%%|*}" <<< "$accepted" || fail "members with the last peer secret and the new one would lose each other"
    done
    last_peer_secret=$now
    pod=$name-0
    if [[ $(leader) == "$pod" ]]; then pod=$name-1; fi
    uid_before=$(uid "pod/$pod")
    kube delete pod "$pod" --wait=false
    eventually 120 "a new pod $pod" replaced "pod/$pod" "$uid_before"
    ready_members 3
    eventually 60 "the logins of $pod with the new file" tolerates 1
    writes_go_on "a login with the changed peer secret"
}
sed -i.plain "s/ && arrived \([a-z0-9]*\)/ \&\& new_logins \&\& arrived \1 \&\& new_logins/" "$work/rotation.sh"
[[ $(grep -o new_logins "$work/rotation.sh" | wc -l) -eq 6 ]] || fail "the commands of the guide have other steps than this test"
(
    cd "$work/rotation"
    # shellcheck disable=SC1091
    source "$work/rotation.sh"
)
if [[ $(kube get "secret/$name-peer" -o jsonpath='{.data.secret}') == "$secret_before" ]]; then fail "the peer secret did not change"; fi
[[ $(peer_secret | wc -l) -eq 1 ]] || fail "the old peer secret is still accepted"
writes_go_on "a new peer secret"

step "replace a lost volume with the steps of the guide"
lost=$name-1
if [[ $(leader) == "$lost" ]]; then lost=$name-2; fi
claim_uid=$(uid "pvc/data-$lost")
kube delete pvc "data-$lost" --wait=false
kube delete pod "$lost"
eventually 180 "$lost asks for its place" waits_for_place "$lost"
eventually 60 "a new claim" replaced "pvc/data-$lost" "$claim_uid"
# The budget lets no other member go meanwhile.
other=$(leader)
if kubectl create --raw "/api/v1/namespaces/$namespace/pods/$other/eviction" -f - > "$work/eviction.log" 2>&1 \
    <<< '{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"'"$other"'","namespace":"'"$namespace"'"}}'; then
    fail "a second member was evicted"
fi
grep -q "disruption budget" "$work/eviction.log" || fail "$(cat "$work/eviction.log")"
eventually 60 "the leader admits the new server" leader_cli "ALTER REPLICATION GROUP REPLACE MEMBER '$lost'"
ready_members 3
eventually 180 "the group tolerates one failure" tolerates 1
same "group" "$(group_id)" "$group"
writes_go_on "a lost volume"

step "refuse what would break the group"
refuse() {
    local text=$1
    shift
    if helm upgrade "$release" charts/chunkdb "$@" > "$work/refusal.log" 2>&1; then fail "not refused: $*"; fi
    grep -q -- "$text" "$work/refusal.log" || fail "another refusal of $*: $(cat "$work/refusal.log")"
}
refuse "group.id is" "${chart[@]}" --set group.id=
refuse "group.id is" "${chart[@]}" --set group.id="$wrong"
refuse "is a group" "${chart[@]}" --set group.enabled=false
refuse "group/members" "${chart[@]}" --set group.members=4
refuse "with new, empty volumes" "${chart[@]}" --set fullnameOverride=other
kube scale "statefulset/$name" --replicas=5
says_not_to_scale() { kube logs "$1" 2>/dev/null | grep -q "Do not scale the StatefulSet"; }
eventually 120 "the fourth pod refuses" says_not_to_scale "$name-3"
eventually 120 "the fifth pod refuses" says_not_to_scale "$name-4"
voters 3 || fail "scaling added a voter"

step "grow to five, with two pods that do not run"
chart+=(--set group.members=5)
# kubectl scale has taken the field over from helm.
helm upgrade "$release" charts/chunkdb "${chart[@]}" --force-conflicts
scripts/restart-group.sh "$namespace" "$name"
ready_members 5
eventually 180 "the group has five voters" voters 5
eventually 60 "the group tolerates two failures" tolerates 2
refuse "cannot shrink" "${chart[@]}" --set group.members=3
writes_go_on "growth"

step "check all acknowledged writes"
kube exec client -- touch /tmp/stop
eventually 150 "the end of the load" kube exec client -- test -e /tmp/stopped
check_writes 5
no_failed_write "the whole test"

step "uninstall, install again on the same volumes and check again"
helm uninstall "$release" --namespace "$namespace" --wait --timeout 5m
no_pods() { [[ -z $(uids) ]]; }
eventually 300 "the end of all members" no_pods
helm install "$release" charts/chunkdb "${chart[@]}"
ready_members 5
eventually 120 "the group tolerates two failures" tolerates 2
same "group" "$(group_id)" "$group"
check_writes 5

step "passed"
