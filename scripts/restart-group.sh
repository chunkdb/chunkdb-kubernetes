#!/usr/bin/env bash
# Restarts the members of a group of the chart chunkdb one after another, so that they take a changed StatefulSet.
#
#   scripts/restart-group.sh [--all] [--timeout SECONDS] [--user USER --password-file FILE] NAMESPACE NAME
#
# NAME is the StatefulSet, such as world-chunkdb. Without --all it leaves out the pods that are up to date.
#
# A member restarts only while the leader reports in failures_tolerated that the group can lose one, and the next one only
# when this number is back. The script reads it inside a pod: from the exporter if the chart runs one, else with a login.
# That is the first administrator with the password in the Secret of the chart. If this password has changed, give a user with
# MONITOR or ADMIN and a file with the password. No password appears on a command line.
#
# A pod that is not ready is replaced at once if its server does not run, still looks for its group, or is lost to the leader,
# because the group does not count on it. A ready member that the leader has lost holds the script up: read its log.
# If nothing moves for the timeout (default 1800 seconds), the script stops with status 1 and touches no other member.
# It is safe to run it again.
set -euo pipefail

usage() {
    echo "usage: restart-group.sh [--all] [--timeout SECONDS] [--user USER --password-file FILE] NAMESPACE NAME" >&2
    exit 2
}
fail() { echo "$*" >&2; exit 1; }

all=
timeout=1800
user=
password_file=
while [[ ${1:-} == --* ]]; do
    case $1 in
        --all) all=1; shift ;;
        --timeout | --user | --password-file)
            [[ $# -ge 2 ]] || usage
            case $1 in
                --timeout) timeout=$2 ;;
                --user) user=$2 ;;
                --password-file) password_file=$2 ;;
            esac
            shift 2
            ;;
        *) usage ;;
    esac
done
[[ $# == 2 && $timeout =~ ^[0-9]+$ ]] || usage
[[ -z $user && -z $password_file || -n $user && -n $password_file ]] || usage
[[ -z $password_file || -r $password_file ]] || fail "cannot read $password_file"
namespace=$1
name=$2

# Everything below treats a kubectl that failed as "unknown", never as an answer. The text goes into $reason.
reason=
errors=$(mktemp)
trap 'rm -f "$errors"' EXIT
ask() {
    if answer=$(kubectl -n "$namespace" "$@" 2> "$errors"); then return 0; fi
    reason="kubectl: $(tail -n 1 "$errors")"
    return 1
}
# A step reads many things in a row, so a read repeats by itself. A change never does: the script looks first.
repeat() {
    local attempt
    for attempt in 1 2 3 4 5; do
        if ask "$@"; then return 0; fi
        [[ $attempt == 5 ]] || sleep 1
    done
    return 1
}

progress() {
    deadline=$((SECONDS + timeout))
    tries=0
}
progress
told=
# Waits a moment, or stops the script if nothing has moved for too long.
pause() {
    if [[ $reason != "$told" ]]; then echo "waiting: $reason"; told=$reason; fi
    # The clock also runs while the computer sleeps, so time alone does not count.
    tries=$((tries + 1))
    if ((SECONDS >= deadline && tries > 5)); then
        fail "Stopped after $timeout seconds without progress: $reason. No other member was touched."
    fi
    sleep 2
}

# As repeat, with the password on standard input each time.
repeat_with_password() {
    local attempt
    for attempt in 1 2 3 4 5; do
        if ask "$@" < "$password_file"; then return 0; fi
        [[ $attempt == 5 ]] || sleep 1
    done
    return 1
}

# Reads the StatefulSet: members, group_id, target (the wanted revision) and the login of the chart.
read_set() {
    local replicas generation observed previous line
    repeat get statefulset "$name" -o jsonpath='{.metadata.annotations.chunkdb\.eventvoid\.dev/members}|{.metadata.annotations.chunkdb\.eventvoid\.dev/group-id}|{.spec.replicas}|{.metadata.generation}|{.status.observedGeneration}|{.status.updateRevision}|{.spec.serviceName}|' || return 1
    IFS='|' read -r members group_id replicas generation observed target service _ <<< "$answer"
    [[ -n $members ]] || fail "$name is no group of the chart chunkdb"
    [[ $replicas == "$members" ]] ||
        fail "$name was scaled to $replicas pods, but the group has $members members. Correct this first with: kubectl -n $namespace scale statefulset/$name --replicas=$members"
    if [[ $generation != "$observed" || -z $target ]]; then
        reason="Kubernetes has not taken the last change of $name yet"
        return 1
    fi
    repeat get statefulset "$name" -o jsonpath='{range .spec.template.spec.containers[?(@.name=="chunkdb")].args[*]}{@}{"\n"}{end}' || return 1
    previous=
    while IFS= read -r line; do
        case $previous in
            --admin-user) admin=$line ;;
            --admin-password-file) mounted=$line ;;
        esac
        previous=$line
    done <<< "$answer"
}
members= group_id= target= service= admin= mounted=
until read_set; do pause; done

# Reads a pod: uid (empty if there is none), ready, revision and running, which is empty while the server does not run.
look() {
    repeat get pod "$1" --ignore-not-found -o jsonpath='{.metadata.uid}|{.status.conditions[?(@.type=="Ready")].status}|{.metadata.labels.controller-revision-hash}|{.status.containerStatuses[?(@.name=="chunkdb")].state.running.startedAt}|' || return 1
    IFS='|' read -r uid ready revision running _ <<< "$answer"
}
uid= ready= revision= running=

# Runs in a pod and prints the metrics of its server. A second exporter runs there for a moment if the chart runs none.
# Arguments: user, password file or - for standard input, domain of the members.
# shellcheck disable=SC2016
probe='
set -u
umask 077
get() { printf "GET /metrics HTTP/1.0\r\n\r\n" | nc -w 5 127.0.0.1 "$1" 2> /dev/null | grep -E "^chunkdb_(up|group_)"; }
if metrics=$(get 14242) && echo "$metrics" | grep -q "^chunkdb_up 1"; then echo "$metrics"; exit 0; fi
work=$(mktemp -d)
exporter=
trap "kill \$exporter 2> /dev/null; rm -rf \$work" EXIT
file=$2
if [ "$file" = - ]; then file=$work/password; cat > "$file"; fi
timeout 30 chunkdb_exporter --uri "chunks://$1@$POD_NAME.$3:4242/" --password-file "$file" \
    --tls-ca-file /run/chunkdb/tls/ca.crt --listen 127.0.0.1:14250 > "$work/log" 2>&1 &
exporter=$!
for attempt in 1 2 3 4 5; do
    if metrics=$(get 14250); then echo "$metrics"; break; fi
    sleep 1
done
if ! echo "${metrics:-}" | grep -q "^chunkdb_up 1"; then echo "failure $(tail -n 1 "$work/log")"; fi
'

# Finds the leader and what it says: real_id, tolerated and connected, the names of the other members that it reaches.
# It is unknown while no member leads with a majority.
read_group() {
    local number pod line info role fenced count names said= refused= answered=
    for ((number = 0; number < members; number++)); do
        pod=$name-$number
        look "$pod" || return 1
        [[ -n $uid && -n $running ]] || continue
        if [[ -n $password_file ]]; then
            repeat_with_password exec -i "$pod" -c chunkdb -- sh -c "$probe" sh "$user" - "$service.$namespace.svc" || { said=$reason; continue; }
        else
            repeat exec "$pod" -c chunkdb -- sh -c "$probe" sh "$admin" "$mounted" "$service.$namespace.svc" || { said=$reason; continue; }
        fi
        [[ $answer != *"chunkdb_up 1"* ]] || answered=1
        info= role= fenced= count= names=' '
        while IFS= read -r line; do
            case $line in
                failure*)
                    said="$pod: ${line#failure }"
                    # A server that joins knows no users of the group yet, so another one can still take the login.
                    case $line in *AUTH_FAILED* | *auth_failed*) refused=$said ;; esac
                    ;;
                chunkdb_group_info\{*) info=${line#*group_id=\"}; info=${info%%\"*} ;;
                'chunkdb_group_role{role="leader"} 1') role=leader ;;
                'chunkdb_group_writes_fenced 0') fenced=no ;;
                chunkdb_group_failures_tolerated\ *) count=${line##* } ;;
                chunkdb_group_member_connected\{*' 1') line=${line#*member_id=\"}; names+="${line%%\"*} " ;;
            esac
        done <<< "$answer"
        if [[ $role == leader && $fenced == no && $count =~ ^[0-9]+$ && -n $info ]]; then
            leader=$pod real_id=$info tolerated=$count connected="$names$pod "
            return 0
        fi
    done
    if [[ -n $refused && -z $answered ]]; then
        fail "No server takes the login${user:+ of $user}. Give a user with --user and --password-file. $refused"
    fi
    reason="no member leads with a majority${said:+, $said}"
    return 1
}
leader= real_id= tolerated= connected=

# A server with another ID does not start, and one without it could create a group on empty volumes.
check_id() {
    if [[ -z $group_id ]]; then
        fail "The chart does not know the ID of the group. Set group.id=$real_id with helm upgrade, then run this script again."
    elif [[ $group_id != "$real_id" ]]; then
        fail "group.id is $group_id, but the ID of the group is $real_id. Correct it with helm upgrade, group.id=$real_id and group.replacesID=$group_id, then run this script again."
    fi
}

# The number that has to be back before another member may go. It is what the group tolerated at the start, and at least 1.
required=1
enough() {
    read_group || return 1
    if ((tolerated < required)); then
        reason="$leader reports failures_tolerated $tolerated, and $required is needed"
        return 1
    fi
    required=$tolerated
}

back() {
    look "$1" || return 1
    if [[ -z $uid || $uid == "$2" || $ready != True ]]; then
        reason="$1 is not ready. See: kubectl -n $namespace describe pod $1, and its log"
        return 1
    fi
}

# Both name the UID, so a repeat never hits the new pod.
evict() {
    echo "evict $1"
    ask create --raw "/api/v1/namespaces/$namespace/pods/$1/eviction" -f - <<< \
        '{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"'"$1"'","namespace":"'"$namespace"'"},"deleteOptions":{"preconditions":{"uid":"'"$2"'"}}}'
}
delete() {
    echo "replace $1, $3"
    ask delete --raw "/api/v1/namespaces/$namespace/pods/$1" -f - <<< \
        '{"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":"'"$2"'"}}'
}

# Without the budget an eviction asks nobody.
until repeat get poddisruptionbudget "$name" -o name; do
    case $reason in *NotFound* | *"not found"*) fail "$name has no disruption budget. Run helm upgrade first." ;; esac
    pause
done

# Whether a server that is not ready still looks for its group. It is no member then, and nobody counts on it.
waits_for_group() {
    # shellcheck disable=SC2016
    repeat exec "$1" -c chunkdb -- sh -c 'chunkdb-healthcheck started 2>&1 || true' || return 2
    [[ $answer == *"phase waiting"* ]]
}

# With --all also the pods that are ready now. A pod in $removed is on its way out.
first=' '
removed=' '
if [[ -n $all ]]; then
    for ((number = 0; number < members; number++)); do
        until look "$name-$number"; do pause; done
        if [[ -n $uid && $ready == True ]]; then first+="$uid "; fi
    done
fi

# Reads the StatefulSet again, because somebody can change it meanwhile, and lists the pods that have to restart: highest number first.
plan() {
    local number pod
    read_set || return 1
    todo=()
    old=()
    missing=
    for ((number = members - 1; number >= 0; number--)); do
        pod=$name-$number
        look "$pod" || return 1
        if [[ -z $uid || $removed == *" $uid "* ]]; then
            missing=$pod
        elif [[ $revision != "$target" || $first == *" $uid "* ]]; then
            todo+=("$pod")
            old+=("$uid")
        elif [[ $ready != True ]]; then
            missing=$pod
        fi
    done
}
todo=() old=() missing=

take() {
    "$@" || return 1
    removed+="$3 "
    progress
}

# Does one thing for one of the pods in the list, or returns 1 with the reason why not.
one_step() {
    local i pod status unready=() best=
    for ((i = 0; i < ${#todo[@]}; i++)); do
        pod=${todo[i]}
        look "$pod" || return 1
        if [[ $uid != "${old[i]}" ]]; then return 0; fi
        if [[ $ready == True ]]; then
            [[ -n $best ]] || best=$i
        elif [[ -z $running ]]; then
            # All such pods go without a pause, because a new group needs all of them to start.
            take delete "$pod" "$uid" "because its server does not run"
            return
        else
            status=0
            waits_for_group "$pod" || status=$?
            case $status in
                0) take delete "$pod" "${old[i]}" "because its server still looks for the group"; return ;;
                1) unready+=("$i") ;;
                *) return 1 ;;
            esac
        fi
    done

    read_group || return 1
    check_id
    for i in ${unready[@]+"${unready[@]}"}; do
        pod=${todo[i]}
        if [[ $connected != *" $pod "* ]]; then
            take delete "$pod" "${old[i]}" "because the leader $leader does not reach it"
            return
        fi
    done

    # From here on the group counts on the member, so everybody else has to be there.
    if [[ -n $missing ]]; then
        reason="$missing is up to date and not ready. See: kubectl -n $namespace describe pod $missing, and its log"
        return 1
    fi
    enough || return 1
    if [[ ${#unready[@]} -gt 0 ]]; then
        # The budget refuses this one while several pods are not ready, but the leader says that the group can lose it.
        i=${unready[0]}
        take delete "${todo[i]}" "${old[i]}" "which is not ready, while the group tolerates $tolerated" || return 1
    else
        i=$best
        take evict "${todo[i]}" "${old[i]}" || return 1
    fi
    wait_back "${todo[i]}" "${old[i]}"
}

wait_back() {
    local pod=$1 before=$2
    until back "$pod" "$before"; do pause; done
    progress
    until enough; do pause; done
    progress
    echo "$pod is back, and the group tolerates $tolerated"
}

# The end needs one look in which no pod has to restart, all are ready and the group is whole.
# Nobody may have changed the StatefulSet since the look.
finished() {
    local wanted
    if [[ -n $missing ]]; then
        reason="$missing is not ready. See: kubectl -n $namespace describe pod $missing, and its log"
        return 1
    fi
    wanted=$target
    enough || return 1
    check_id
    read_set || return 1
    if [[ $target != "$wanted" ]]; then
        reason="$name has changed meanwhile"
        return 1
    fi
}

while :; do
    if ! plan; then pause; continue; fi
    if [[ ${#todo[@]} -gt 0 ]]; then
        one_step || pause
    elif finished; then
        break
    else
        pause
    fi
done
echo "all $members members are up to date and ready, and the group tolerates $tolerated"
