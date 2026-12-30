#!/usr/bin/env bash
# Restarts the members of a group of the chart chunkdb one after another, so that they take a changed StatefulSet.
#
#   scripts/restart-group.sh [--all] [--timeout SECONDS] NAMESPACE NAME
#
# NAME is the StatefulSet, such as world-chunkdb. Without --all it leaves out the pods that are up to date.
# It evicts each pod, so Kubernetes refuses while another member is away. It waits until the new pod has caught up,
# and stops if that takes longer than the timeout (default 1800). Then the other members keep running as they are.
set -euo pipefail

all=
timeout=1800
while [[ ${1:-} == --* ]]; do
    case $1 in
        --all) all=1; shift ;;
        --timeout) timeout=${2:?--timeout needs seconds}; shift 2 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done
if [[ $# != 2 ]]; then
    echo "usage: restart-group.sh [--all] [--timeout SECONDS] NAMESPACE NAME" >&2
    exit 2
fi
namespace=$1
name=$2

set_field() { kubectl -n "$namespace" get statefulset "$name" -o "jsonpath=$1"; }
pod_field() { kubectl -n "$namespace" get pod "$1" --ignore-not-found -o "jsonpath=$2"; }
ready() { [[ $(pod_field "$1" '{.status.conditions[?(@.type=="Ready")].status}') == True ]]; }

members=$(set_field '{.metadata.annotations.chunkdb\.eventvoid\.dev/members}')
if [[ -z $members ]]; then
    echo "$name is no group of the chart chunkdb" >&2
    exit 1
fi
if [[ $(set_field '{.spec.replicas}') != "$members" ]]; then
    echo "$name was scaled to $(set_field '{.spec.replicas}') pods, but the group has $members members. Correct this first." >&2
    exit 1
fi
# Without the budget an eviction asks nobody.
kubectl -n "$namespace" get poddisruptionbudget "$name" > /dev/null

deadline=$((SECONDS + timeout))
expired() { ((SECONDS >= deadline)); }

until [[ $(set_field '{.metadata.generation}') == "$(set_field '{.status.observedGeneration}')" ]]; do
    if expired; then echo "Kubernetes has not taken the change of $name yet" >&2; exit 1; fi
    sleep 1
done
revision=$(set_field '{.status.updateRevision}')

# A pod that is not ready comes first, because its restart costs nothing.
away=()
running=()
for ((number = members - 1; number >= 0; number--)); do
    pod=$name-$number
    if [[ -z $all && $(pod_field "$pod" '{.metadata.labels.controller-revision-hash}') == "$revision" ]]; then
        echo "$pod is up to date"
    elif ready "$pod"; then
        running+=("$pod")
    else
        away+=("$pod")
    fi
done

for pod in ${away[@]+"${away[@]}"} ${running[@]+"${running[@]}"}; do
    deadline=$((SECONDS + timeout))
    old=$(pod_field "$pod" '{.metadata.uid}')
    if [[ -n $old ]]; then
        echo "evict $pod"
        eviction='{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"'$pod'","namespace":"'$namespace'"},"deleteOptions":{"preconditions":{"uid":"'$old'"}}}'
        until refusal=$(kubectl create --raw "/api/v1/namespaces/$namespace/pods/$pod/eviction" -f - <<< "$eviction" 2>&1); do
            # Somebody else has replaced the pod meanwhile.
            if [[ $(pod_field "$pod" '{.metadata.uid}') != "$old" ]]; then break; fi
            if expired; then echo "$pod was not restarted: $refusal" >&2; exit 1; fi
            sleep 5
        done
    fi
    until [[ $(pod_field "$pod" '{.metadata.uid}') != "$old" ]] && ready "$pod"; do
        if expired; then
            echo "$pod is not ready again. The members after it were not touched. See: kubectl -n $namespace describe pod $pod" >&2
            exit 1
        fi
        sleep 2
    done
    echo "$pod is back"
done
