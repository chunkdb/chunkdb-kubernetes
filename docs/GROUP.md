# Run a replication group

A group of three servers keeps three copies of the data and goes on when one server fails. The chart runs such a group without an operator. The servers elect a leader and catch up by themselves. You restart members, replace lost volumes, grow the group and change secrets by hand, with the steps on this page.

The commands use the release `world` in the namespace `maps`. The StatefulSet is then `world-chunkdb`, and its pods are the members `world-chunkdb-0`, `world-chunkdb-1` and `world-chunkdb-2`.

## Install

You need three nodes, or `group.hosts=Prefer` for a test. You also need cert-manager with an issuer that has its own CA, because the members use TLS and verify each other with `ca.crt`.

```sh
helm install world charts/chunkdb --namespace maps --create-namespace \
  --set group.enabled=true --set tls.enabled=true --set tls.certManager.issuerRef.name=my-issuer
kubectl -n maps wait statefulset/world-chunkdb --for=jsonpath='{.status.readyReplicas}'=3 --timeout=10m
```

If a tool renders the chart without access to the cluster, such as a delivery tool, make two Secrets first and set `auth.existingSecret` and `group.peerSecret.existingSecret`. Without them each render would make new secrets, and members with different peer secrets lose each other. The chart refuses such a render.

```sh
umask 077
openssl rand -hex 24 > admin.password
openssl rand -base64 32 > peer.secret
kubectl -n maps create secret generic world-admin --from-file=password=admin.password
kubectl -n maps create secret generic world-peer --from-file=secret=peer.secret
```

Without cert-manager, set `tls.secretName` to a Secret with `tls.crt`, `tls.key` and `ca.crt`. The certificate needs the names `world-chunkdb.maps.svc`, `*.world-chunkdb-members.maps.svc` and `localhost`.

No server creates the group before all three have answered. If one pod cannot start, for example without a node or a volume, the others wait for it.

Use a volume with more than twice the size of the data, because a member that copies the data needs room for a second copy on its own volume and on that of the leader.

### Set the ID of the group

Do this right after the installation. With the ID, a server joins only this group and never creates one. Without it, a group that loses all its volumes starts again as a new, empty group.

```sh
kubectl -n maps get secret world-chunkdb-tls -o go-template='{{index .data "ca.crt" | base64decode}}' > ca.crt
export CHUNKDB_PASSWORD=$(kubectl -n maps get secret world-chunkdb-admin -o go-template='{{.data.password | base64decode}}')
kubectl -n maps port-forward pod/world-chunkdb-0 4242 &
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt "SHOW REPLICATION GROUP"
helm -n maps upgrade world charts/chunkdb --reset-then-reuse-values --set group.id=<group_id from the output>
scripts/restart-group.sh maps world-chunkdb
```

The script compares the ID with that of the group before it restarts a healthy member. If you set a wrong one, correct it with `--set group.id=<right ID> --set group.replacesID=<wrong ID>` and run the script again.

## Connect

Programs in the cluster use `chunks://admin@world-chunkdb.maps.svc:4242/` with `ca.crt` and a client that follows the leader, such as `chunk-cli --managed`. The address leads to any member that is ready. Every member serves reads, and only the leader takes writes. The others refuse them with the address of the leader.

A client outside the cluster cannot follow the leader, because the members name each other by addresses inside the cluster. A load balancer in front of the Service serves reads at most.

From your machine, forward the port of one member as above. For writes and for `ALTER REPLICATION GROUP`, choose the member that `SHOW REPLICATION GROUP` names in `leader_id`.

## Restart and upgrade

`helm upgrade` changes the StatefulSet but restarts no pod. Kubernetes could otherwise restart one member while another one is away, and the group would take no writes. Restart the members with the script:

```sh
helm -n maps upgrade world charts/chunkdb --reset-then-reuse-values --set image.tag=2.0.1
scripts/restart-group.sh maps world-chunkdb
```

- The script restarts a member only while the leader reports `failures_tolerated` of at least 1, and the next one only when the number is back at its old value. It leaves out pods that are up to date. `--all` restarts them too.
- To ask the leader, it runs a command inside the pods. So you need the right to run `kubectl exec`, to evict and to delete pods. It logs in as the first administrator with the password in the Secret of the chart. If this password has changed, add `--user` and `--password-file` with a user that has `MONITOR`. If the chart runs the exporter, no login is needed.
- It evicts a member that the group counts on, so Kubernetes refuses if the disruption budget does not allow it. `kubectl delete pod` asks nobody, so do not use it on two members.
- A leader hands over before it stops. Writes wait for a moment. Give writes an ID, so that a client can repeat one whose reply was lost.
- If nothing moves for 30 minutes, the script stops with an error and leaves the other members alone. You can run it again at any time. `--timeout` changes the limit, for example for large copies.
- A pod that fails or moves meanwhile already takes the new version. Finish the restart soon after an upgrade.

Pass all your values again with `--reset-then-reuse-values`. The chart refuses an upgrade that drops `group.enabled` or `group.id`, or that changes the name of the servers.

### Go back

Go back with an upgrade that sets the old values, and run the script again:

```sh
helm -n maps upgrade world charts/chunkdb --reset-then-reuse-values --set image.tag=2.0.0
scripts/restart-group.sh maps world-chunkdb
```

Do not use `helm rollback` for a group. It skips the checks of the chart and brings back everything of the old revision, also an older peer secret, fewer members, or a state without `group.id`. If it has happened, run `helm upgrade` with the right values before you restart anything. The script refuses to restart a healthy member without the right ID.

### Repair a group whose pods do not start

A wrong flag or image can keep one pod or all of them from starting. Correct the values with `helm upgrade` and run the script. It replaces a pod that is not ready at once if its server does not run, still looks for its group, or is lost to the leader, because the group does not count on it. All these pods can go together. Every other member waits until the group can lose it. The claims stay, so no data is lost.

A member whose pod is ready can lose the others too, for example with a wrong peer secret or behind a broken network. The script then waits and names `failures_tolerated`. Read the logs of the members and repair the cause first.

If members run but none leads, for example because all of them restarted with a wrong certificate, the script stops with `no member leads with a majority`. Make sure of it in the logs of all members. The group takes no writes then, and a restart of all members loses nothing, because each acknowledged write is on the volumes of a majority. Correct the values with `helm upgrade`, and restart all pods together:

```sh
kubectl -n maps delete pod world-chunkdb-0 world-chunkdb-1 world-chunkdb-2
```

The same repairs pods that `kubectl scale` has added, after you have set `group.members` to their number.

## Replace a lost volume

A member whose volume is gone cannot come back by itself, because only you can know that its old data is lost. The other members must still be a majority. The example replaces `world-chunkdb-1`.

1. Make sure that the old server does not run any more. If its node does not answer, turn the machine off first. Then remove the pod with `kubectl -n maps delete pod world-chunkdb-1 --force`.
2. Delete the claim and the pod. Kubernetes makes a new, empty volume.

   ```sh
   kubectl -n maps delete pvc data-world-chunkdb-1 --wait=false
   kubectl -n maps delete pod world-chunkdb-1 --ignore-not-found
   ```

3. Connect to the leader and repeat `SHOW REPLICATION GROUP` until `joining` lists `world-chunkdb-1`.
4. Send this to the leader:

   ```sql
   ALTER REPLICATION GROUP REPLACE MEMBER 'world-chunkdb-1'
   ```

5. Wait until the pod is ready and the leader reports `failures_tolerated` 1 again. The new member copies all data first.

Do not delete a claim to repair a member that only fails to start. Read its log first.

If two of three volumes are lost, the group takes no writes and this way does not work. Make a backup of the member that is left with `BACKUP STREAM`, and [restore it into a new group](https://github.com/chunkdb/chunkdb/blob/main/docs/backup/replication-group.md). The chart has no step for the restore.

## Grow

Set `group.id` first. Then raise `group.members` to 5 or 7. Each member needs a node of its own, unless `group.hosts` is `Prefer`. The new servers copy the data and get their votes by themselves. After that, restart the old members once, so that they know the longer list.

```sh
helm -n maps upgrade world charts/chunkdb --reset-then-reuse-values --set group.members=5
kubectl -n maps wait statefulset/world-chunkdb --for=jsonpath='{.status.readyReplicas}'=5 --timeout=1h
scripts/restart-group.sh maps world-chunkdb
```

The chart cannot shrink a group. A server that goes keeps its vote, and the others would soon be no majority. For the same reason, do not run `helm rollback` to a revision with fewer members.

If somebody has used `kubectl scale` before, Helm 4 can refuse the upgrade with a conflict about `.spec.replicas`. Add `--force-conflicts` to that upgrade.

Never use `kubectl scale`, and point no autoscaler at the StatefulSet. A pod above `group.members` refuses to start. Scaling down stops several members at once. Nothing is lost then: scale back to `group.members`, and the members return with their volumes.

A larger volume needs the steps for [one server](../README.md#restart-upgrade-and-uninstall) with the claim of each member. The upgrade at the end restarts no pod.

## Change secrets

**Certificate.** The servers take a renewed certificate by themselves. If the CA changes, use your own Secret: put the old and the new CA into `ca.crt`, wait until all pods have it, change the certificate, and remove the old CA last.

**Password of the administrator.** Change it on the leader, and put it into the Secret too, because the script and new servers log in with that one. A Secret that the chart made keeps your change in later upgrades.

```sh
(umask 077 && openssl rand -hex 24 > admin.password)
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt --new-password-file admin.password "ALTER USER admin PASSWORD"
(umask 077 && printf '{"data":{"password":"%s"}}' "$(tr -d '\n' < admin.password | base64 | tr -d '\n')" > patch.json)
kubectl -n maps patch secret world-chunkdb-admin --type merge --patch-file patch.json
rm patch.json
```

**Peer secret.** Anybody who has it can add a server and read all data. Members send the first line of the file and accept the first two, so change it in three steps. Finish each step on all members before the next one, or they lose each other.

```sh
umask 077
# The Secret of the chart has no newline at its end, so echo adds one.
echo "$(kubectl -n maps get secret world-chunkdb-peer -o go-template='{{.data.secret | base64decode}}' | head -n 1)" > old
openssl rand -base64 32 > new
put() {
  if [ "$(grep -c . "$1")" -ne "$2" ]; then echo "$1 does not have $2 lines, so do not go on" >&2; return 1; fi
  printf '{"data":{"secret":"%s"}}' "$(base64 < "$1" | tr -d '\n')" > patch.json
  kubectl -n maps patch secret world-chunkdb-peer --type merge --patch-file patch.json
}
arrived() {
  want=$(openssl dgst -sha256 -r "$1" | cut -d ' ' -f 1)
  for n in 0 1 2; do
    until [ "$(kubectl -n maps exec world-chunkdb-$n -c chunkdb -- sha256sum /run/chunkdb/peer/secret | cut -d ' ' -f 1)" = "$want" ]; do sleep 5; done
    echo "world-chunkdb-$n has it"
  done
}
cat old new > step1 && put step1 2 && arrived step1 &&
  cat new old > step2 && put step2 2 && arrived step2 &&
  put new 1 && arrived new &&
  rm old new step1 step2 patch.json
```

The last commands are one chain, so nothing follows a step that failed. `arrived` compares the file in each pod with yours, so it also waits for a file that Kubernetes has not delivered yet. That can take two minutes. Go on only when all members have it. You can check the same on the servers: `peer_secret_digests` in `SHOW REPLICATION GROUP` has two digests on every member after the first step, the same two in the other order after the second, and only the new one after the third.

A later `helm upgrade` keeps your change of a Secret that the chart made.

To move to a Secret of your own, create it with the present value first and set `group.peerSecret.existingSecret`. Then restart the members, and change the value afterwards with the steps above. The chart refuses a Secret with another value.

**Password of the readiness probe.** If you change the password of the user, all members become not ready at once until Kubernetes has delivered the new file. So use a second user: create it with a new Secret, set `group.probe.user` and `group.probe.existingSecret`, run the script, and drop the old user last.

## Back up

Three copies do not help against a wrong statement or the loss of all volumes, so make backups too. The [scheduled job](BACKUP.md) works for a group. It finds the members by itself and copies from the follower that is least behind, so the writes of the leader go on. It needs one more right than for a single server:

```sh
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt "GRANT MONITOR ON * TO backup"
```

A restore always makes a new group. Follow the [guide of the server](https://github.com/chunkdb/chunkdb/blob/main/docs/backup/replication-group.md), because the chart has no step for it.

## Know when a member is ready

A pod is ready after its member has caught up with the leader once, and as long as the server answers. Kubernetes then counts it in the disruption budget, which lets one member go at a time.

A server that answers can still refuse reads, for example after a failure of its disk. To see that, create a user without rights and give its password to the readiness probe:

```sh
(umask 077 && openssl rand -hex 24 > probe.password)
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt --new-password-file probe.password "CREATE USER probe PASSWORD"
kubectl -n maps create secret generic world-probe --from-file=password=probe.password
helm -n maps upgrade world charts/chunkdb --reset-then-reuse-values --set group.probe.existingSecret=world-probe
scripts/restart-group.sh maps world-chunkdb
```

Create the user before the upgrade. Otherwise the first pod that restarts does not become ready, and the script stops there.

## Turn one server into a group

There is no way back except a backup and its restore, so make a backup first. An upgrade cannot do it. Uninstall the release, which keeps the volume, and install it again under the same name with the values for a group. The first member takes over the tables, and the others copy them. The server reads all tables three times before it opens its port.

## Uninstall

`helm uninstall` stops all members and keeps the claims and the Secrets that the chart made. A new install with the same name, `group.members` and `group.id` goes on with the same group. To delete all data, delete the claims `data-world-chunkdb-0` to `data-world-chunkdb-2` and the Secrets `world-chunkdb-admin` and `world-chunkdb-peer`.
