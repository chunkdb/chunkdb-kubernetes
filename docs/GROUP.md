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
helm -n maps upgrade world charts/chunkdb --reuse-values --set group.id=<group_id from the output>
scripts/restart-group.sh maps world-chunkdb
```

## Connect

Programs in the cluster use `chunks://admin@world-chunkdb.maps.svc:4242/` with `ca.crt` and a client that follows the leader, such as `chunk-cli --managed`. The address leads to any member that is ready. Every member serves reads, and only the leader takes writes. The others refuse them with the address of the leader.

From your machine, forward the port of one member as above. For writes and for `ALTER REPLICATION GROUP`, choose the member that `SHOW REPLICATION GROUP` names in `leader_id`.

## Restart and upgrade

`helm upgrade` and `helm rollback` change the StatefulSet but restart no pod. Kubernetes could otherwise restart one member while another one is away, and the group would take no writes. Restart the members with the script:

```sh
helm -n maps upgrade world charts/chunkdb --reuse-values --set image.tag=2.0.1
scripts/restart-group.sh maps world-chunkdb
```

- The script evicts one pod that is out of date, waits until its member has caught up, and goes on with the next. `--all` also restarts the others.
- Kubernetes refuses an eviction while another member is away. The script then waits. `kubectl delete pod` asks nobody, so do not use it on two members.
- A leader hands over before it stops. Writes wait for a moment. Give writes an ID, so that a client can repeat one whose reply was lost.
- If a member does not come back, the script stops and leaves the others alone. Correct the values or run `helm rollback`, and start the script again. It begins with the member that is away.
- A pod that fails or moves meanwhile already takes the new version. Finish the restart soon after an upgrade.

Pass all your values again with `--reuse-values`. The chart refuses an upgrade that drops `group.enabled` or `group.id`, or that changes the name of the servers.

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
helm -n maps upgrade world charts/chunkdb --reuse-values --set group.members=5
kubectl -n maps wait statefulset/world-chunkdb --for=jsonpath='{.status.readyReplicas}'=5 --timeout=1h
scripts/restart-group.sh maps world-chunkdb
```

The chart cannot shrink a group. A server that goes keeps its vote, and the others would soon be no majority. For the same reason, do not run `helm rollback` to a revision with fewer members.

Never use `kubectl scale`, and point no autoscaler at the StatefulSet. A pod above `group.members` refuses to start. Scaling down stops several members at once. Nothing is lost then: scale back to `group.members`, and the members return with their volumes.

A larger volume needs the steps for [one server](../README.md#restart-upgrade-and-uninstall) with the claim of each member. The upgrade at the end restarts no pod.

## Change secrets

**Certificate.** The servers take a renewed certificate by themselves. If the CA changes, use your own Secret: put the old and the new CA into `ca.crt`, wait until all pods have it, change the certificate, and remove the old CA last.

**Password of the administrator.** Run `ALTER USER admin PASSWORD` with the CLI on the leader. The Secret `world-chunkdb-admin` keeps the first password, which only a server without a group uses.

**Peer secret.** Members send the first line of the file and accept the first two. Change it in three steps: add the new secret as the second line, swap the lines, remove the old one. After each step, compare the file in all pods and go on only when they are equal. Kubernetes can need two minutes.

```sh
kubectl -n maps get secret world-chunkdb-peer -o go-template='{{.data.secret | base64decode}}' > old
openssl rand -base64 32 > new
(cat old; echo; cat new) > both
kubectl -n maps patch secret world-chunkdb-peer --type merge -p "{\"data\":{\"secret\":\"$(base64 < both | tr -d '\n')\"}}"
for n in 0 1 2; do kubectl -n maps exec world-chunkdb-$n -c chunkdb -- sha256sum /run/chunkdb/peer/secret; done
```

For the second step write `(cat new; cat old)`, and for the third one only `new`. A later `helm upgrade` keeps your change, but a `helm rollback` puts back the secret of that revision. To avoid this, use a Secret of your own in `group.peerSecret.existingSecret`. Anybody who has this secret can add a server and read all data.

## Know when a member is ready

A pod is ready after its member has caught up with the leader once, and as long as the server answers. Kubernetes then counts it in the disruption budget, which lets one member go at a time.

A server that answers can still refuse reads, for example after a failure of its disk. To see that, create a user without rights and give its password to the readiness probe:

```sh
(umask 077 && openssl rand -hex 24 > probe.password)
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt --new-password-file probe.password "CREATE USER probe PASSWORD"
kubectl -n maps create secret generic world-probe --from-file=password=probe.password
helm -n maps upgrade world charts/chunkdb --reuse-values --set group.probe.existingSecret=world-probe
scripts/restart-group.sh maps world-chunkdb
```

Create the user before the upgrade. Otherwise the first pod that restarts does not become ready, and the script stops there.

## Turn one server into a group

There is no way back except a backup and its restore, so make a backup first. An upgrade cannot do it. Uninstall the release, which keeps the volume, and install it again under the same name with the values for a group. The first member takes over the tables, and the others copy them. The server reads all tables three times before it opens its port.

## Uninstall

`helm uninstall` stops all members and keeps the claims and the Secrets that the chart made. A new install with the same name, `group.members` and `group.id` goes on with the same group. To delete all data, delete the claims `data-world-chunkdb-0` to `data-world-chunkdb-2` and the Secrets `world-chunkdb-admin` and `world-chunkdb-peer`.
