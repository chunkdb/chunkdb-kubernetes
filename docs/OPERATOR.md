# Run a group with the operator

The operator creates replication groups from a resource, `ChunkdbGroup`, and keeps their Services, certificates and passwords. It is in development. This version creates a group, keeps its status, changes the number of members, replaces, restarts and upgrades members one after another, enlarges their volumes, and takes the volumes of a deleted group over. It cannot yet restore a backup, run backups, or renew the certificates that it made. It reports such a wish in the status and leaves the group alone.

## Install

```sh
helm install chunkdb-operator charts/chunkdb-operator --namespace chunkdb-operator --create-namespace
```

Two replicas run and one of them works. With `watchNamespaces` the operator has rights only in the namespaces that you name. With `nodes.read` it may read the nodes too, see [drains](#drain-a-node). [values.yaml](../charts/chunkdb-operator/values.yaml) explains every setting.

Whoever may create or change a `ChunkdbGroup` can read every Secret of its namespace, because `podTemplate.volumes` can mount any of them into an image that the same person chooses. So give this right only to people who may read the Secrets.

## Create a group

```yaml
apiVersion: chunkdb.eventvoid.dev/v1beta1
kind: ChunkdbGroup
metadata: {name: world, namespace: maps}
spec:
  members: 3
  image: ghcr.io/chunkdb/chunkdb:2.0.0
  storage: {size: 20Gi}
```

```sh
kubectl apply -f group.yaml
kubectl -n maps wait chunkdbgroup/world --for=condition=Healthy --timeout=10m
```

Each member needs a node of its own. For a test on fewer nodes, set `placement.hosts: Prefer`. `kubectl explain chunkdbgroup.spec` lists all fields.

## Connect

| Service | Leads to |
|---|---|
| `world-leader` | the member that takes writes |
| `world-readers` | the members that keep up with it |
| `world` | all members that are ready |

The user is `admin`. Its password is in the Secret `world-admin`, and the certificate of the CA is in the ConfigMap `world-ca`:

```sh
export CHUNKDB_PASSWORD=$(kubectl -n maps get secret world-admin -o go-template='{{.data.password | base64decode}}')
kubectl -n maps get configmap world-ca -o go-template='{{index .data "ca.crt"}}' > ca.crt
kubectl -n maps port-forward service/world-leader 4242 &
chunk-cli --uri chunks://admin@localhost:4242/ --tls-ca ca.crt "SHOW REPLICATION GROUP"
```

Only pods of the same namespace can connect, unless you set `networkPolicy.clients`. After a failover the Service of the leader follows within a few seconds.

## Certificates and passwords

Without `tls`, the operator makes a CA for the group and a certificate for 90 days. It does not renew the certificate yet. The condition `CertificateValid` becomes false 30 days before the end. Then delete the Secret with the certificate, and the operator makes a new one with the same CA. The servers take it by themselves within some minutes, without a restart:

```sh
kubectl -n maps delete secret world-tls
```

Set `tls.issuerRef` to use cert-manager, which renews the certificate, or `tls.secretName` for a Secret of your own with `tls.crt`, `tls.key` and `ca.crt`. To move a running group to another Secret, put the present CA into its `ca.crt` too. Otherwise the operator changes nothing and asks.

**A new CA.** If a renewed certificate comes from another CA, the operator adds it to `world-ca` within seconds and keeps the old one. Kubernetes brings the certificate and the ConfigMap into the pods at different times, so for up to two minutes some new connections can fail. To avoid that, add the new CA to `ca.crt` in the ConfigMap `world-ca` two minutes before you change the issuer. Clients need the new `ca.crt` too.

The old CA stays trusted until you take it out. Do it when `CertificateValid` is `True`, and at once if its key has leaked:

```sh
kubectl -n maps delete configmap world-ca
```

The operator makes the ConfigMap again with the present CA alone, and the members use it within two minutes.

The Secrets and the volumes stay when you delete the resource. Do not delete `world-operator`, `world-peer` or `world-ca-key` of a group that exists. The operator never makes new ones for it, because the members know the old ones.

## Look at the status

```sh
kubectl -n maps describe chunkdbgroup world
```

| Condition | Meaning |
|---|---|
| `Available` | A leader takes writes. |
| `Healthy` | All members have a vote and keep up. |
| `Progressing` | The operator works or waits. The message says for what. `False` with a problem means that it cannot go on. |
| `NeedsDecision` | Only a person can go on. The message says what to do. |
| `CertificateValid` | The certificate of the servers is valid for more than 30 days, has all names, and every member shows it. |

The operator writes the conditions. While it does not run, they keep their last value, so `Available` can say `True` for a group that has stopped. The group itself does not need the operator to go on or to elect a leader. Only the Services `world-leader` and `world-readers` stay as they were.

## Change the number of members

Set `spec.members` to 1, 3, 5 or 7. The operator changes one member at a time, and the group takes writes meanwhile. A new member copies the data first and gets its vote after that. A new member needs a node of its own, so have one node more than members, also for a replacement. Without it the condition `Progressing` names the reason of Kubernetes, and no drain can stop a member until the work ends. A leader that has to leave hands over before it goes. `status.operation` shows the work, and an event tells its beginning and its end.

A member that has left keeps its volume for seven days, or longer while the group tolerates no failure. After that the operator deletes the claim. The names of members are never used again, so a group can have the members 0, 1 and 3.

## Restart and upgrade

Change `image`, `flags`, `resources` or another setting of the pods in the resource. The operator restarts one member after another, the leader last, and only while the others are a majority. The leader hands over first, so writes wait for a moment. Give writes an ID, so that a client can repeat one whose reply was lost.

```sh
kubectl -n maps patch chunkdbgroup world --type merge --patch '{"spec":{"image":"ghcr.io/chunkdb/chunkdb:2.0.1"}}'
kubectl -n maps get chunkdbgroup world -o jsonpath='{.status.update}'
```

- **One member:** a group of one stops while its member restarts, usually for some seconds. The restart begins as soon as you change the resource. An event says so, and `status.operation` shows it.
- **Pause:** before the last member gets a new image, the operator waits for `update.soak`, 10 minutes by default. The old version can still return in that time.
- **A bad image** stops at the first member. The others keep the old one and go on. Set the old image again, and only this member restarts.
- **Go back** by setting the old image. That works while `status.update.rollbackPossible` is true. The log can get entries or features that the old version cannot read, for example after `ENABLE FEATURE`. Then the operator changes nothing and asks. So enable no feature before every member runs the new version and you do not want to go back.
- **Stop:** `spec.paused: true` holds all work at once. The Services still follow the leader. Set it to `false` to go on.

## Enlarge the volumes

Raise `storage.size`. No pod restarts, unless the storage grows a file system only at the next mount. Then the operator restarts these members one after another. If the storage class, a quota or a webhook does not allow a larger volume, the condition `Healthy` names the volumes and the reason, and everything else goes on. The operator asks again every ten minutes, but not for a storage class that cannot grow volumes. To move to other storage, change `storage.className`: the operator replaces the members one after another.

## Drain a node

`kubectl drain` works as usual. The disruption budget lets one member go at a time, and none while the operator changes the group. If a member on the node does not become ready, the budget holds the drain up. Delete the pod of this member by hand then, or install the operator with `nodes.read=true`. It then deletes the pod of a member that has not moved for 30 minutes on a node without scheduling, after it has checked the majority. It cannot see the drain itself, so it waits this long.

## Replace a member

The operator replaces a member by itself if its claim is deleted or its volume is lost. A node that does not answer is no reason, because its server may still run. Make sure that the node does not come back, and ask for a successor:

```sh
kubectl -n maps annotate statefulset world-1 chunkdb.eventvoid.dev/replace=true
```

The others must still be a majority, and there must be a free node. The new member gets the vote of the old one after it has copied the data. A pod on a dead node stays until you delete the node, and does not disturb the group.

## Delete a group

`kubectl delete chunkdbgroup world` stops the members and keeps the volumes. A new resource with the same name continues with the same group and data. To delete the volumes too, set `volumes.onDelete: Delete` first.

The deletion waits for the operator. If it does not run, the resource stays with a time in `metadata.deletionTimestamp` until it runs again. Uninstall the operator only after the groups are deleted. `kubectl delete --cascade=orphan` leaves the servers running and keeps the volumes, also with `volumes.onDelete: Delete`, and a new resource with the same name adopts them.

## Update the operator

`helm upgrade` replaces the operator, and the groups go on meanwhile. An update restarts the members of all groups, one after another, only if its release notes say so. Other changes of the pods reach a member when its pod starts the next time, for whatever reason.
