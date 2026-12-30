# Run a group with the operator

The operator creates replication groups from a resource, `ChunkdbGroup`, and keeps their Services, certificates and passwords. It is in development. This version creates a group, keeps its status, changes the number of members, replaces a member, makes backups on a schedule, begins a new group with a backup, and takes the volumes of a deleted group over. It cannot yet restart or upgrade a member, enlarge a volume, or renew the certificates that it made. It reports such a change in the status and leaves the group alone. For a group with all these steps, use the [chart chunkdb](GROUP.md).

## Install

```sh
helm install chunkdb-operator charts/chunkdb-operator --namespace chunkdb-operator --create-namespace
```

Two replicas run and one of them works. With `watchNamespaces` the operator has rights only in the namespaces that you name. [values.yaml](../charts/chunkdb-operator/values.yaml) explains every setting.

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

## Back up the group

Make a volume claim for the backups that has nothing else in it, or a Secret with the files `accessKeyID` and `secretAccessKey` for a bucket with the S3 interface. Then add `backup` to the resource:

```yaml
spec:
  backup:
    schedule: "0 3 * * *"
    destination:
      s3:
        endpoint: https://s3.eu-central-1.amazonaws.com
        bucket: my-backups
        credentialsSecretName: world-bucket
    retention: {keep: 7}
```

For a claim, write `destination: {claimName: my-backups}`. The schedule is in UTC. An `http://` address needs `allowHTTP: true`, and then everybody on the way can read the backups.

The operator makes the CronJob `world-backup` and the user for it. A job copies from a healthy follower, checks the copy, stores it and deletes old ones. [What is stored](BACKUP.md#what-is-stored) and [the reasons of failures](BACKUP.md#if-a-backup-fails) are the same as for the chart. The jobs go on while the operator does not run.

- **Space:** each job makes a temporary volume like the one of a member. Its pod keeps it for up to a day, so that you can read the log. Set `staging.size` and `staging.className` for another one. It needs more than twice the size of a backup.
- **Time:** one try ends after `timeout`, 6 hours by default.
- **Image:** the job uses `podTemplate.imagePullSecrets` for the image of the operator too.

Make a backup now, for example before an upgrade:

```sh
kubectl -n maps create job world-backup-now --from=cronjob/world-backup
kubectl -n maps wait --for=condition=complete --timeout=30m job/world-backup-now
kubectl -n maps get chunkdbgroup world -o jsonpath='{.status.lastBackup}'
```

`status.lastBackup` has the name, the time and the size of the newest complete backup. Keep the name in another place too, because the status is lost with the cluster. `BackupRecent` becomes `False` if the backup that was due did not come, and its message and an event have the reason. The [rule for an alert](BACKUP.md#get-an-alert-when-backups-stop) works here with `cronjob="world-backup"`.

## Restore a backup into a new group

A restore always makes a new group. It never changes one that exists. If a part of the old group is left, read [All members are lost](https://github.com/chunkdb/chunkdb/blob/main/docs/backup/replication-group.md#all-members-are-lost) first, and make sure that no old member can start again.

Name the backup and its place in a new resource:

```yaml
apiVersion: chunkdb.eventvoid.dev/v1beta1
kind: ChunkdbGroup
metadata: {name: world-2, namespace: maps}
spec:
  members: 3
  image: ghcr.io/chunkdb/chunkdb:2.0.0
  storage: {size: 20Gi}
  restoreFrom:
    name: group-3a78d434c7124ad8a8baa1b094e8b041/20261230T030000Z-t4-i18211-9f3a2b1c8d7e6f50
    source:
      s3:
        endpoint: https://s3.eu-central-1.amazonaws.com
        bucket: my-backups
        credentialsSecretName: world-bucket
```

The name is the path of the `.ckst` file without its ending, as `status.lastBackup.name` of the old group has it. For a claim, write `source: {claimName: my-backups}`. The backup can also be one of the chart or of a standalone server.

The job `world-2-restore` fills the first volume. Then the operator creates the group on it, and the other members copy the data. `storage.size` needs more than twice the size of the backup.

- **Passwords:** the group gets new passwords for `admin` and for the users of the operator. All other users have the passwords and rights that they had in the backup.
- **Clients:** the group has a new ID. Restart the clients and drop their cached chunks, as step 8 of [All members are lost](https://github.com/chunkdb/chunkdb/blob/main/docs/backup/replication-group.md#all-members-are-lost) says.
- **The same name again:** the operator asks first. `VolumesExist` means that claims of another group with this name are left, and `OldSecrets` that its Secrets are. Delete them only if you do not need the old group any more.
- **A failure:** a job that cannot reach the backup tries again by itself. If `NeedsDecision` has the reason `RestoreFailed`, the message has the cause. Correct it, and delete the job with `kubectl -n maps delete job world-2-restore`. The operator starts a new one.

You can delete the resource and make it again at any time. The restore goes on where it was.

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
| `BackupRecent` | The newest backup is as young as `backup.schedule` asks. Only with `backup`. |

The operator writes the conditions. While it does not run, they keep their last value, so `Available` can say `True` for a group that has stopped. The group itself does not need the operator to go on or to elect a leader. Only the Services `world-leader` and `world-readers` stay as they were.

## Change the number of members

Set `spec.members` to 1, 3, 5 or 7. The operator changes one member at a time, and the group takes writes meanwhile. A new member copies the data first and gets its vote after that. A leader that has to leave hands over before it goes. `status.operation` shows the work, and an event tells its beginning and its end.

A member that has left keeps its volume for seven days, or longer while the group tolerates no failure. After that the operator deletes the claim. The names of members are never used again, so a group can have the members 0, 1 and 3.

## Replace a member

The operator replaces a member by itself if its claim is deleted or its volume is lost. A node that does not answer is no reason, because its server may still run. Make sure that the node does not come back, and ask for a successor:

```sh
kubectl -n maps annotate statefulset world-1 chunkdb.eventvoid.dev/replace=true
```

The others must still be a majority. The new member gets the vote of the old one after it has copied the data. A pod on a dead node stays until you delete the node, and does not disturb the group.

## Delete a group

`kubectl delete chunkdbgroup world` stops the members and keeps the volumes. A new resource with the same name continues with the same group and data. To delete the volumes too, set `volumes.onDelete: Delete` first.

The deletion waits for the operator. If it does not run, the resource stays with a time in `metadata.deletionTimestamp` until it runs again. Uninstall the operator only after the groups are deleted. `kubectl delete --cascade=orphan` leaves the servers running and keeps the volumes, also with `volumes.onDelete: Delete`, and a new resource with the same name adopts them.
