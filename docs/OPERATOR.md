# Run a group with the operator

The operator creates replication groups from a resource, `ChunkdbGroup`, and keeps their Services, certificates and passwords. It is in development. This version creates a group, keeps its status, makes backups on a schedule, and takes the volumes of a deleted group over. It cannot yet change the number of members, restart or upgrade a member, replace one, enlarge a volume, restore a backup, or renew the certificates that it made. It reports such a change in the status and leaves the group alone. For a group with all these steps, use the [chart chunkdb](GROUP.md).

## Install

```sh
helm install chunkdb-operator charts/chunkdb-operator --namespace chunkdb-operator --create-namespace
```

Two replicas run and one of them works. With `watchNamespaces` the operator has rights only in the namespaces that you name. [values.yaml](../charts/chunkdb-operator/values.yaml) explains every setting.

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

Without `tls`, the operator makes a CA for the group and a certificate for 90 days. An event warns 30 days before its end. Set `tls.issuerRef` to use cert-manager, or `tls.secretName` for a Secret of your own with `tls.crt`, `tls.key` and `ca.crt`.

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

If all members are lost, restore a backup by hand. [chunkdb-restore](BACKUP.md#restore-inside-the-cluster) does the first part.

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
| `BackupRecent` | The newest backup is as young as `backup.schedule` asks. Only with `backup`. |

## Delete a group

`kubectl delete chunkdbgroup world` stops the members and keeps the volumes. A new resource with the same name continues with the same group and data. To delete the volumes too, set `volumes.onDelete: Delete` first.
