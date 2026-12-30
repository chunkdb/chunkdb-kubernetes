# Back up a server on a schedule

The chart `chunkdb` can run a job that copies the server with `BACKUP STREAM`, checks the copy, stores it and deletes old copies. The server stays available meanwhile.

## Turn it on

Create a user who can only make backups, and a Secret with the password:

```sh
(umask 077 && openssl rand -hex 24 > backup.password)
chunk-cli --uri chunk://admin@localhost:4242/ --new-password-file backup.password "CREATE USER backup PASSWORD"
chunk-cli --uri chunk://admin@localhost:4242/ "GRANT BACKUP ON * TO backup"
kubectl create secret generic world-backup --from-file=password=backup.password
```

For a [group](GROUP.md), send these statements to the leader and add `GRANT MONITOR ON * TO backup`. See [Groups](#groups).

Then choose one place for the backups.

**A bucket with the S3 interface.** Put the keys of its user into the files `accessKeyID` and `secretAccessKey`, and make a Secret of them:

```sh
kubectl create secret generic world-bucket --from-file=accessKeyID --from-file=secretAccessKey
helm upgrade world charts/chunkdb --reset-then-reuse-values \
  --set backup.enabled=true --set backup.existingSecret=world-backup \
  --set backup.s3.endpoint=https://s3.eu-central-1.amazonaws.com \
  --set backup.s3.bucket=my-backups --set backup.s3.existingSecret=world-bucket
```

- The Secret can also have `sessionToken` for a temporary login, and `ca.crt` with the certificate of a private CA. The certificate of the service is always checked. An `http://` address needs `backup.s3.allowHTTP=true`, and then everybody on the way can read the backups.
- The user needs the rights to list the bucket, to read, write and delete objects, and to list and end multipart uploads. Set `backup.s3.region` if it has no right to read the location of the bucket.
- In a bucket that keeps old versions, deleted backups take space until a rule of the bucket removes them.

**A volume claim.** Use one that has nothing else in it and does not share a disk with the server:

```sh
helm upgrade world charts/chunkdb --reset-then-reuse-values \
  --set backup.enabled=true --set backup.existingSecret=world-backup --set backup.existingClaim=my-backups
```

`--reset-then-reuse-values` keeps your settings and takes new defaults from the chart. With `--reuse-values` a release of an older chart has no defaults for backups.

Make the first backup now, and read what it says:

```sh
kubectl create job world-first-backup --from=cronjob/world-chunkdb-backup
kubectl wait --for=condition=complete --timeout=10m job/world-first-backup
kubectl logs job/world-first-backup
```

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `backup.schedule` | `0 3 * * *` | When to make a backup, in the format of cron, in UTC. Writes after the last backup are lost with the volume. |
| `backup.retention.keep` | `7` | Keeps this number of the newest backups. |
| `backup.retention.days` | `0` | Keeps also all backups that are younger than this. |
| `backup.staging.size` | `20Gi` | Space for a backup while it is made. It needs more than twice the size of a backup. |
| `backup.staging.storageClassName` | none | Takes this space from a new volume and not from the disk of the node. Use it for large data. |
| `backup.timeoutSeconds` | `21600` | The time limit of one try. The job with its repeats has 10 minutes more. |
| `backup.s3.prefix` | none | A folder in the bucket. |

With `tls.enabled` the job checks the certificate of the server, so the Secret of the certificate needs `ca.crt`.

## Groups

The job asks all members and copies from a healthy follower, the one that is least behind. If there is none, it takes the leader. One member that is away does not stop it. While no member leads, it takes the member with the newest data. Its log names the member.

The folder of the backups is `group-<group.id>`, and all members share it. The name of a backup also has the position in the log of the group, for example `20261230T030000Z-t4-i18211-9f3a2b1c8d7e6f50`. The backup with the highest term `t`, then the highest index `i`, is the newest. A restored group has a new ID and so a new folder.

## What is stored

Each backup is two files in a folder of its server:

```text
server-5d0c1f6c2f9e4b0f9f5a7f3f0a1b2c3d/20261230T030000Z-9f3a2b1c8d7e6f50.ckst
server-5d0c1f6c2f9e4b0f9f5a7f3f0a1b2c3d/20261230T030000Z-9f3a2b1c8d7e6f50.json
```

- `.ckst` has the data. Its content passed all checks of a restore before it was stored.
- `.json` has the time, the size and the SHA-256 sum of the data. The job writes it last. **A `.ckst` file without a `.json` file is incomplete. Do not use it.**
- The folder has the random ID of the data directory. A server with a new, empty or restored directory gets a new folder and never deletes the backups of the old one. Delete an old folder yourself when you do not need it any more.
- A copy of a volume has the same ID as the original. If you run both, give each its own bucket, prefix or claim.
- Backups hold all data and the password verifiers of all users, and they are not encrypted by the job. Limit who can read them.

The job deletes old backups only after it has stored a new one. If the clocks of the server, the job and the store differ by more than 15 minutes, it deletes nothing and fails with exit code 3. On a volume claim the time of a file is usually the clock of the node on which the job runs, so there the job can compare only the server with itself. It never deletes the newest one or one that a restore reads now, does not count incomplete ones, and leaves files alone that it did not write. It removes what an interrupted job left behind once that is older than `backup.timeoutSeconds` and one hour.

The time in a name is the clock of the server. If that clock was ahead for a while, later backups have an earlier time in their names. While such a time is in the future, the job neither counts nor deletes that backup, and its log names it. You can delete it yourself once the job has made as many backups after the correction as you want to keep. `backup.retention.days` trusts the clocks, `backup.retention.keep` only counts, so keep at least a few backups by number.

## Restore

1. Choose the newest backup that has both files, and download the `.ckst` file. Compare the time in the names with the time at which the store got the files. If they do not agree, a clock was wrong. In a bucket the time of the store counts. On a volume claim it can be just as wrong, so look at the data after the restore.
2. Compare the output of `sha256sum` with `sha256` in the `.json` file.
3. Restore it with the `chunkdb_restore` of your server version, as [Back up and restore data](https://github.com/chunkdb/chunkdb/blob/main/docs/BACKUP.md#2-verify-and-restore) describes.

Try this from time to time, before you need it.

### Restore inside the cluster

With the operator, use [restoreFrom](OPERATOR.md#restore-a-backup-into-a-new-group) in a new resource. For the chart, do it by hand as follows.

The image of the operator has the program `chunkdb-restore`. It downloads one backup, compares the SHA-256 sum, restores it with `chunkdb_restore` and sets an administrator. Run it in the image of the server, on the empty volume of the server that will use the data:

```sh
chunkdb-restore run \
  --name group-3a78d434c7124ad8a8baa1b094e8b041/20261230T030000Z-t4-i18211-9f3a2b1c8d7e6f50 \
  --dir /backups --data-dir /var/lib/chunkdb/data \
  --admin-user admin --admin-password-file /run/chunkdb/admin/password
```

- `--name` is the path of the backup without an ending. For a bucket, use the flags `--s3-endpoint`, `--s3-bucket`, `--s3-prefix` and `--s3-credentials-dir`.
- The volume needs space for two copies of the backup and the file itself. `--staging-dir` puts the file on another volume.
- Only one restore at a time can work on a volume. The program locks the file `chunkdb-restore.lock` beside the data directory for that, and the file stays. On a network file system without working locks, make sure yourself that no second one runs.
- The data directory gets its name only when everything is done. A repeat after a failure starts again, and a repeat after a success changes nothing. A directory with other data is refused.
- The pod needs the host name of the pod that will run the server, because a server refuses a directory that another host wrote. Set `hostname` in the pod, and check it with `--require-host`.
- While it downloads, a file with the ending `.hold` beside the backup keeps the scheduled jobs from deleting it. If the program may not write there, it says so and goes on.

Then start the server as [All members are lost](https://github.com/chunkdb/chunkdb/blob/main/docs/backup/replication-group.md#all-members-are-lost) describes from its step 4 on.

## Get an alert when backups stop

Nobody notices days without a backup unless something watches. The last success is in `kubectl get cronjob world-chunkdb-backup -o jsonpath='{.status.lastSuccessfulTime}'`, and [kube-state-metrics](https://github.com/kubernetes/kube-state-metrics) exports it. This rule for Prometheus fires if a daily backup is more than two hours late, also if there never was one:

```yaml
groups:
  - name: chunkdb-backup
    rules:
      - alert: ChunkdbBackupMissing
        expr: |
          time() - (
            kube_cronjob_status_last_successful_time{namespace="default", cronjob="world-chunkdb-backup"}
            or kube_cronjob_created{namespace="default", cronjob="world-chunkdb-backup"}
          ) > 26 * 3600
        for: 15m
        labels: {severity: critical}
        annotations:
          summary: "No complete backup by {{ $labels.namespace }}/{{ $labels.cronjob }} for more than 26 hours"
```

Set the namespace, the name of the CronJob and the hours to yours. A job that could not delete old backups counts as a failure here.

## If a backup fails

`kubectl logs job/<name>` has the reason of a failure.

| Exit code | Meaning |
|---|---|
| 1 | No backup was made. Kubernetes repeats the job up to two times. |
| 2 | A setting is wrong. |
| 3 | The new backup is complete, but old ones could not be deleted. Check the rights of the bucket. |

- **`BUSY`**: another backup of this server runs. If backups take longer than the time between two of them, make them less often.
- **`context deadline exceeded`**: one try took longer than `backup.timeoutSeconds`. Raise it.
- **`DeadlineExceeded`** in `kubectl describe job/<name>`: Kubernetes ended the job, because the pod could not start or the repeats took too long. There is no log then. Look at the events of the namespace.
- **The node of a job does not answer**: that job stays unfinished until the node is back or removed from the cluster. Later jobs run all the same, but a claim with `ReadWriteOnce` can stay bound to the node.
- **`AUTH_FAILED`, `PERMISSION_DENIED`**: check the password in the Secret and the right `BACKUP`.
- **`no space left on device`, or the pod was evicted**: raise `backup.staging.size`. If the claim with the backups is full, no new backup fits. Give it more space.
- **`ExpiredToken`, `InvalidAccessKeyId`, `SignatureDoesNotMatch`, `AccessDenied`**: renew the Secret of the bucket. The next job uses it.
- **The clock of the server, the store or the job is named**: correct the clocks of the nodes. The new backup is complete.
- **The pod stays `Pending`**: no node has the space of `backup.staging.size` free. Set `backup.staging.storageClassName`.
