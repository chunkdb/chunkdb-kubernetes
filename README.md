# chunkdb on Kubernetes

Run [chunkdb](https://github.com/chunkdb/chunkdb), a database for grid data, in a Kubernetes cluster.

This repository is in development and has no release yet. The first one comes with chunkdb 2.0.

| Path | Content |
|---|---|
| `charts/chunkdb` | Helm chart for one standalone server, or for a [replication group](docs/GROUP.md) of three or more servers. Each server has its own volume. |
| `charts/chunkdb-operator` | Helm chart for the operator and its resource `ChunkdbGroup`, which describes a replication group. It is in development and creates groups. See [what it can do](docs/OPERATOR.md). |

You need Kubernetes 1.35 or later, Helm 3.14 or later, and a storage class. The chart uses the image of server version 2.0.0. Until that version is published, build the image from the server repository, push it to a registry of yours, and set `image.repository` and `image.tag`. Backup jobs also need the image that the `Dockerfile` here builds, in `backup.image`.

## Quick start

Install a server with a volume of 10 GiB:

```sh
git clone https://github.com/chunkdb/chunkdb-kubernetes.git
cd chunkdb-kubernetes
helm install world charts/chunkdb --wait
```

Read the password of the first administrator, and connect with [chunk-cli](https://github.com/chunkdb/chunk-cli):

```sh
export CHUNKDB_PASSWORD=$(kubectl get secret world-chunkdb-admin -o go-template='{{.data.password | base64decode}}')
kubectl port-forward service/world-chunkdb 4242:4242 &
chunk-cli --uri chunk://admin@localhost:4242/ "CREATE TABLE world (kind u8) CHUNK 16 x 16"
chunk-cli --uri chunk://admin@localhost:4242/ "SET BLOCK 1 2 IN world kind = 7"
chunk-cli --uri chunk://admin@localhost:4242/ "GET BLOCK 1 2 FROM world"
```

Programs in the same namespace connect to `chunk://admin@world-chunkdb.<namespace>.svc:4242/`.

## Settings

[values.yaml](charts/chunkdb/values.yaml) explains every setting. These matter most:

| Setting | Default | Meaning |
|---|---|---|
| `persistence.size` | `10Gi` | Size of the volume. |
| `auth.existingSecret` | none | Your own Secret with the first password. Without it the chart makes a random one. Set it if a tool renders the chart without access to the cluster, because it would replace the password in the Secret at each run. |
| `tls.enabled` | `false` | Encrypts connections. Needs a Secret in `tls.secretName` or an issuer of cert-manager in `tls.certManager.issuerRef.name`. |
| `networkPolicy.clients` | the namespace | Who can connect. The network of the cluster has to enforce policies. |
| `flags` | `workers: 4` | [Server flags](https://github.com/chunkdb/chunkdb/blob/main/docs/SERVER_FLAGS.md) by name. |
| `metrics.enabled` | `false` | Runs the Prometheus exporter beside the server. |
| `backup.enabled` | `false` | Makes [backups on a schedule](docs/BACKUP.md) in a bucket or a volume claim. |
| `resources` | requests only | CPU and memory. With a memory limit, also set `flags.cache-max-bytes`. |

The pod runs as user 999 with a read-only root file system and without a token for the Kubernetes API. The volume and `/tmp` are writable.

## Use TLS

```sh
helm upgrade world charts/chunkdb --reset-then-reuse-values --set tls.enabled=true --set tls.certManager.issuerRef.name=my-issuer
```

The server takes a renewed certificate by itself, about 10 seconds after Kubernetes has put it into the pod.

## Run a group

Three servers keep the same data. The group goes on when one of them fails, and a restart does not stop it. See [Run a replication group](docs/GROUP.md). A tool that renders the chart without access to the cluster needs your own Secrets for a group.

## Export metrics

Create a user with the right `MONITOR` and a Secret with its password, then turn the exporter on:

```sh
(umask 077 && openssl rand -hex 24 > monitor.password)
chunk-cli --uri chunk://admin@localhost:4242/ --new-password-file monitor.password "CREATE USER monitor PASSWORD"
chunk-cli --uri chunk://admin@localhost:4242/ "GRANT MONITOR ON * TO monitor"
kubectl create secret generic world-monitor --from-file=password=monitor.password
helm upgrade world charts/chunkdb --reset-then-reuse-values --set metrics.enabled=true --set metrics.existingSecret=world-monitor
```

Set `metrics.podMonitor.enabled` if you use the Prometheus operator, and add its namespace to `networkPolicy.monitoring`.

## Restart, upgrade and uninstall

- One server runs on one volume, so a restart or an upgrade stops the service for a short time. The server gets 120 seconds for a clean stop, and 24 hours to recover before Kubernetes restarts it.
- `helm uninstall` keeps the volume claim `data-world-chunkdb-0` and the Secret `world-chunkdb-admin`. A new install with the same release name in the same namespace uses them again. Keep the name, because the server refuses a volume that a pod with another name wrote.
- To delete all data, run `kubectl delete pvc/data-world-chunkdb-0 secret/world-chunkdb-admin` after `helm uninstall`.
- Back up the server [on a schedule](docs/BACKUP.md), or by hand with `BACKUP STREAM`, for example with [chunk-cli](https://github.com/chunkdb/chunk-cli/blob/main/docs/BACKUP.md). `BACKUP TO` refuses a volume that the group of the pod can write.

A StatefulSet cannot change the size of its volume. If the storage class allows it, grow the claim and create the StatefulSet again. The server goes on meanwhile:

```sh
kubectl patch pvc data-world-chunkdb-0 --patch '{"spec":{"resources":{"requests":{"storage":"50Gi"}}}}'
kubectl delete statefulset world-chunkdb --cascade=orphan
helm upgrade world charts/chunkdb --reset-then-reuse-values --set persistence.size=50Gi
```

## Development

Run `go generate ./...` after a change in `api/`, and `go test ./internal/objects ./test/charts -update` after a wanted change of the objects. `test/e2e` has the tests for a kind cluster. `go test ./internal/plan -run TestController -thorough` stops the operator at every one of its requests.

## License

[MIT](LICENSE)
