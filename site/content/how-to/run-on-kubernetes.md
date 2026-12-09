# Run Orkers on Kubernetes

Each Orker pod runs a Docker engine of its own, in a sidecar container. The Orker's tasks run in that engine. They never use the node's container runtime or the node's Docker socket.

## Choose a shape

The repository ships two kustomize bases in [`deploy/kubernetes/`](https://github.com/orkstack/orkstack/tree/main/deploy/kubernetes). Use `orker-userns/` unless your nodes cannot run it.

| Base | Needs | Privileged on the node |
|---|---|---|
| `orker-userns/` (prefer it) | user namespaces and the `orkstack-engine` RuntimeClass | nothing |
| `orker-privileged/` | a namespace that admits privileged pods | the engine container, never a task |

## Before you start

Both shapes need the `privileged` Pod Security level in the namespace the Orkers run in.

The user-namespaced shape needs user namespaces (`hostUsers: false`) on each node. It also needs a containerd runtime handler named `orkstack-engine` with `cgroup_writable = true`. In containerd 2's configuration (version 3), add:

```toml
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.orkstack-engine]
  runtime_type = 'io.containerd.runc.v2'
  cgroup_writable = true
  [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.orkstack-engine.options]
    SystemdCgroup = true
```

For a version 2 configuration file, the table name is different. [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#orkers-on-kubernetes) gives it.

Restart containerd on each node. The base declares the RuntimeClass, so you do not write it yourself.

## Deploy

Make an overlay directory of your own. Its `kustomization.yaml` uses the base and names the release's `orker` image by digest:

```yaml
# kustomization.yaml
resources:
  - <your clone>/deploy/kubernetes/orker-userns
images:
  - name: orker
    newName: ghcr.io/orkstack/orker
    digest: sha256:<the release's orker digest>
```

A release's `orker` image is `ghcr.io/orkstack/orker`, tagged with its version, such as `0.3.0`. To run a commit that no release holds, build the `orker` image from a clone (`deploy/source/Dockerfile`, target `orker`), push it to your registry, and name that image instead.

Next, create the settings the Orker reads. `orkstack.env` holds the ConfigMap's settings, such as `ORK_TEMPORAL_ADDRESS`, `ORK_ARTIFACT_BACKEND=s3`, `ORK_S3_ENDPOINT` and `ORK_S3_BUCKET`. `s3.env` holds `ORK_S3_ACCESS_KEY` and `ORK_S3_SECRET_KEY`. Keep `s3.env` out of version control.

Put both env files in the overlay directory. Then run these commands there, in the namespace the Orkers run in:

```bash
kubectl create configmap orkstack --from-env-file=orkstack.env
kubectl create secret generic orkstack-s3 --from-env-file=s3.env
kubectl apply -k .
```

## Give tasks their secrets

The Orker pods hold no service-account token, and a task cannot read the Orker's own settings or its S3 keys. A task may name as a secret only a key of the `orkstack-task-secrets` Secret. Create it with one key for each value your tasks read:

```bash
kubectl create secret generic orkstack-task-secrets --from-file=db-password=./db-password
```

The bases mount that Secret in the Orker container at `/etc/orkstack/task-secrets`. A task names a key by its path there:

```yaml
secrets:
  - name: db-password
    source: file:/etc/orkstack/task-secrets/db-password
```

The Secret is optional, so the pods start without it. A task that names any other source fails with `SECRET_NOT_PERMITTED`. To name other task-secret sources, set `ORK_ORKER_SECRET_ALLOW` on the `orker` container in your overlay, as [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#secrets-on-a-shared-pool) describes.

## Check your cluster

Before you send real runs to the cluster, run the repository's check against it, from a clone of the release you deploy. It needs the settings you just created:

```bash
scripts/k8s-orker-check.sh --context <your context> --server <your ork engine> --orker-image <the release's orker image, by digest> --settings-from <the namespace of your settings>
```

It refuses, with the reason, whatever the bases need and the cluster lacks: the Kubernetes version, the `orkstack-engine` RuntimeClass and its handler, Pod Security admitting each shape, or Temporal, the object store or a registry it cannot reach. Then it runs both shapes in a namespace of its own and deletes it. It creates nothing cluster-wide. Its Orkers serve only the pool `k8s-check`, so they take no other run's tasks. [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#orkers-on-kubernetes) lists every check, its options, and what it leaves in OrkStack.

## Check it works

```bash
kubectl rollout status deployment/orker
orkctl orker list
```

`kubectl rollout status` returns once the pods are ready. Both bases start two replicas, so `orkctl orker list` should show two Orkers. Each one is named `<pod>.<namespace>`, with STATE `ready` and CAPACITY `4 cpu, 8Gi`.

## Keep in mind

- The work root is one volume at one path in both containers. If the engine sees it at another path, the Orker refuses to start with `WORKDIR_NOT_BINDABLE`, and the pod never becomes ready.
- Every task runs inside the pod's cgroup. The bases declare the Orker's capacity, 4 cpu and 8Gi, and give the engine container that plus room for the daemon: 5 cpu and 9Gi. The Orker admits no more tasks than fit in its capacity, so change the capacity and the engine's resources together.
- Only `orker-privileged/` records what each task used: its CPU time and peak memory, read from the task's cgroup. Under `orker-userns/`, every attempt says its usage is `DISABLED`, because reading it there would mean showing the Orker's credentials to the engine. If an engine container of `orker-privileged/` is killed without a chance to stop, deleting its pod can hang until the cgroup mount it left is removed on the node.
- A task may ask for at most 1 cpu and 2Gi, the bases' per-task cap. A run with a task that asks for more is refused when it is submitted, with `RESOURCES_UNSATISFIABLE`.
- Keep every Orker of a pool on the same settings: caps, default request, capacity, `max_concurrent`, secret schemes and floor, `env` allow-list, registry credentials, and whether a task can run as the Orker's own user. A task that lands on an Orker that will not run it fails its run. A rolling update runs old and new pods side by side, so to change a setting with runs in flight, widen it on every Orker before any task needs more, and narrow it only once no run needs it. [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#every-orker-of-a-pool-has-the-same-settings) gives the steps.
- `network: none` and `network: default` both work. The default network reaches what the pod reaches, cluster Services included. If the cluster routes `172.17.0.0/16`, give the engine's bridge a free range with `--bip`, as [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#orkers-on-kubernetes) describes.
- Deleting an Orker's pod stops it drain-first: it takes no new work and lets running tasks finish for up to its stop grace, 24 hours by default. The bases give the pod `terminationGracePeriodSeconds: 87300` to cover that. Cluster Autoscaler, node upgrades and spot notices can kill a pod sooner, and a task the Orker is still running then is lost, not handed back: lower `ORK_ORKER_STOP_GRACE` to what they allow.
- On a versioned fleet, run each release's Orkers as their own Deployment, and delete the old one only after `orkctl release wait` exits 0. A rolling update of one Deployment stops the old release's last Orkers early, and its runs' next tasks wait until one returns.
- Docker's rootless engine image (`docker:dind-rootless`) is not supported, because it applies none of the container limits.
- `ork` answers a `Host` with a dot only when it is listed. If you reach it as `ork.<namespace>`, by its full Service name or through an Ingress host, set `ORK_ALLOWED_HOSTS` to that name on the engine. A NodePort, a port-forward and the Service name from its own namespace work as they are.

CI runs the same check on a kind cluster, both shapes, on every change to what the bases run and every day. See [`.github/workflows/kind-orker.yml`](https://github.com/orkstack/orkstack/blob/main/.github/workflows/kind-orker.yml) and [`scripts/kind-orker.sh`](https://github.com/orkstack/orkstack/blob/main/scripts/kind-orker.sh).

## See also

- [DEPLOY.md, "Orkers on Kubernetes"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#orkers-on-kubernetes): the full reference, with sizing, the RuntimeClass and the proof
- [DEPLOY.md, "Every Orker of a pool has the same settings"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#every-orker-of-a-pool-has-the-same-settings): the settings a pool's Orkers share, and how to change one with runs in flight
- [DEPLOY.md, "Secrets on a shared pool"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#secrets-on-a-shared-pool): the secret floor, and how it combines with a namespace's own list
- [DEPLOY.md, "The web UI"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#the-web-ui): the names the engine answers to, and `ORK_ALLOWED_HOSTS`
- [SECURITY_MODEL.md, "The Orker's own access to the host"](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#the-orkers-own-access-to-the-host): how much each shape trusts its engine
- [PROOFS.md, "5. The CI job graph"](https://github.com/orkstack/orkstack/blob/main/docs/PROOFS.md#5-the-ci-job-graph): where the kind check runs, beside the proof tiers
- Next: [Deploy OrkStack](/docs/deploy/architecture/), [Choose where tasks run](/docs/build/choose-where-tasks-run/)
