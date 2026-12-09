# Security model

Learn what an activity container can reach, what OrkStack refuses to run, and where the trust boundary sits.

```yaml
    secrets:
      - name: git-token
        source: env:GIT_TOKEN
```

This is what the header of [`examples/config-from-git.ork.yaml`](https://github.com/orkstack/orkstack/blob/main/examples/config-from-git.ork.yaml) tells you to add for a private repository. The Orker reads the token from its own environment and gives the container a read-only file. The container never sees the source.

## The Orker is the boundary

The Orker is the only process that talks to the container runtime. It checks each attempt against the namespace's and the deployment's policies when it dispatches the attempt. An activity container gets no Temporal, storage or OrkStack credentials, unless you hand it a secret on purpose.

A container sees only what the Orker mounts. Its inputs are read-only, and its outputs go to `/orkstack/output/`. Its root filesystem is read-only, and it has no Linux capabilities. Pinned tasks also get `/orkstack/shared/`, which only their pin can see.

## What OrkStack refuses

OrkStack refuses to start a container in privileged mode, in a host namespace, or with an extra capability or device. It refuses any bind mount from the host, and the Docker socket. It accepts only two network modes, `default` and `none`. No task field can ask for any of these.

Every container also runs with `no-new-privileges`, the runtime's default seccomp profile, an init process, and a process limit of 512 by default. Its CPU and memory are always limited.

## Resources

A task that requests no resources gets 1 CPU and 1 GiB of memory by default. The Orker caps requests at 8 CPU and 16 GiB by default. A request above a cap fails the task. OrkStack never reduces it silently, so a task never runs with less than it asked for.

## Secrets

A task names each secret and its source in `secrets:`. The source is `env:NAME`, a variable in the Orker's environment, or `file:/path`, a file the Orker reads. The Orker reads the value when it dispatches the attempt, and writes it to a read-only file under `/orkstack/input/secrets/`. The file lives in memory-backed storage on the Orker's host, never on disk, and the Orker removes it when the attempt ends. An Orker with no such storage fails a task that names a secret with `SECRETS_STORAGE_UNAVAILABLE`. A killed Orker may leave the file until its next boot.

The Orker replaces each occurrence of a secret's value with `***` in the task's logs. A secret that sets `mask: false` is not masked. Masking is a guard against accidents, not a boundary: a task that prints a value in a form the Orker does not recognize is not masked.

A secret value does not appear in the Orkflow, the logs, the archive or `task.json`. Two lists must both allow a source: the Orker's floor, set by `ORK_ORKER_SECRET_ALLOW`, and the namespace's `--allow-secret` list. Neither can allow the Orker's own sources: its settings, its process files, and its configuration and credential files.

An `env:` value in a task is configuration. It is stored in the Orkflow, so put credentials in `secrets:`, never in `env:`.

## Trust zones

Every Orker of a deployment writes results to one bucket, so a stolen Orker of any pool can plant a result another namespace's task reads. Namespaces and pools share a deployment between teams; they do not wall them off. Give each trust zone, such as production and development, a deployment of its own: its own bucket, credentials, Temporal namespace, engines and Orkers.

Inside a deployment, `ORK_ORKER_NAMESPACES` lists the namespaces an Orker serves. A task of any other namespace fails `NAMESPACE_NOT_SERVED` before the Orker reads or writes anything of it. It guards against wrong routing, not against a stolen credential.

## Callers and the principal

With `auth.mode` set to `observe` or `enforce`, OrkStack checks each caller's token itself, decides every request against roles, and records the caller as verified. By default it does not: your gateway authenticates callers and may assert a caller's name in the `Ork-Principal` header, which OrkStack records as asserted and never presents as a verified identity.

The quickstart runs with `auth.mode` set to `enforce`, so every request there carries a token, and `orkctl` uses the admin token the stack writes.

Trigger tokens and await callback tokens are shown once. OrkStack stores only a salted hash of each.

## Identities, credentials and grants

A task can hold identity tokens and provider credentials, and each is issued to one attempt. An identity token names the attempt and is accepted by no OrkStack API. A namespace's grant says which principal of a provider its tasks may act as. A task names the grant, never the principal. Service accounts store public keys only.

Task identity needs `auth.mode` set to `enforce`. The Orker writes these files where the host keeps them in memory, when it can.

## The web UI

The engine serves the web UI on its own API port, so the UI's calls and live streams are same-origin. The engine admits a live stream from its own origin only, unless `ORK_WS_ALLOWED_ORIGINS` lists another, and the UI needs no entry. Serving the UI adds no login: a browser reaches it through the same gateway as any other caller.

The page runs under a strict content security policy. It runs only scripts from its own origin, plus the two inline scripts its build names by hash. It refuses to be framed by another site.

The engine answers only the names it knows: an IP address, `localhost` and the names under it, a name without a dot, the host in `ORK_HTTP_ADDR`, and any name listed in `ORK_ALLOWED_HOSTS`. A name without a dot resolves only on the local network. The engine refuses a request under any other `Host` header. A web page that reaches the engine by DNS rebinding through a public name sends such a `Host`, so it is refused. The admin listener, which serves `/metrics`, answers the same names, plus any listed in `ORK_ADMIN_ALLOWED_HOSTS`.

## What this does not cover

- Who holds a token, and how your identity provider signs people in. With `auth.mode` set to `asserted`, the gateway in front of the API is the only check on callers. Binding the API to loopback, as the quickstart does, limits which machines can connect. It does not check who they are.
- Encryption in transit. The engine serves plain HTTP unless you set `engine.tls.cert_file` and `engine.tls.key_file`. Temporal connections take `temporal.tls.*`. Encrypt the connection to object storage yourself.
- Network policy. Egress from the `default` network is not filtered.
- What a workload does with a secret it was given.
- How strong the container isolation is. This page makes no claim about it.

## See also

- [docs/SECURITY_MODEL.md, Who holds what](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#who-holds-what): what each component holds, and what it never holds.
- [docs/SECURITY_MODEL.md, What the Orker refuses](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#what-the-orker-refuses): the refusals, and the container profile.
- [docs/SECURITY_MODEL.md, Secrets](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#secrets): sources, lists and refusals.
- [docs/DEPLOY.md, Trust zones: a deployment per zone](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#trust-zones-a-deployment-per-zone): what to give each zone, and what the namespace list guards.
- [docs/SECURITY_MODEL.md, Transport, listeners and configuration](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#transport-listeners-and-configuration): the API listener, the web UI on it, and the admin listener.
- [docs/PAYLOAD_ENCRYPTION.md, The archive of a run that does not open](https://github.com/orkstack/orkstack/blob/main/docs/PAYLOAD_ENCRYPTION.md#the-archive-of-a-run-that-does-not-open): payload encryption, enabled by default and encrypting only what a namespace selects a key for, and how a run that does not open is still archived.
- [docs/SECURITY_MODEL.md, What this model does not cover](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#what-this-model-does-not-cover): the areas left to the deployment.
