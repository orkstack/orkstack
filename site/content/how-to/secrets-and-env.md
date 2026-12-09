# Pass secrets and environment variables

Give a task a secret as a file under `/orkstack/input/secrets/`, and plain settings with `env:`. A secret never goes into the Orkflow, and a value in `env:` is configuration, not a secret.

## Example

[`examples/config-from-git.ork.yaml`](https://github.com/orkstack/orkstack/blob/main/examples/config-from-git.ork.yaml) reads a public repository, so it needs no secret. To read a private one, copy it and give both git tasks a token from the Orker's environment, as its header says. Its `resolve` task then looks like this:

```yaml
  - id: resolve
    uses: git
    retry:
      maximum_attempts: 3
      initial_interval_seconds: 2
    secrets:
      - name: git-token
        source: env:GIT_TOKEN
    with:
      op: resolve
      url: '{{ .inputs.repo }}'
      ref: '{{ .inputs.ref }}'
      tokenSecret: git-token
```

Set `GIT_TOKEN` in the environment of every Orker that runs `resolve`. Do not put it in the Orkflow. Then give your copy a `version:` of its own, because a store refuses different bytes under one it holds, create it, and run it against your repository, naming the branch and a file it holds:

```bash
orkctl orkflow create config-from-git.ork.yaml
orkctl run submit config-from-git -i repo=https://git.example.com/acme/app.git -i ref=main -i readme_path=README.md -w
```

`tokenSecret: git-token` names the secret whose file holds the token. The Orker reads `GIT_TOKEN` and writes the file, and the `git` activity reads that file.

## Name a secret

- `name` matches `^[A-Za-z0-9._-]{1,128}$`. It cannot be `.` or `..`.
- `source` is `env:NAME` to read a variable on the Orker, or `file:/path` to read a file on the Orker's host. A `file:` path is absolute, has no `..`, `.` or empty segment, and is at most 4096 bytes.
- The task reads the secret at `/orkstack/input/secrets/<name>`. The file is read-only, and it holds the exact bytes.
- The Orker resolves each secret when it starts the attempt. The value never appears in the Orkflow, the run's history or `task.json`.

## Where secrets are held

An Orker keeps a task's secret values in memory, on storage that is never written to disk (`orker.secrets.dir`, `memory` by default). An Orker with no such storage fails a task that names a secret with `SECRETS_STORAGE_UNAVAILABLE`, rather than write the value to disk.

## Masking in logs

If the task prints a secret, its logs show `***` instead. That covers the live log, `stdout.log` and `stderr.log`, exported logs and failure messages, and the value's base64, hex and URL-encoded forms too.

- A value shorter than 8 bytes is not masked. The task's log says so.
- `mask: false` on a secret leaves it unmasked. Use it only for configuration that is delivered as a secret.
- An operator can turn masking off on every Orker of a pool with `orker.log.mask_secrets: false`.
- Masking catches accidents. A task that reverses, splits or encrypts a value gets it past the mask.

```yaml
    secrets:
      - name: region-config
        source: file:/etc/orkstack/tasks/region
        mask: false
```

## Do not return a secret

A task whose `values.json` holds one of its own secrets fails `VALUES_CONTAIN_SECRET`, and nothing is stored. A result is kept in the run's history, where anyone who reads the run sees it. Return the secret's name, or put the value in an artifact for a reader who may see it. `orker.values.refuse_secrets: false` turns the check off.

## Allow a source

A source must pass two lists. Each list matches `scheme:pattern`, and `*` matches within one path segment.

| List | Set by | Checked |
|---|---|---|
| The Orker's floor | `ORK_ORKER_SECRET_ALLOW` on each Orker. An empty value allows every `env` and `file` source except the Orker's own, and the Orker warns at boot. | When the Orker starts the attempt |
| The namespace's list | `orkctl namespace update <name> --allow-secret 'env:GIT_*'`. An empty list is unrestricted. | At create and at every submit |

## Read a secret from Vault or AWS

A source can also name a provider the deployment declares, such as `vault:secret/data/app/db#password` or `aws:ssm:/app/api-token`. The task then reads the secret as itself, through a grant of its namespace, and the Orker holds no key that reads it. See [Read secrets from Vault](/docs/build/secrets-from-vault/) and [Read secrets from AWS](/docs/build/secrets-from-aws/).

## Set environment variables

`env:` on a task sets variables for its container. The container gets the image's own variables plus these. OrkStack adds none.

```yaml
    env:
      TZ: Europe/Berlin
```

In [`examples/poll-until-ready.ork.yaml`](https://github.com/orkstack/orkstack/blob/main/examples/poll-until-ready.ork.yaml), this sets `TZ`, so that jq formats a local time.

- A value in `env:` is stored in the Orkflow. Never put a secret there.
- `env:` grants no credential, no privilege and no host access.
- A `with:` value can read a variable of the Orker with `{{ env "NAME" }}`. That works only when the Orker lists `NAME` in `ORK_ORKER_ENV_ALLOWLIST`.

## Test it locally

`orkctl task run -f <path> -t <id>` runs one task on your machine. Supply each declared secret with `--secret NAME=env:VAR` or `--secret NAME=file:PATH`. Or skip one with `--omit-secret NAME`.

## When a secret fails

| Code | Category | Meaning | Retried under `retry:` |
|---|---|---|---|
| `SECRET_NOT_PERMITTED` | ContractViolation | The source is outside the Orker's floor, or is one of the Orker's own. | no |
| `SECRET_SCHEME_FORBIDDEN` | ContractViolation | The Orker does not read that kind of source. | no |
| `SECRET_UNRESOLVED` | InfrastructureError | The variable is unset, or the file cannot be read. | yes |
| `VALUES_CONTAIN_SECRET` | ContractViolation | `values.json` holds one of the task's secrets. | no |
| `MASK_CAPACITY_EXCEEDED` | ContractViolation | The task's secrets are too many or too large to mask. The container did not start. | no |

## Limits

- Do not cache a task that mounts a secret. A cache hit reads no secret. See [Reuse an earlier result](/docs/build/cache/).
- Do not copy a secret into `/orkstack/shared` or `/orkstack/output`. Those files stay on disk for the life of the attempt or the pin.

## See also

- [Security model, “Secrets”](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#secrets): how values are resolved and kept out of records
- [Security model, “Masking and its limits”](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#masking-and-its-limits): what masking catches and what it does not
- [Security model, “Which sources may be named”](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#which-sources-may-be-named): the two lists in full
- [Security model, “The Orker's own sources”](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#the-orkers-own-sources): what no floor admits, and why
- [Security model, “Environment values are configuration”](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#environment-values-are-configuration): what `env:` may and may not hold
- [DEPLOY, “Secrets on a shared pool”](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#secrets-on-a-shared-pool): operator settings
