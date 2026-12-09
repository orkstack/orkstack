# Give a task an identity or a credential

A task can hold short-lived identity tokens, credentials and provider secrets, so you do not store a long-lived key for it. The Orkflow asks for them by name. The namespace's grants decide which provider and principal they come from. The deployment must run an identity issuer, and it must authenticate its callers with `auth.mode: enforce`. [Publish the task identity issuer](/docs/operate/task-identity/) sets up the issuer.

## Ask for an identity

Each identity is a token for one audience. OrkStack writes it to a file, and sets no environment variable for it:

```yaml
tasks:
  - id: upload
    uses: ghcr.io/acme/uploader@sha256:5f2a…
    identities:
      - name: gcp
        audience: //iam.googleapis.com/projects/123456/locations/global/workloadIdentityPools/ork/providers/ork
        ttl_seconds: 1800
        refresh: best_effort
```

The token is at `/orkstack/identity/<name>/token`. Its `env:` may point an SDK at that file. A task holds at most 8 identities. With `refresh: required`, an identity that expires unrefreshed stops the container. With `best_effort`, the task runs on, and the Orker logs a line.

## Ask for a credential through a grant

A credential is a bundle of files that a provider issues for one attempt, under a grant's principal:

```yaml
tasks:
  - id: migrate
    uses: ghcr.io/acme/migrate@sha256:9c1e…
    credentials:
      - name: aws
        grant: deployer
```

The files land in `/orkstack/credentials/<name>/`, and the Orker keeps them fresh while the container runs. A task holds at most 8 credentials. [Hold AWS and Vault credentials](/docs/build/provider-credentials/) shows each kind, with examples that run on the local stack.

## Define the grant in the namespace

A grant names a provider, the principal it acts as, and the Orkflows that may use it:

```bash
orkctl namespace update payments --grant deployer=aws:<role-arn> --grant-orkflow deployer=release-payments
```

The provider must be declared on the deployment. Add `--grant-current-only` to let only the current version of the Orkflow use the grant, and `--grant-origin` to limit it to one kind of start. OrkStack checks the grant when you create the Orkflow and again at each submit. A refusal names the grant reason, for example `GRANT_NOT_DEFINED`, `GRANT_NOT_PERMITTED` or `POOL_NO_PROVIDER`.

## Start it from a schedule, a trigger or an event source

A schedule, a trigger or an event source starts a run nobody submitted, so it needs consent to what its Orkflow asks for. Save it with `--consent`, using the digest `orkctl` shows you. A save that binds it needs that digest. A run started without consent does not hold an identity.

## Local runs

`orkctl task run` refuses a task that declares a credential, since a local run holds no identity to obtain one with. Give a provider's secret to a local run with `--secret`, from a local source.

## See also

- [DSL.md, "Task identity"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#task-identity-identities): every `identities:` key and its rule
- [DSL.md, "Credentials"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#credentials-credentials): every `credentials:` key and its rule
- [DSL.md, "Secrets from a provider"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#secrets-from-a-provider): a secret read through a grant
- [TASK_IDENTITY.md, "Consent"](https://github.com/orkstack/orkstack/blob/main/docs/TASK_IDENTITY.md#consent): what a consent covers
- [TASK_IDENTITY.md, "The mint"](https://github.com/orkstack/orkstack/blob/main/docs/TASK_IDENTITY.md#the-mint): when an attempt gets its tokens
- [PROVIDERS.md, "Grants"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#grants): every check a grant passes
- [PROVIDERS.md, "Refresh"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#refresh): what happens when a credential cannot be refreshed
- [Read secrets from Vault](/docs/build/secrets-from-vault/) and [Read secrets from AWS](/docs/build/secrets-from-aws/): a provider's secrets, read through a grant
- [Add a provider as an image](/docs/operate/provider-images/): a provider the deployment adds without a release
