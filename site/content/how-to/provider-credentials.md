# Hold AWS and Vault credentials

A credential is a set of files that a provider issues for one attempt and the Orker keeps fresh while the container runs: an AWS role's temporary keys, a Vault login, or a key from one of Vault's secrets engines. A value read once when the attempt starts is a secret; anything with an expiry OrkStack keeps fresh (an STS session, a Vault login or lease) is a credential. The value's lifetime decides which block an entry goes in, not the provider. The task logs in as itself, with its attempt's identity token. The Orker holds no AWS key or Vault token of its own.

## Try it on the local stack

`make up` and the quickstart declare Moto as the provider `aws` and a Vault development server as the provider `vault`. Both examples run in the namespace `providers`, which [automation/providers](/docs/examples/automation-providers/) declares:

```bash
orkctl automation apply examples/automation/providers.ork.yaml
orkctl -n providers orkflow create examples/aws-credentials.ork.yaml examples/vault-credentials.ork.yaml
orkctl -n providers run submit aws-credentials -w
orkctl -n providers run submit vault-credentials -w
```

- [aws-credentials](/docs/examples/aws-credentials/) holds a role's temporary keys and an identity token of its own.
- [vault-credentials](/docs/examples/vault-credentials/) holds an AWS key that Vault's aws secrets engine makes for this one attempt.

Each returns the access key id. The secret key is masked in its log, and a task may not return it.

## Hold an AWS role's keys

An `aws` credential is the role's session, from STS's web-identity exchange. It takes no `path`:

```yaml
tasks:
  - id: keys
    uses: shell
    credentials:
      - name: aws
        grant: aws-examples
    env:
      AWS_CONFIG_FILE: /orkstack/credentials/aws/config
```

The Orker writes `config`, `process.json`, `credentials` and `expiration` to `/orkstack/credentials/aws/`. OrkStack sets no environment variable, so the task's own `env:` points the AWS SDK or CLI at a file. `AWS_CONFIG_FILE` suits a long-lived process: its `credential_process` makes the SDK read fresh keys before the old ones expire. The image needs `cat` for that.

AWS cannot end a session early. Keys that a task copies out keep working until they expire.

## Hold a Vault login

A `vault` credential with no `path` is the login itself:

```yaml
    credentials:
      - name: vault
        grant: vault-examples
```

The task finds `token` and `address` in `/orkstack/credentials/vault/`. The Orker renews the login while the container runs and revokes it when the attempt ends. [secrets-from-vault](/docs/examples/secrets-from-vault/)'s `login` task holds one.

## Hold a leased credential from Vault

A `path` reads a secrets engine's path that answers with a lease:

```yaml
    credentials:
      - name: aws
        grant: vault-examples
        path: aws/creds/orkstack-examples
```

The Orker writes the whole answer as `secret.json`, and one file for each value, such as `access_key` and `secret_key`, or `username` and `password` for `database/creds/app`. It renews the lease at a third of its life. When Vault will not renew it any more, the Orker reads a new one, which brings **new values**: a program reads the files again when it reconnects. The lease ends with the attempt.

## When a refresh fails

`refresh: required`, the default, stops the container when a credential expires unrefreshed. The attempt fails `CREDENTIAL_REFRESH_FAILED` and is retried. With `refresh: best_effort`, the task runs on and the Orker logs a line. A provider that refuses three times over 30 seconds stops a `required` credential's container at once, and the attempt fails `CREDENTIAL_REFUSED`, which is not retried. Under `best_effort`, the Orker logs one line and refreshes no more.

## Let the namespace use them

Each credential names a grant of the namespace, and the grant must list the Orkflow. The namespace's `allowed_secrets` admits a login as `<provider>:<scheme>:<principal>` and a path as `<provider>:<path>`:

```yaml
settings:
  allowed_secrets:
    - "aws:sts:arn:aws:iam::123456789012:role/orkstack-examples"
    - "vault:auth:orkstack-examples"
    - "vault:aws/creds/orkstack-examples"
```

[Give a task an identity or a credential](/docs/build/identity-and-credentials/) shows how to define a grant with `orkctl`, and how a schedule, a trigger or an event source gets consent to start such a run.

## See also

- [PROVIDERS.md, "What a credential looks like in the container"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#what-a-credential-looks-like-in-the-container): the files and how a refresh swaps them
- [PROVIDERS.md, "Refresh"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#refresh): when a credential is refreshed, and what each failure does
- [PROVIDERS.md, "A credential"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#a-credential): an AWS role's session, file by file
- [PROVIDERS.md, "The vault type"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#the-vault-type): logins, leases, and the engines that issue on a write
- [DSL.md, "Credentials"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#credentials-credentials): every `credentials:` key
- [TASK_IDENTITY.md](https://github.com/orkstack/orkstack/blob/main/docs/TASK_IDENTITY.md): the identity token a login is made with
