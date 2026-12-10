# Read secrets from Vault

A task can read a Vault secret as itself. The Orker logs in at Vault's JWT auth with the attempt's identity token, as the role a grant of the namespace names, and reads each secret with that login. It writes each value to a file on memory. The Orker holds no Vault token of its own, and the task's log shows each value as `***`.

A value read once when the attempt starts is a secret; anything with an expiry OrkStack keeps fresh (an STS session, a Vault login or lease) is a credential, held under `credentials:` ([Hold AWS and Vault credentials](/docs/build/provider-credentials/)). The value's lifetime decides which block an entry goes in, not the provider.

## Try it on the local stack

`make up` and the quickstart run a Vault development server, declare it as the provider `vault`, and seed the secrets that [secrets-from-vault](/docs/examples/secrets-from-vault/) reads. The example runs in the namespace `providers`, which [automation/providers](/docs/examples/automation-providers/) declares with the grant `vault-examples`:

```bash
orkctl automation apply examples/automation/providers.ork.yaml
orkctl -n providers orkflow create examples/secrets-from-vault.ork.yaml
orkctl -n providers run submit secrets-from-vault -w
orkctl -n providers run logs <run id> -t read
```

The log prints the `greeting` and `password` fields' lengths and values, masked, and checks the whole secret as JSON without printing it.

## Name the secrets

A secret's `source` is `vault:<API path>`, and `#<field>` takes one field of it. Each secret names the grant it is read through:

```yaml
tasks:
  - id: read
    uses: shell
    secrets:
      # One field of a KV version 2 secret, by its data path.
      - name: greeting
        source: vault:secret/data/orkstack/example#greeting
        grant: vault-examples
      # One field of a KV version 1 secret.
      - name: password
        source: vault:kv/orkstack/example#password
        grant: vault-examples
      # The whole secret, as JSON.
      - name: example
        source: vault:secret/data/orkstack/example
        grant: vault-examples
```

The task reads them at `/orkstack/input/secrets/<name>`.

- Under a mount the provider lists in `kv2_mounts`, write the data path, `<mount>/data/<name>`. OrkStack refuses any other path there when you create the Orkflow.
- A string field is its text. A number, a boolean or an object is its JSON.
- With no `#<field>`, the value is the whole secret as JSON, and each value in it is masked too.

## Let the namespace read them

The namespace needs a grant at the provider, and its `allowed_secrets` must admit each path, without its `#<field>`:

```yaml
settings:
  allowed_secrets:
    - "vault:secret/data/orkstack/*"
    - "vault:kv/orkstack/*"
  identity:
    audiences:
      - vault.orkstack.invalid
    grants:
      vault-examples:
        provider: vault
        principal: orkstack-examples
        orkflows:
          - secrets-from-vault
```

The grant's `principal` is a Vault role of type `jwt` that trusts OrkStack's issuer, binds the provider's audience, and binds the subjects of the namespace's tasks. Each Orker's secret floor (`ORK_ORKER_SECRET_ALLOW`) must admit the same paths.

## On your own Vault

Declare the provider identically on the engine and every Orker:

```yaml
providers:
  vault:
    type: vault
    address: https://vault.internal:8200
    audience: vault.internal
    kv2_mounts:
      - secret
```

Give the role a `token_ttl` or `token_period` of at most the provider's `max_login_ttl` (1 hour by default), service tokens, and Vault's `default` policy. When the attempt ends, the Orker revokes its login. To hold the login itself, or a secret with a lease, see [Hold AWS and Vault credentials](/docs/build/provider-credentials/).

## When a read fails

The common codes; [PROVIDERS.md, "Failure reasons"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#failure-reasons) lists every one.


| Code | Meaning |
|---|---|
| `CREDENTIAL_REFUSED` | Vault refused the login. The message names what to change on the role. |
| `SECRET_ACCESS_DENIED` | Vault refused the read. |
| `SECRET_NOT_FOUND` | The path or the field is not there. |
| `PROVIDER_REQUEST_INVALID`, `SECRET_TOO_LARGE` | Vault called the request malformed, or a value is over 1 MiB. |
| `PROVIDER_UNAVAILABLE` | Vault did not answer in time, or answered with a status worth retrying (5xx, 429, a redirect). The attempt is retried. |
| `GRANT_NOT_PERMITTED`, `SECRET_SOURCE_NOT_ALLOWED` | The grant or `allowed_secrets` does not admit it. OrkStack refuses it at create or at submit. |

## See also

- [PROVIDERS.md, "The vault type"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#the-vault-type): every key, what a role must be, and how Vault's answers are read
- [PROVIDERS.md, "References"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#references): what a locator may hold, and its policy string
- [PROVIDERS.md, "Grants"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#grants): every check a grant passes
- [DSL.md, "Secrets from a provider"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#secrets-from-a-provider): the `secrets:` keys
- [ORKFLOW_PATTERNS.md, "Hand a task a secret"](https://github.com/orkstack/orkstack/blob/main/docs/ORKFLOW_PATTERNS.md#hand-a-task-a-secret): the pattern every provider example follows
- [Pass secrets and environment variables](/docs/build/secrets-and-env/): secrets from the Orker's environment or files, masking, and the two lists
