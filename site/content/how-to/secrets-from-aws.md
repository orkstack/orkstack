# Read secrets from AWS

A task can read Parameter Store parameters, Secrets Manager secrets, and KMS ciphertexts as itself. The Orker exchanges the attempt's identity token at STS for a session of the role a grant of the namespace names, reads each secret with that session, and writes each value to a file on memory. The Orker reads no AWS key from its own environment, and the task's log shows each value as `***`.

Each read happens once, when the attempt starts, even for a secret Secrets Manager rotates. Anything with an expiry OrkStack keeps fresh (an STS session, a Vault login or lease) is a credential, held under `credentials:` ([Hold AWS and Vault credentials](/docs/build/provider-credentials/)). The value's lifetime decides which block an entry goes in, not the provider.

## Try it on the local stack

`make up` and the quickstart run Moto in place of AWS, declare it as the provider `aws`, and seed the values the examples read. The examples run in the namespace `providers`, which [automation/providers](/docs/examples/automation-providers/) declares with the grant `aws-examples`:

```bash
orkctl automation apply examples/automation/providers.ork.yaml
orkctl -n providers orkflow create examples/secrets-from-aws.ork.yaml
orkctl -n providers run submit secrets-from-aws -w
orkctl -n providers run logs <run id> -t read
```

[secrets-from-aws](/docs/examples/secrets-from-aws/) reads two parameters, one field of a JSON secret and the whole secret. Its log prints the three values' lengths and the values, masked, and checks the whole secret without printing it. Moto checks no trust policy, so it shows how the mechanism works and protects nothing.

## Read Parameter Store and Secrets Manager

```yaml
tasks:
  - id: read
    uses: shell
    secrets:
      # A String or SecureString parameter, read decrypted.
      - name: api-token
        source: aws:ssm:/orkstack/examples/api-token
        grant: aws-examples
      # One key of a Secrets Manager JSON secret.
      - name: db-password
        source: aws:secretsmanager:orkstack/examples/db#password
        grant: aws-examples
      # The whole secret.
      - name: db
        source: aws:secretsmanager:orkstack/examples/db
        grant: aws-examples
```

The task reads them at `/orkstack/input/secrets/<name>`.

- A parameter name may end in `:<version or label>`, or be an ARN in the provider's region.
- `#<key>` takes one key of a JSON object. A nested value, a key written twice, or a secret that is not an object fails `PROVIDER_REQUEST_INVALID`.

## Decrypt a ciphertext the Orkflow carries

A KMS secret carries its `ciphertext:` in the Orkflow. The Orker decrypts it with the encryption context `ork:namespace=<namespace>`, so the value opens only in that namespace:

```yaml
    secrets:
      - name: greeting
        source: aws:kms:alias/orkstack-dev
        grant: aws-examples
        # KMS's CiphertextBlob: standard base64, on one line.
        ciphertext: cmVwbGFjZSB3aXRoIHlvdXIgb3duIGNpcGhlcnRleHQ=
```

Make the ciphertext for the namespace that will run the task:

```bash
aws kms encrypt --key-id alias/payments --encryption-context ork:namespace=payments --plaintext fileb://value --output text --query CiphertextBlob
```

[secrets-from-kms](/docs/examples/secrets-from-kms/) asks for this one step. Moto forgets its keys when it restarts and the stack's seed makes `alias/orkstack-dev` again, so its header shows how to encrypt the value with the stack's current key first. A ciphertext is at most 6144 bytes.

## Let the namespace read them

The namespace needs a grant whose `principal` is the role's ARN, and its `allowed_secrets` must admit each source, without its `#<key>`:

```yaml
settings:
  allowed_secrets:
    - "aws:ssm:/orkstack/examples/*"
    - "aws:secretsmanager:orkstack/examples/*"
    - "aws:kms:alias/orkstack-dev"
  identity:
    audiences:
      - sts.amazonaws.com
    grants:
      aws-examples:
        provider: aws
        principal: arn:aws:iam::123456789012:role/orkstack-examples
        orkflows:
          - secrets-from-aws
          - secrets-from-kms
```

One secret has several spellings: a name and its ARN, a key and its alias. `allowed_secrets` judges the spelling the task writes, so list each one you mean to admit. Each Orker's secret floor (`ORK_ORKER_SECRET_ALLOW`) must admit them too.

## On your own AWS account

Register OrkStack's issuer as an OIDC identity provider in the account, with the provider's audience as a client id, and let the role trust it. Then declare the provider identically on the engine and every Orker:

```yaml
providers:
  aws:
    type: aws
    region: eu-west-1
    audience: sts.amazonaws.com
```

Identity tokens for the provider's audience carry session tags by default, so the role's trust policy needs `sts:TagSession`. A login refused with `AccessDenied` most often lacks it. The other fix is `session_tags: false` on the provider.

## When a read fails

The common codes; [PROVIDERS.md, "Failure reasons"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#failure-reasons) lists every one.


| Code | Meaning |
|---|---|
| `CREDENTIAL_REFUSED` | STS refused the login: look at the role's trust policy first. |
| `SECRET_ACCESS_DENIED` | AWS refused the read, or KMS refused the ciphertext (another key or another namespace). |
| `SECRET_NOT_FOUND` | The parameter, the secret or the key is not there. |
| `PROVIDER_REQUEST_INVALID`, `SECRET_TOO_LARGE` | AWS called the request malformed, or a value is over 1 MiB. |
| `PROVIDER_UNAVAILABLE` | AWS did not answer in time, throttled, or sent an answer that is not its own (look for a proxy). The attempt is retried. |
| `GRANT_NOT_PERMITTED`, `SECRET_SOURCE_NOT_ALLOWED` | The grant or `allowed_secrets` does not admit it. OrkStack refuses it at create or at submit. |

## See also

- [PROVIDERS.md, "The aws type"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#the-aws-type): every key, and how a login is made
- [PROVIDERS.md, "A secret"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#a-secret): each source, its spellings and the KMS encryption context
- [PROVIDERS.md, "How AWS's answers are read"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#how-awss-answers-are-read): which answer becomes which code
- [TASK_IDENTITY.md, "AWS session tags"](https://github.com/orkstack/orkstack/blob/main/docs/TASK_IDENTITY.md#aws-session-tags): the tags a login carries
- [DSL.md, "Secrets from a provider"](https://github.com/orkstack/orkstack/blob/main/docs/DSL.md#secrets-from-a-provider): the `secrets:` keys
- [ORKFLOW_PATTERNS.md, "Hand a task a secret"](https://github.com/orkstack/orkstack/blob/main/docs/ORKFLOW_PATTERNS.md#hand-a-task-a-secret): the pattern every provider example follows
