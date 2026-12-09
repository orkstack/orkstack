# Encrypt a namespace's runs

Payload encryption seals a namespace's run data under keys the namespace selects. It is on by default, and it encrypts nothing until the deployment has a key and a namespace selects one. Until then the engine boots with it off and says why.

## Check what is missing

```bash
orkctl admin info
```

The report begins with a reason code when encryption is unavailable. Each code names a setting:

| Reason | Setting to fix |
|---|---|
| `PAYLOAD_ENCRYPTION_DISABLED` | `payload_encryption.enabled` is `false` |
| `PAYLOAD_ENCRYPTION_NO_ENGINE_KEY` | `payload_encryption.engine_key_files` is empty |
| `PAYLOAD_ENCRYPTION_NO_BUILD_ID` | `ORK_BUILD_ID` is not set |
| `PAYLOAD_ENCRYPTION_AUTH_NOT_ENFORCED` | `auth.mode` is not `enforce` |
| `PAYLOAD_ENCRYPTION_NO_ISSUER` | `identity.issuer` is not set |
| `PAYLOAD_ENCRYPTION_NO_KEY_ALLOWED` | `payload_encryption.allowed_keys` is empty |

## Turn it on

1. Create an engine key file on each engine. It holds 32 random bytes, and only its owner may read it. Every engine must hold the same file:

```bash
head -c 32 /dev/urandom > /etc/orkstack/payload-key-1
chmod 0400 /etc/orkstack/payload-key-1
```

2. Set the key file and the keys a namespace may select:

```yaml
payload_encryption:
  engine_key_files:
    - /etc/orkstack/payload-key-1
  allowed_keys:
    - aws arn:aws:iam::123456789012:role/ork-payments alias/payments-*
```

Each `allowed_keys` entry names a provider, a principal pattern and a key pattern, separated by spaces. `*` is the one wildcard, and it never matches across `/`.

3. Meet the four other requirements in the table above: a release identity, `auth.mode: enforce`, and an identity issuer.
4. Select the key in the namespace's identity policy. [TASK_IDENTITY.md](https://github.com/orkstack/orkstack/blob/main/docs/TASK_IDENTITY.md#a-namespaces-identity-policy) describes the policy.
5. Run `orkctl admin info` again. It reports encryption available.

Runs accepted after the namespace selects a key are sealed. Runs already accepted keep running as they started.

## Try it on the local stack

`make up` and the quickstart turn payload encryption on and allow two development keys: one in Moto's KMS and one in Vault's Transit engine. Each automation example declares a namespace that selects one of them. [encrypted-run](/docs/examples/encrypted-run/) then runs encrypted in it:

```bash
orkctl automation apply examples/automation/encrypted-vault.ork.yaml
orkctl -n encrypted-vault orkflow create examples/encrypted-run.ork.yaml
orkctl -n encrypted-vault run submit encrypted-run -w
```

- [automation/encrypted](/docs/examples/automation-encrypted/) selects the KMS key `alias/orkstack-dev`, through the provider `aws`.
- [automation/encrypted-vault](/docs/examples/automation-encrypted-vault/) selects the Transit key `transit/orkstack-dev`, through the provider `vault`. Vault's Transit binds a data key to its key alone, so give each namespace a Transit key and a role of its own.

## Rotate a namespace's data key

```bash
orkctl admin payload-keys list payments
orkctl admin payload-keys rotate payments
```

`rotate` makes the next run use a new data key. Every engine applies it within 10 seconds. A run already sealed keeps its key.

## Move to a new key

1. Add the new key to `allowed_keys`, and select it in the namespace's identity policy.
2. Run `orkctl admin payload-keys rewrap payments` until it reports nothing left under the old key. It is safe to repeat.
3. Only then remove the old key from `allowed_keys`.

Never remove an engine key file while a run sealed under it is open. `list` counts the open runs under each key.

## Before you promote a release

`orkctl release promote` is refused while encrypted runs are open and an engine of the target release has no payload encryption. `--abandon-encrypted-runs` promotes anyway. Those runs stop until an engine with payload encryption returns. See [Roll out a release](/docs/operate/roll-out-a-release/).

## What stays readable

Run data is encrypted in the cluster. Some things stay plaintext so that lists and retries work: a failure's type and reason code, the ids, the names and states in search attributes, and a concurrency limit's key. Do not render a secret or personal data into a concurrency key.

## See also

- [PAYLOAD_ENCRYPTION.md, "Turning it on"](https://github.com/orkstack/orkstack/blob/main/docs/PAYLOAD_ENCRYPTION.md#turning-it-on): every setting and the reasons
- [PAYLOAD_ENCRYPTION.md, "What is encrypted, and what stays plaintext"](https://github.com/orkstack/orkstack/blob/main/docs/PAYLOAD_ENCRYPTION.md#what-is-encrypted-and-what-stays-plaintext): the full table
- [PAYLOAD_ENCRYPTION.md, "Administering a namespace's payload keys"](https://github.com/orkstack/orkstack/blob/main/docs/PAYLOAD_ENCRYPTION.md#administering-a-namespaces-payload-keys): list, rotate and rewrap in full
- [PAYLOAD_ENCRYPTION.md, "Reading an encrypted run"](https://github.com/orkstack/orkstack/blob/main/docs/PAYLOAD_ENCRYPTION.md#reading-an-encrypted-run): what a reader sees
- [REASONS.md, "Payload encryption unavailable"](https://github.com/orkstack/orkstack/blob/main/docs/REASONS.md#payload-encryption-unavailable): every reason code
