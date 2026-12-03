# Provider images: the provider profile of the Orker Service Contract

A **provider image** is a credential or secret provider an operator ships as
an OCI image: the deployment's configuration names it by digest, and an
Orker runs it **one container an operation** to read a secret or issue a
credential for one attempt. It is the third provider type beside `aws` and
`vault` ([PROVIDERS.md](PROVIDERS.md)), and the way a deployment adds a
provider without a release of OrkStack.

It is the `provider` profile of the [Orker Service Contract](ORKER_SERVICE_CONTRACT.md):
everything that contract says of a service holds for a provider image,
except what this page names. The contract is public: the Bash fixture in
`test/fixtures/provider-bash` is held to it exactly as a third party's image
is.

| | Event-source profile | Provider profile |
|---|---|---|
| Lifetime | standing | **per operation**: one exchange, then exit |
| Talks to the Orker by | lanes of messages | one lane: a request and a result |
| Has a result | no | a credential's files, or one secret's value |
| Chosen by | whoever may write the source | **the operator**, in the deployment's configuration |

## Declaring one

```yaml
providers:
  gcp:
    type: image
    uses: ghcr.io/acme/ork-provider-gcp@sha256:9c1e…
    audience: //iam.googleapis.com/projects/123456/locations/global/workloadIdentityPools/ork/providers/ork
    with:
      project: acme-prod
    network: default
    resources:
      cpu: "0.5"
      memory: 256Mi
    timeout: 30s
    max_lifetime: 1h
```

| Key | Rule |
|---|---|
| `uses` | **required, by digest**. A tag is refused at boot: the configuration is the pin. The image policy applies to it as to a task's image: at each operation against the selection the run pinned at submit, its namespace's `require_signed_by` included |
| `audience` | required: the `aud` of the identity token the image is given |
| `with` | the image's own settings, YAML read by the strict mapping ([JSON.md](JSON.md)) and written to the container as `input/config.json`. It holds no secret |
| `network` | `default` (the default) or `none`. `default` is a network of the operation's own, made and removed with it, never the runtime's shared one |
| `resources` | the helper's request, `cpu` and `memory`; default `0.25` and `128Mi`. Its memory must cover the answer filesystem and the state mount (17 MiB and 16 KiB), or boot refuses the declaration |
| `timeout` | one operation's bound, 1 s to 10 min and at most four times `orker.providers.call_timeout`; default that setting |
| `max_lifetime` | the longest a credential it issues may live, 1 min to 720 h; default `12h`. An answer with a longer life, or with none, is refused `CREDENTIAL_REFUSED`. `unbounded` accepts a credential that never expires, and is logged at warning at every boot |

Only the operator chooses a provider image: a task names a grant, a grant
names a provider, and no document a namespace or an author writes names an
image that is handed a token.

References follow one fixed grammar the engine checks without running
anything: a secret's source is `<provider>:<locator>[#<field>]`, a
credential's `path` a locator, and a credential with no path the login
itself (`<provider>:login:<principal>` in a policy string). `allowed_secrets`
and the Orker's floor bound them as they bound every provider's.

## A provider image

| Label | Value | Required |
|---|---|---|
| `org.orkstack.service.contract` | `1` | yes |
| `org.orkstack.service.profile` | `provider/1` | yes |
| `org.orkstack.service.interface` | the packed `kind: ServiceInterface` document | yes, to be asked anything |

The interface says which operations the image answers:

```yaml
apiVersion: orkstack/v1
kind: ServiceInterface
profile: provider
with:
  project:
    type: string
    required: true
provider:
  secrets: true
  credentials: true
  renew: false
  close: true
  params:
    - scopes
```

| `provider:` key | Meaning |
|---|---|
| `secrets` | it answers `secret` |
| `credentials` | it answers `credential` |
| `ciphertext` | a secret may carry a ciphertext for it to decrypt; needs `secrets` |
| `renew` | it answers `renew`; otherwise a new credential is asked for at each refresh |
| `close` | it wants `close` when the attempt ends, to revoke what it issued |
| `idempotent` | a `credential` repeated in one login issues nothing new, so one that ended with no answer may be tried again |
| `params` | the parameter names a credential may send |

An operation the interface does not declare is never asked of the image.

## One operation

Each operation is one container, run as the Orker's own non-root uid in the
service sandbox: read-only root, no capabilities, no swap, no core dumps.

```text
/orkstack/
├── input/                 read-only
│   ├── service.json       the operation's context
│   └── config.json        the provider's with:
└── service/
    ├── ask/lanes/0/       read-only, written by the Orker before the container starts
    │   ├── token          the attempt's identity token for this provider's audience
    │   ├── grant.json     the grant's principal
    │   ├── ciphertext     a secret's ciphertext, when it has one
    │   └── request.json   what is asked; written last
    ├── answer/            a bounded memory filesystem of this operation's own
    │   ├── tmp/           the container's staging, for rename
    │   └── lanes/0/       file-01 … file-16, then result.json, renamed into place last
    └── state/             the login's state, kept between its operations
```

`service.json` names the profile, the deployment, the namespace, the limits
and the attempt:

```json
{"schemaVersion":1,"contract":1,"profile":{"name":"provider","version":1},"deployment":"prod-eu","namespace":"payments",
 "lanes":1,"limits":{"stopSeconds":10,"operationSeconds":30,"maxFiles":16,"maxFileBytes":1048576,"maxResultBytes":16384,
 "maxStateBytes":1048576,"maxLifetimeSeconds":3600},
 "paths":{"config":"/orkstack/input/config.json","ask":"/orkstack/service/ask","answer":"/orkstack/service/answer","state":"/orkstack/service/state"},
 "provider":{"name":"gcp","audience":"…","attempt":{"runId":"ork-…","task":"upload","item":null,"attempt":2},"login":{"operation":3}}}
```

`login.operation` counts a login's operations from 1; `login.retryOf`,
when present, is an earlier operation that ended with no answer and that this
one repeats.

`request.json` is `{"schemaVersion":1,"seq":1,"op":"credential","name":"db","locator":"database/creds/rw","field":"","params":{}}`:

| `op` | Asked | The container |
|---|---|---|
| `secret` | once an attempt, before the task starts | writes `file-01`, named `value` in `result.json` |
| `credential` | at setup, and at each refresh unless it renews | writes the bundle's files and says how long they live |
| `renew` | at a third of a lifetime, only when the interface says `renew` | extends what it issued, or answers `{"ok":true,"reissue":true}` |
| `close` | once, when the attempt ends, only when the interface says `close` | revokes what this login issued |

`close` is a courtesy, never the control: an Orker can die before it, so
everything an image issues must end by itself within its stated lifetime.

### `result.json`

```json
{"schemaVersion":1,"seq":1,"ok":true,"lifetimeSeconds":3600,"handle":"lease/abc",
 "files":[{"name":"config","plain":true},{"name":"credentials.json","secret":true}]}
```

```json
{"schemaVersion":1,"seq":1,"ok":false,"error":{"class":"refused","code":"PERMISSION_DENIED"}}
```

| Field | Rule |
|---|---|
| `seq` | `1` |
| `files` | at most 16, in the order of `file-01`, `file-02`, …; a name is `^[A-Za-z0-9._-]{1,128}$`, unique. Only the files the list reaches are read |
| `files[].plain` | this file holds nothing sensitive. **Every other file is masked** in the task's logs |
| `files[].secret` | this file is a secret; a task that returns it in `values.json` fails |
| `lifetimeSeconds` | required for `credential` and `renew`: above zero and at most `max_lifetime` (`0` only under `unbounded`) |
| `handle` | optional, at most 256 bytes of printable ASCII: what an operator names to the provider to revoke the credential, never a secret nor anything derived from one. A handle that is, or holds, one of the attempt's secret values (however short, whether or not the pool masks its logs, and including one a refresh has since replaced) or a value the same answer issues is a contract violation, and is withheld from the log |
| `error.class` | `unavailable`, `refused`, `not_found` or `invalid`, mapped to a reason by the providers' one table |
| `error.code` | the image's own code, `^[A-Za-z0-9_.-]{1,64}$`, masked before it is shown |

The JSON is read strictly: one object, no key twice, no key the profile does
not name. Anything else is a contract violation.

### The state mount

`state/` is a memory filesystem of 1 MiB and 64 inodes, made empty when a
**login** opens (one per attempt, provider and grant), bound into each of
its operations in turn and never into two at once, never read by the Orker,
and discarded when the login closes or the attempt ends. An image keeps
there what it needs to renew or revoke. The Orker keeps it mounted between
operations with a small holder container, because the runtime would
otherwise drop a memory volume when its last container stops. Before each
operation the Orker asks the runtime whether that holder still runs: one the
runtime says is gone or stopped took the state with it, and the operation
fails `STATE_LOST`; a runtime that does not answer says nothing of the state,
which is kept, and the operation fails `STATE_UNCONFIRMED`, except a `close`,
which asks again for as long as its own timeout allows.

## What the Orker writes to the task's log

Each line is stored before the next step is taken; one that cannot be
stored stops the step.

| When | The line |
|---|---|
| before a credential's or a renew's container starts | `[ork] asking provider "gcp" for credential "db" (operation 3)` |
| after an answer, before its files are put in place | `[ork] credential "db" issued by provider "gcp", handle "lease/abc", expires <time>` |
| after an operation that ended with no answer | `[ork] provider "gcp" gave no answer for credential "db" (operation 3): it may have issued one that is not recorded` |
| after an answer that is not put in place | `[ork] provider "gcp" answered for credential "db" (operation 3) with handle "…", which is not put in place: <code>` |
| at the end | `[ork] provider "gcp" closed`, or `close failed` |

The image's own stdout and stderr are the operator's: the last 64 KiB of
each, masked, go to the Orker's log when an operation fails, and never to
the task's log or object storage.

## What an exit means

| The container | The operation |
|---|---|
| writes `result.json` and exits `0` | answered |
| exits `0` with no `result.json` | `SERVICE_EXITED`, unavailable |
| exits non-zero | `SERVICE_FAILED`, unavailable |
| writes no answer within `timeout` | stopped (SIGTERM, 10 s, SIGKILL); `SERVICE_UNRESPONSIVE`, unavailable |
| is killed for memory | `SERVICE_OOM_KILLED`, unavailable |
| breaks the rules above | `SERVICE_CONTRACT_VIOLATION` |

An operation that ended with no answer may have issued: a `secret` is asked
again by the usual retry rule, a `credential` or `renew` only when the
interface says `idempotent`, at most twice, each naming the operation it
repeats. A contract violation **at setup** fails the attempt
`PROVIDER_CONTRACT_VIOLATION`, not retried; **at a refresh** it ends nothing:
the answer is not put in place and the credential is asked for no more. A
lifetime over `max_lifetime` is refused at once at setup, and unusable at a
refresh. These codes are carried inside the providers' reasons
([REASONS.md](REASONS.md)); a step the Orker itself could not make (its
answer volume, a holder, the container) is an infrastructure failure that
names the step.

## What it can reach, and where it runs

With `network: none`, nothing. With `default`, whatever the host routes to,
on a network of the operation's own, and not the task's container, another
container, the host's loopback or an instance-metadata endpoint: an Orker
runs a provider image only while it hosts the provider profile, which needs
the reach probe's questions clean or accepted, as a source host does
([ORKER_SERVICE_CONTRACT.md](ORKER_SERVICE_CONTRACT.md)). `DescribeOrker`
names each provider image by digest with the profile versions it runs it
under, which are its build's own and change only with a release. A run whose grant names a provider image is refused `POOL_NO_PROVIDER`
at submit when an Orker of the task's pool runs another image, no common
version, does not host the profile, or is unfit.

A provider image is the operator's code: it sees one attempt's token and
what it issues for it. It cannot act for another attempt, choose a
principal, see a task's files, reach the Orker's credentials or skip
masking. What `max_lifetime` bounds is what the image reports; an image must
ask its provider for nothing longer than `limits.maxLifetimeSeconds`, which
OrkStack cannot check.

## Testing a provider image

```bash
orkctl service test ghcr.io/acme/ork-provider-gcp@sha256:9c1e… --profile provider --with-file with.yaml --locator db
```

It runs the image through the Orker's own runner with a token signed by a
key made for the test under issuer `https://orkstack.invalid`, network
`none` unless `--allow-network`. It checks the labels and the interface,
that each declared operation answers, that the login's state mount is
made and gone after close, and that no value it issued appears in what the
image printed. `--principal` sets the token's subject, `--token-file` gives a
token of your own, `--locator` the secret or credential to ask for. It cannot
prove an image's behaviour at a real provider.

The Bash fixture (`test/fixtures/provider-bash`) is the mandatory example.
