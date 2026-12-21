# Task identity

Task identity lets a task prove to a cloud or a secret store which
namespace, Orkflow and task it is, so that no long-lived credential needs
to be stored for it. OrkStack is an OpenID Connect issuer: it publishes its
signing keys, and a relying party such as AWS or Vault trusts tokens that
those keys signed.

This document covers the issuer: its keys, what it publishes, and the
subject a task's token names.

## The issuer

`identity.issuer` turns task identity on. It is an `https` URL with no
query, fragment or user. It becomes the `iss` of every token, and it is
where relying parties fetch the keys. Unset, none of this document applies.
One issuer URL belongs to one deployment, because two deployments sharing
one would be indistinguishable to a relying party.

The issuer publishes three documents:

| Document | Exported as | Served by an engine at |
|---|---|---|
| the OpenID discovery document | `.well-known/openid-configuration` | `GET /.well-known/openid-configuration` |
| the public signing keys, a JWK set | `jwks.json` | `GET /v1/identity/jwks` |
| the SPIFFE bundle, only with a trust domain set | `spiffe-bundle.json` | `GET /v1/identity/spiffe-bundle` |

There are two ways to host them, and a deployment may use both:

1. **Exported**, the recommended shape. Run `orkctl admin identity issuer
   export --out DIR` and put the files on any HTTPS host at the issuer URL,
   such as a bucket behind a CDN. AWS reaches the issuer over the public
   internet and needs a publicly trusted certificate, and most deployments
   will not expose their engines there. Export again after every key
   change.
2. **Served.** With `identity.serve_discovery: true`, the default, every
   engine also answers the three routes above with no credential, in every
   authentication mode, for relying parties inside the network.

The discovery document is the same in both shapes: its `jwks_uri` is
always `<issuer>/jwks.json`. A relying party that reads the keys from an
engine is given the engine's route directly. With Vault, set
`jwks_url: https://<engine>/v1/identity/jwks` and
`bound_issuer: <identity.issuer>`, not `oidc_discovery_url`.

`identity.issuer` needs shared object storage. On the local backend no
other engine reads the keys one publishes, so the boot is refused.

## Signing keys

`identity.signing.key_files` lists the engines' PEM private keys, each an
unencrypted PKCS #8, PKCS #1 or SEC 1 file. Every engine lists the same
files. A key's id (`kid`) is its RFC 7638 thumbprint, so every engine names
a key the same way with no setting.

`identity.signing.algorithm` is `RS256`, the default, for RSA keys of at
least 2048 bits (3072 recommended), or `ES256` for P-256 keys. Every
relying party this design names accepts `RS256`. A listed key of the other
kind refuses the boot.

The public keys are one document in the object store,
`metadata/identity/issuer/jwks.json` (see [STORAGE.md](./STORAGE.md)).
Each engine adds its keys at boot and never removes one. It reads the
document again every minute and serves what it holds. Only an engine's
credential can write the document, so an Orker cannot add a key.

**Writing the document is control of the issuer.** Whoever can write
`metadata/identity/` can publish a key of their own, which relying parties
then trust, or remove a retirement. Only the engines' storage credential
may write there; an Orker's own credential cannot ([DEPLOY.md](./DEPLOY.md),
"An Orker's own storage credential"). An engine refuses what it can check:
it signs with a key only while the published entry under its id is the key
it holds, it serves a key only under its own thumbprint, and a key it has
read as retired stays retired for as long as it runs, whatever a later
document says.

### When a key signs

A key may sign once both of these hold:

1. it is published and not retired;
2. it has been published for `identity.signing.activation_delay` (24 h by
   default), or no other unretired key exists.

Before a key signs for the first time, an engine also checks that the
issuer URL serves it, by reading the discovery document there and then its
`jwks_uri`, which must be `https` on the issuer's own host
(`identity.signing.verify_published`, default `true`; turn it off only
where an engine cannot reach its own issuer). The first engine to find a
key ready records `activatedAt` on it in the document. From then on the key
signs on every engine, however the issuer URL answers later, so a CDN
outage during a rolling restart cannot stop signing.

An engine signs with the first key in its list that qualifies. When none
qualifies, the attempt to sign fails with `IDENTITY_KEY_NOT_ACTIVE`, and
`orkctl admin identity keys list` shows which condition each key fails.
A key is `active` when it is eligible to sign, and several may be; `signing`
is true for the one the answering engine signs with at that moment, and for
none when it can sign with none. It is per engine: during a rotation it may
differ between engines.

The delay is a bound the operator owns. It must be longer than the longest
time any relying party keeps an old key set, plus the time an export takes
to reach every edge. AWS documents no figure, which is why the default is a
day.

Start a deployment with **one** key. Two keys published together each see
the other unretired, so neither signs until the delay has passed.

An engine signs from its last copy of the document for at most
`identity.keys_copy_max_age` (an hour by default) while the store cannot be
read. After that no key qualifies, so a retirement reaches every engine
that is still signing.

### The copy on disk

With `identity.keys_copy_file` set, an engine writes its last good read of
the document there after every read, atomically and `0600`, with the time
of that read. An engine that starts while the store is away decides from
that copy until it is `identity.keys_copy_max_age` old, counted from that
read; a copy dated in the future is too old. Once the store answers again,
its document replaces the copy. Unset, an engine restarted during a store
outage signs nothing and verifies nothing until the store returns.

The copy holds public keys only, but whoever can write it can add a key:
keep it where the key files are. The engine refuses a copy that is a link
or that others can write, and the boot refuses a path it cannot write
beside. Set `identity.keys_copy_max_age` equal on every engine, and raise
it before planned work on the object store.

### Rotation, with no outage

1. Put the new key **first** in `identity.signing.key_files` on every
   engine, keeping the old one second, and restart them in any order. Each
   publishes the new public key.
2. If the issuer is exported, run `orkctl admin identity issuer export` and
   upload.
3. After the activation delay the engines sign with the new key. After a
   further token lifetime, run `orkctl admin identity keys retire KID`,
   export and upload again, and remove the file from `key_files` when
   convenient.

A retired key never signs again on any engine, whatever its `key_files`
still lists.

**A key that has leaked** is retired as compromised from an instant:
`orkctl admin identity keys retire --compromised-from T -- KID`. T may lie
in the past; give the earliest moment the key may have leaked. What the key
signed for an instant before T still verifies, and nothing from T on does:
a run force-cancelled under it from then on reads as terminated outside
OrkStack and cannot be resumed, so ask again the force cancels you still
need. T may be moved earlier later, never later. It is no longer served, and it stays in the document, which
never drops a key. Retiring a key is the answer to a key that has leaked:
each engine stops signing with it at its next read of the document, within
a minute while the store answers, and within `identity.keys_copy_max_age`
while it does not.

`export` refuses on an engine that has not read the published keys, or
whose last read failed: a partial key set uploaded over the live one would
break verification for every relying party. An engine answers its key set
and bundle routes `503`, never an empty set, before its first read, when
its copy is older than `identity.keys_copy_max_age`, and when no key can be
served (every one is retired). An engine whose published keys document it
cannot read, or whose change to it the document's rules refuse, does not
start: neither clears by waiting.

`orkctl admin identity keys list` shows each key with when it was
published, when it began to sign, whether it is retired and by whom, and
the engines that hold it. An engine re-confirms its keys once a day, and a
confirmation older than a week no longer counts. A published key that no
engine has confirmed lately is reported in the log and in the list. That is
a report, never a control.

## Signing keys with no issuer

The engines' signing keys also sign what one engine hands another through
the cluster ([SECURITY_MODEL.md](./SECURITY_MODEL.md), "What engines sign
for each other"). A deployment whose `auth.mode` is `observe` or `enforce`
must list at least one key in `identity.signing.key_files`, also with
`identity.issuer` unset. The keys are then published to the stored document
only: no token is signed, nothing is served, and the activation delay does
not apply.

## Subjects

A token's `sub` names the task, broadest first, using names only:

```text
ork:namespace:<namespace>:orkflow:<orkflow>:task:<task>
ork:namespace:<namespace>:orkflow:<orkflow>:task:<task>:grant:<grant>
ork:namespace:<namespace>:orkflow:<owner>/<orkflow>:task:<task>
```

An event source's instance is named by its source, never by an Orkflow or a
task ([An event source's instance](#an-event-sources-instance)):

```text
ork:namespace:<namespace>:event-source:<name>
ork:namespace:<namespace>:event-source:<name>:grant:<grant>
```

The third form is a shared Orkflow, named by its owner. A name holds no `:`
and no `/`, so a subject parses one way. A namespace may hold `.`, so a relying party that matches the namespace with a glob (`ork:namespace:team_a*`) also matches `team_a.prod`: match the namespace segment exactly (`ork:namespace:team_a:`). A subject longer than 255 bytes is
refused, `IDENTITY_SUBJECT_TOO_LONG`, naming the task: when the Orkflow is
created, when one that composes it is, and at every submit, for every Orkflow
the run composes. Each login through a grant has a subject of its own. A
shared Orkflow's subject names the namespace it runs in and its owner, so it
is judged where it is composed.

### SPIFFE

With `identity.subject_format: spiffe` the subject is a SPIFFE ID in the
deployment's trust domain, and a token is a JWT-SVID:

```text
spiffe://<trust domain>/ork/ns/<namespace>/orkflow/<orkflow>/task/<task>[/grant/<grant>]
spiffe://<trust domain>/ork/ns/<namespace>/shared/<owner>/<orkflow>/task/<task>[/grant/<grant>]
```

A namespace may hold `.`, so a relying party that matches a SPIFFE ID with a glob (`spiffe://td/ork/ns/team_a*`) also matches `team_a.prod`: match the namespace segment exactly, with its trailing `/` (`spiffe://td/ork/ns/team_a/`).

`identity.spiffe.trust_domain` is lowercase letters, digits, `.`, `-` and
`_`, from 1 to 220 bytes, with no scheme, port or path: a longer one would
leave no room for any subject, even of one-letter names, and refuses the boot.
Keep it far shorter, since every subject holds it: with a domain of 200 bytes
the names of a namespace, an Orkflow and a task have 23 bytes in all, and 16
with a grant's name in them too. An Orkflow whose subject does not fit is
refused when it is created, `IDENTITY_SUBJECT_TOO_LONG`. The `spiffe` format
with no trust domain refuses the boot too.

The trust domain must be OrkStack's own, such as `ork.acme.dev`. Never use
one a SPIRE server already serves, and never share one between two
deployments: a trust domain has one bundle, and it cannot hold two key sets.
OrkStack cannot check this. SPIRE is never required and never contacted.

With a trust domain set:

- every token carries both forms, the chosen one as `sub` and the other as
  a claim (`ork_subject` or `ork_spiffe_id`);
- both forms are held to 255 bytes whichever is chosen, so a later switch
  refuses no Orkflow that exists;
- the issuer serves and exports the key set as a SPIFFE bundle, whose keys
  are marked `jwt-svid`, with the published-keys document's sequence as
  its `spiffe_sequence` and a `spiffe_refresh_hint` of five minutes. A
  SPIRE server or a mesh federates with the trust domain through it.

To change format: move Vault roles to the claim that carries the other form
first, and have an AWS trust policy list both subjects for the time of the
change. Then switch the format. A run keeps the format it was submitted
with.

### AWS session tags

AWS matches a role's trust policy against a token's `sub` and `aud`, and
against session tags, which it reads from one claim of the token. A token
whose audience is that of a declared `aws` provider with `session_tags: true`
(the default, [PROVIDERS.md](./PROVIDERS.md#the-aws-type)) carries it, whether
a grant's login or an identity a task declares asked for it:

```json
"https://aws.amazon.com/tags": {
  "principal_tags": {
    "ork_namespace": ["payments"],
    "ork_namespace_id": ["ns_01jc8m4k2x7q9v3b5n6p8r0t2w"],
    "ork_orkflow": ["deploy"],
    "ork_orkflow_id": ["of_01jc8n4k2x7q9v3b5n6p8r0t2w"],
    "ork_orkflow_version": ["1.4.0"],
    "ork_task": ["apply"],
    "ork_grant": ["deployer"],
    "ork_origin": ["submit"],
    "ork_pool": ["main"],
    "ork_run_id": ["ork-01jc9k4k2x7q9v3b5n6p8r0t2w"]
  },
  "transitive_tag_keys": []
}
```

The set is closed: a task adds no tag, renames none and chooses no value. Each
is the value of the claim of the same name; `ork_grant` is only on a grant's
login, `ork_orkflow_namespace` (the owner) only on a shared Orkflow's token,
and `ork_root_run_id` only on a child run's. The submitter is never a tag.
`ork_origin` is what started the run tree's root.

A run keeps the setting it was admitted with: changing `session_tags` or
`transitive_tags` moves only new runs.

Write a trust policy like this one:

```json
{
  "Effect": "Allow",
  "Principal": {
    "Federated": "arn:aws:iam::123456789012:oidc-provider/ork-id.acme.dev"
  },
  "Action": [
    "sts:AssumeRoleWithWebIdentity",
    "sts:TagSession"
  ],
  "Condition": {
    "StringEquals": {
      "ork-id.acme.dev:aud": "sts.amazonaws.com",
      "ork-id.acme.dev:sub": "ork:namespace:payments:orkflow:deploy:task:apply:grant:deployer",
      "aws:RequestTag/ork_namespace_id": "ns_01jc8m4k2x7q9v3b5n6p8r0t2w",
      "aws:RequestTag/ork_orkflow_id": "of_01jc8n4k2x7q9v3b5n6p8r0t2w"
    }
  }
}
```

- **The role must allow `sts:TagSession`**, or every login with it is refused.
- **Match `sub` exactly** ([Subjects](#subjects)), ending in `:grant:<name>`, or
  `/grant/<name>` where the subject is a SPIFFE ID. A shared Orkflow's names its
  owner there (`orkflow:<owner>/<orkflow>`), and the `ork_orkflow` tag does not.
- **Pin the ids.** A name that is deleted and made again keeps its subject and
  gets new ids; a shared Orkflow's id is its owner's, so it also tells it from
  a namesake.
- **Refuse an origin** where a role is for people only:
  `"aws:RequestTag/ork_origin": "submit"`.
- **Write positive conditions only** (`StringEquals`, `StringLike`). A tag that
  is absent fails a positive condition and passes a negative one.
- **Transitive tags** follow the session into the roles it assumes next, and
  each of those must then allow `sts:TagSession` too, so none is transitive
  unless `transitive_tags` lists it.
- In a permission policy, `${aws:PrincipalTag/ork_run_id}` gives each run a
  prefix of its own.

OrkStack's tests prove what the token holds, and that each tag is of a length
and grammar AWS takes. They do not prove that the tags fit AWS's bound on a
session's packed size, which AWS states only as a percentage: where names are
very long, AWS may refuse the login with `PackedPolicyTooLarge`
([PROVIDERS.md](./PROVIDERS.md#how-awss-answers-are-read)); shorten them, or
set `session_tags: false`. No stand-in reads the claim as AWS does either, so
try a trust policy with your own account.

## A namespace's identity policy

Each namespace has an identity policy: the token audiences its tasks may
ask for (a trailing `*` matches any rest), its grants (a provider, the
principal there, the Orkflows and the event sources that may use it, whether
only a current version may, and the kinds of start it serves), `identities_current_only`,
and `attempts_extra`, how many attempts past a task's own retries may hold
its identity, at most the deployment's `identity.attempts.max_extra`. The
API shows it as `Namespace.identity`, beside the namespace's id and, as
`attempts_extra_max`, the deployment's bound on `attempts_extra`, whether or not
the namespace sets one. It is kept
beside the id, never in the namespace document, and belongs to that
incarnation of the namespace: deleting the namespace removes it first, and
a namespace made again under the name starts with none.

An `UpdateNamespace` that changes the policy changes nothing else: it names
the policy's own `identity.etag` and needs `namespace.policy.update`. An
update whose policy is as stored leaves it alone. Each change writes an
immutable revision (`docs/STORAGE.md`) that names the one it replaced and
the namespace's id. `NamespaceService.ListNamespaceIdentityRevisions` lists
the history newest first, with who wrote each and when, and
`GetNamespaceIdentityRevision` reads one with the policy it held; both need
`namespace.read`. History is followed back from the policy held now, so a
write that lost its race and an earlier namespace of the same name are
never in it, and a revision a bucket's lifecycle rule removed ends it there. An audience is allowed by a
pattern equal to it or one whose trailing `*` matches any rest; a policy that
lists none allows none. An Orkflow whose task asks for an audience its
namespace does not allow is refused `IDENTITY_NOT_PERMITTED` when it is
created, naming the field, and again at submit, for every Orkflow the run
composes too, and at the mint. Some audiences no policy can allow: the
engine's `auth.public_url`, the audience of every other credential, and each
attesting issuer's, the Orkers' own. A task asking for one is refused
`IDENTITY_AUDIENCE_RESERVED` at those same three points, at the mint before
its attempt's slot is taken; case and one trailing slash are ignored. A
broad pattern that covers one, `https://ork.acme.dev/*`, is not refused when
written. With `identities_current_only`, only the
version an Orkflow's current pointer names may hold identities. A run
whose tree holds an identity is refused `IDENTITY_STORE_UNSCOPED` at submit
while any live Orker's storage credential is not confirmed scoped, unless
`identity.unscoped_orkers` is `report`. Creating
or validating one also warns, never refuses, of a cached task that holds an
identity (a memo hit mints nothing, so it is not checked against the policy
as it is then), of a pin whose members run different images where any holds
one (a pin is one trust domain), and of an identity task whose pool more
than one namespace may use (naming the pool and how many, never which). It
decides what tasks may hold.

## Consent

A schedule, a trigger and an event source start runs nobody submitted, on
the authority of their **binder**: who created one, changed what it submits,
or rebound it. Beside the binder each records a **consent**: the digest of
what its Orkflow asked for, given to a digest the person was shown. The
digest is `c1:` and 64 hexadecimal digits, the SHA-256 of consent
projection 1: for every task that would hold an identity (an identity, a
credential or a secret through a grant), in the Orkflow and in every Orkflow
it composes at the versions they pin, the task's id, its kind, its pool, its
join, what it asks for (each identity's audience and life; each credential's
name, grant, path, params and refresh; each granted secret's name, grant,
source, the digest of its ciphertext and whether it is left unmasked), and every task upstream of it, each with its id,
kind, join and needs, a composed task's Orkflow and an approval's deadline and
callback. A version that changes any of that is another consent; one that
changes only an image, a command or the input is not. An Orkflow that asks
for nothing has the empty table's digest,
`c1:8273758e29b4114ebe3e0962bfd318248772032b0727a367a63c0c3c44195545`.

| A save that | Binder | Consent |
|---|---|---|
| creates the object, or changes what it submits | the saver | needed, when the Orkflow asks for an identity: `--consent=DIGEST` |
| changes nothing it submits | unchanged | unchanged |
| says `--rebind` | the saver | unchanged |
| gives `--consent=DIGEST` | unchanged | that digest, with who gave it |

A consent is recorded only for the digest of the version the object follows
at that moment. Anything else is refused `IDENTITY_CONSENT_MISMATCH`, with
what changed and the digest to consent to, and nothing is recorded. A save
that needs one and gives none is refused the same way, handing out the
digest. An Orkflow one of whose composed Orkflows is not there cannot say
what it asks for: it is saved with no consent, and a consent given to it is
refused.

A run a schedule, a trigger or an event source's message starts holds an
identity only while three
things hold, each checked at the run's start: the object records a verified
binder with the binding that let it bind (recorded at the save that made
it the binder; `IDENTITY_STARTER_NOT_RECORDED` otherwise); that binding
still grants the binder `run.submit` on the Orkflow, judged from the access
document alone, so a group or a claim is never read again
(`IDENTITY_STARTER_NOT_PERMITTED`); and the consent is to what the version
the run resolves asks for (`IDENTITY_STARTER_NOT_CONSENTED`). A fire so
refused fails; an invoke answers 403; an event source is paused
(`EVENT_SOURCE_PAUSED`, with that code as its `refusal_code`), and no
message is rejected for it. A fact that could not be read is never a
refusal: the fire tries again, an invoke answers 503 and the message waits.
A resume of the source binds nobody and consents to nothing: it lifts the
pause on trial, and a source paused for a stale consent is paused again the
same way at its next message until `orkctl event-source update NAME
--consent=DIGEST`. `orkctl event-source get` shows a source's
binding as `Binding` (`binder_binding` in the API).

`orkctl schedule get`, `orkctl trigger list` and `orkctl event-source get`
show the consent, what the Orkflow asks for now (`asks_for`: the digest and
the distinct audiences and grants) and whether the consent is stale.
`orkctl schedule|trigger|event-source update NAME --consent` with no value,
at a terminal, shows what would be consented to and asks. Promoting a
version that asks for other identities lists every object that follows the
pointer and is left stale, each with the command that consents
(`SetCurrentOrkflowVersionResponse.stale_consent`). In an automation document
there is no key for either: `orkctl automation apply --consent
schedule/NAME=DIGEST` gives one, and the plan warns with the digest, never as
a step, so the plan's digest does not change.

## The mint

An Orker that runs an attempt of a task holding an identity asks the
engine for its tokens (`IdentityService.MintAttemptTokens`), which an
engine answers only with `auth.mode: enforce`, an issuer and an eligible
key. The engine reads the run's admission record by the digest the task's
input names, checks that the caller's Orker holds the attempt now, that
the run started as its admission says, that the task is the one admitted,
that the attempt cap allows it and that the namespace still allows each
audience, then signs one token per identity, with the claims the admission
pins and a life between `identity.token.min_ttl` and `max_ttl`. With
`identity.issuance.records: required` the record of what was issued is
written before any token is returned. [REASONS.md](./REASONS.md#the-identity-mint)
lists every refusal.

A login through a grant is made with a token of its own, named
`grant:<name>`, whose subject ends in `:grant:<name>` and whose audience is
the provider's. It is issued only to a task that uses the grant, of a run
admitted with it, and only while the namespace's policy still holds the
grant for the same provider and principal, still lists the run's Orkflow and
still serves the start of its tree; otherwise `IDENTITY_REVOKED`. Whether a
version is current is judged at submit alone. At setup an Orker asks for the
tokens of all its attempt's logins in one mint; each is used once.

## Results the engine records

A run that holds a task identity, or belongs to a run tree in which one
does, has its results recorded by the engine: every container task of it is
in the run's admission, with its pool and spec digest, whether or not it
holds an identity. The Orker that holds an attempt hands the engine the
attempt's manifest (`AttemptService.CommitResult`), which an engine answers
only with `auth.mode: enforce`; the engine writes it, create-only, under
`metadata/attested/` (`docs/STORAGE.md`), where no Orker's storage
credential may write. It records only for an attempt the cluster reports as
held by the caller, at the pool the run was admitted with for that task,
dispatched as it was admitted, in this order:

1. the replica enforces authentication (`IDENTITY_ENGINE_REFUSED`);
2. the run's admission, by the digest the request names, has the task in
   its table (`IDENTITY_NOT_ADMITTED`);
3. the caller holds `task.result.commit` at the pool the admission gives
   the task, and its credential names one Orker;
4. the attempt is pending, started, at that number and on that Orker in a
   describe made after the request arrived (`ATTEMPT_NOT_HELD`);
5. the execution is the run the admission was written for;
6. the task's spec digest is the admitted one (`TASK_NOT_AS_ADMITTED`, which
   names the members of the digest that differ, where its admission kept
   them), and
   each task the admission says it follows has its record
   (`REQUIRED_RESULT_NOT_RECORDED`; "What a task follows", below);
7. the manifest is the attempt's: schema 1, and its namespace, run, task,
   definition digest, idempotency key, attempt and Orker id are the
   request's, the admission's and the caller's; its image digest is the one
   the definition pins, where it pins one; it carries no recording; and the
   commit key is this task's or this item's (`COMMIT_IDENTITY_MISMATCH`);
8. the engine writes it with `recorded`: the pool, the Orker id its
   credential names, the admission's digest, the engine's build and the
   time. A record already there, this attempt's repeat or another attempt's
   that came first, is answered as it is and nothing is written.

Steps 2 and 4 to 6 are the mint's own. A request with `preflight` set asks
steps 1 to 6 and writes nothing, so an attempt the engine would refuse runs
no container. A step that could not ask (the store, the cluster) is
unavailable and is asked again. A refusal that says something about the
caller or the run writes one `task.result.refused` audit record, coalesced
per principal as denials are; a grant is counted and logged. A request is at
most the commit's own bound (4 MiB) and 64 KiB, and a result whose stored
form leaves no room under 4 MiB for the engine's recording is refused at
once; each attempt is granted at most 4 calls a minute, and each principal
draws on a bucket of 512 that refills at 128 a second, which only a call
that could not be asked gives back. The admitted definition's image pins
are read once a definition and kept, at most 256 definitions a replica. The run's submit adds
`identity.results.commit_wait` (`docs/DEPLOY.md` §1) to the run's transfer
budget, so an attempt's deadline has room to wait for an engine. Cleanup
removes a run's records with its commits.

For such a run the Orker reads, adopts, stages and takes a memo hit only
from these records (`docs/OCI_ACTIVITY_CONTRACT.md` §7.1, steps 3, 3d, 5, 5b
and 13). Its commit check reads the key's record and nothing under
`metadata/commits/`; a task that holds no identity asks the engine's
preflight before anything of the attempt is made; each container upstream's
references must be exactly those its record names
(`UPSTREAM_RESULT_NOT_RECORDED` otherwise); a memo hit is taken only from an
engine's record of the task's pool under its memo key, and the memo key of
such a run is never another kind of run's. At the commit the Orker hands the
manifest to the engine and asks again, by the one retry rule, for the run's
`identity.results.commit_wait`, held 5 s inside the attempt's deadline;
before it gives up it reads the record's key itself, since an engine may
have written it and not been heard, and only with nothing there fails
`COMMIT_ENGINE_UNAVAILABLE`, retried. It never writes a result around the
engine. A record already there, its own or another attempt's, is adopted.
An upstream's record is found by the producer's own key in the run, never
by a path its input names. An awaited
or a composed upstream is staged as its own record names it, read at its key
in the run under the run's admission, and a rejection there is no result. What
a composed run received (`_inputs`) is staged only as the engine answers the
preflight; a task that holds an identity asks one for it. A difference, or no
record, is `UPSTREAM_RESULT_NOT_RECORDED`; a store that does not answer is
`COMMIT_READ_FAILED`, retried. A failure handler stages a failed need's
artifacts, and a fan-out its item values and its line index, as the cluster
carries them, as before.

## Resolutions the engine records

In such a run an await's resolution is a record the engine writes, and the
first record stands. Either door (`ResolveAwait` and the callback route), in
this order:

1. holds a caller's requests that make no record to ten a minute from one
   replica (`resource_exhausted`, `429` at the callback route), before it
   reads anything, and one that makes a record or could not be asked to none;
   then reads the run's admission and the await's deadline, and settles the
   run's resume scope by its resume records: an await the newest resume ran or
   opened again is resolved under that resume. What the run's state says of its
   resumes is believed of none of it, so while it does not say the newest the
   doors answer `unavailable` and record nothing;
2. reads the record there. The same resolution, from the caller on record,
   from the same callback or from a reader of the run, is a repeat; anything
   else is refused `AWAIT_ALREADY_RESOLVED`, and only a reader of the run is
   told who resolved it. Either way the run is told of the one on record;
3. with none, refuses a new answer at or past the deadline
   (`AWAIT_DEADLINE_PASSED`), by the time the object store dates its answers,
   so every replica judges by one clock; a store behind something that adds
   `Age` or `Via`, or that gives no `Date`, is judged by the engine's own
   clock while the two have agreed within `auth.clock_skew` in the last hour,
   and otherwise `unavailable`;
4. asks that what the await follows is on record
   (`REQUIRED_RESULT_NOT_RECORDED`);
5. stores the values and, under the run's snapshot prefix where only engines
   read, who resolved it and why; then creates
   `metadata/attested/{ns}/{run-id}/{task-id}/[r{scope}/]resolution.json`,
   which names both by digest, the run's admission, its input and what the
   await follows;
6. reads the record back. One the store finished writing after the deadline
   is `AWAIT_DEADLINE_PASSED`, stands and is never delivered; while the run's
   state cannot be read, the door cannot see the deadline, so it tells the run,
   which reads the record as late; a run resumed meanwhile is `AWAIT_REOPENED`;
7. tells the run, once every ten seconds from one replica whatever asks.

| The answer | Means |
|---|---|
| `told_at` | the run was told then; never that it applied it |
| `delivery_pending` | on record, and the run could not be told: repeat the request, or `orkctl run resolve --redeliver` |
| `deadline_passed` | on record, and the deadline has passed: the run decides whether it takes it. Repeating changes nothing |
| `AWAIT_RUN_ENDED` | the run ended meanwhile and did not take it |

The run takes an answer from its record and from nothing a message says: a
message only names an await. A record stored after the deadline is left to the
deadline; with none, the run logs `RESOLUTION_NOT_RECORDED` on the task, which
still awaits; one that cannot be used fails it `RESOLUTION_RECORD_INVALID`. A
read that is not answered, or a record in a newer format, changes nothing: the
await stays open, and its record is taken when the run is told again, or at the
deadline. So that such reads never hold a run up, a message is dropped unread
when it was queued before such a read ended, repeats one just read, follows
three that found nothing, or meets an ending that is ready or a history with no
room left; its record stands.

At its deadline an await's record is read before the task fails. An answer
there in time is taken, and the run goes on; with none, or a late one, the task
fails `AWAIT_TIMED_OUT`. A read that is not answered is made once more, five
minutes later, for every await whose deadline passed meanwhile: one timer and
one read that goes unanswered, however many they are. Unread twice, each fails
`RESOLUTION_RECORD_UNAVAILABLE`, its record standing. So an awaiting task may be
past its deadline for some minutes, and one unanswered read can end several of
them. A run waits for that second read before it carries on into a fresh
history, and holds no new task back meanwhile.

At the callback route each is `202` with `Ork-Delivery: told`, `pending`
(with `Retry-After: 10`) or `deadline-passed` (with
`Ork-Deadline-Passed: true`): a caller repeats on `pending` only. A record of
a format this replica does not read, or a run that expects one, is
`unavailable`, for a newer replica to answer.

## Values the engine records for a composed task

In such a run a composed task's values are a record the engine writes, taken
from a record of its child's. Nothing in either is believed because the run
says it.

A child run that succeeded has its outputs recorded, also when it declares
none. The engine:

1. reads the child's admission and checks that this execution is the run it
   was written for, by its parent;
2. asks that what the child's start follows is on record, and every task a
   successful run always completes: one with no `condition:` under the default
   join, needing only such tasks. An approval among them is read: a rejection is no success;
3. renders `outputs:` from the definition the admission pins, over the values
   the records of the tasks it reads name. A task the run says did not succeed
   is absent by its word, unless it always runs; an artifact output is the one
   its producer's record names, or, for `_inputs`, the record of the task that
   produced what the child received;
4. stores the values and creates
   `metadata/attested/{ns}/{run-id}/outputs.json`, which names them, those
   records and the artifacts.

The parent then records its composed task in
`metadata/attested/{ns}/{run-id}/{task-id}/[r{scope}/]composed.json`: the
child's outputs record, its values and its artifacts, and what the task
follows. The child must be the one the parent's admission names for that task,
started by it, and the values the ones the child returned. Each is create-only,
and one already there that says the same is success.

What the engine cannot check is a child's input, which is its parent's word,
and whether a task that may be skipped was rightly called absent.

| Read | The task or the run |
|---|---|
| the child has no outputs record, or it is another's, or of other values; what the task follows is not on record | the composed task fails `CHILD_VALUES_NOT_RECORDED` |
| a task that always runs, or one whose values the run holds, has no record or another result | the child ends `OUTPUTS_NOT_RECORDED` |
| the outputs do not render, or are too large | the child ends `OUTPUTS_RENDER_FAILED`, `TEMPLATE_BUDGET_EXCEEDED` or `OUTPUTS_TOO_LARGE`, as any run does |
| the store or the cluster did not answer in time | `CHILD_VALUES_UNSTORED` or `OUTPUTS_UNAVAILABLE`, with the class of the failure |

The artifacts a child returns must be the ones its outputs record names, and a
parent's composed task holds nothing else. An operator's cancel while a record
is made is the run's cancel.

## Reading what is on record

`ListRecordedResults` and `orkctl run records RUN` list, for such a run, each
record the engine made and each result the run's state calls succeeded that has
none. They need `run.read` on the run's Orkflow; a row's pool, Orker and
location are shown only to a caller who also holds `run.artifacts.read` there,
or `orker.read`.

| State | Means |
|---|---|
| on record | the record is there, and the run applied it |
| recorded, not applied | recorded in time, by the store's own time of it, and the run has not taken it. A task that still awaits can be told again (`orkctl run resolve --redeliver`); a child run's answer is not carried over, and its parent is run again |
| not taken | stored after the task's deadline or its run's end, or under a resume a later one replaced |
| not on record | the store said so, twice, and the run's state says the task succeeded: the alarm |
| reclaimed | the run has left the cluster, and its records with its commits |
| unread | the store did not answer, or the record cannot be used. It says nothing of the result |
| newer format | a newer replica reads it |

A page holds at most 50 rows, 25 unless asked, and says whether it was read
whole; a listing is complete only when every page was, and `orkctl` exits
non-zero otherwise. A run whose state cannot be read is `unavailable`, never a
list without its missing rows. A caller makes four calls at once and one a
second (`resource_exhausted`); a run gives 400 reads a minute over all callers,
after which a page ends where it is (`READ_BUDGET`) and its token goes on; a
replica makes 50 reads a second for these calls, sixteen at a time; and what a
replica has found costs none of these. None is drawn on by a mint, a commit, a
door or a run's own reads.

An engine that keeps no identity records (task identity off) lists a run whose
results it does not record as no rows, complete, judged from the plan the run
was started with. A run whose results are recorded answers
`failed_precondition` there, because that engine cannot read its records, and a
run whose start cannot be read answers `unavailable`. A run the cluster no
longer holds answers `failed_precondition` too: its start can no longer be
read, so whether its results were recorded can no longer be told. The caller's
limits above apply there too, and so do the replica's 50 reads a second.

### After an outage

While the store does not answer, a run cannot read the answers people give
its awaits: each stays on record, and the run takes it when it is told again
or at the await's deadline. One command finds what was not taken:

```bash
orkctl run records -n NS --not-applied
```

It lists the namespace's runs whose results the engine records (the
`results_recorded=true` run filter, which a run's `results_recorded` field
says the same of, in a run and in a row of a list, whether or not the cluster
indexes the filter: the open ones, and with `--include-ended`
those that ended since `--since`, 24 hours ago unless given), at most
`--max-runs` of them (200 unless given), which it says before it starts. For
each it prints one line a record not applied: the run, the task, who gave it,
when it was asked and stored, its deadline, and what to do:

| What to do | When |
|---|---|
| tell the run again | the run is open and its task awaits before its deadline |
| past its deadline; the run decides | the run is open and the deadline has passed: the run reads the record there |
| resume the run | a root run that ended without the answer |
| run the parent again; this answer is not carried over | a child run that ended, or whose task stopped waiting |
| stored after its deadline; not used | the answer came too late, and is never taken |

With `--redeliver` it tells each open run of the first row again
(`ResolveAwait` with `redeliver`, under `run.await.resolve`, paced as any
telling is) and prints the answer's words: `told at T`, `refused: REASON` or
`pending`. It never tells an await whose deadline has passed, a record stored
after its deadline, or a child whose parent has ended, and says why it skipped
each. It exits non-zero when a run's records could not all be read, when it
stopped at `--max-runs`, or when a telling was refused, errored or is pending.
Told is not taken: run it again after a minute to see what the runs took.

It reads only the runs started with the mark the cluster indexes: a run
submitted before the cluster indexed `OrkflowResultsRecorded`, or by a replica
whose boot could not register it, is not listed, and the command says so
before it starts. `--max-runs` is at most 1000, and a pass lists at most ten
times that many marked runs while it looks for ended ones; a pass that stops
short, or whose listing does not page on, says so and exits non-zero.

It is a loop in `orkctl` and keeps no state on any engine. It needs the
cluster to index `OrkflowResultsRecorded` ([DEPLOY.md](./DEPLOY.md#temporal-search-attributes));
where it does not, the engine warns at boot and the command is refused by name.
A run already retired to the archive is not listed by it.

## Which Orkers serve it

An Orker serves task identity only while it has checked that it may: at
boot and every five minutes it asks the engine who its credential is
(`AuthService.GetSignin`, `orker.engine.*`), and it advertises support
(`DescribeOrkerResult.identity_supported`) only while the answer names its
own Orker id, grants it `identity.token.mint` and `task.result.commit` at its
pool (or the deployment), and its storage credential is confirmed scoped. An
engine that does not answer within 30 s, an answer older than ten minutes,
a binding that is gone or a verdict that lapses ends support, logged at
error. A credential that names no Orker, shared by a pool's Orkers
(`orker_ids: any`), never serves it, and the engine records no result it
hands over: give each such Orker a credential of its own.
`ActivityService.ListOrkers` carries each Orker's own answer on its row:
`identity_supported` with its reason, `identity_storage`, its storage
credential's `store_scope` (with its detail and when it was last confirmed),
`results_scope` and the `providers` it declares, to callers holding
`orker.read`, as `DescribeOrker` does. A row of an Orker that did not answer
carries none of them.
The clock check is not yet part of the verdict. An Orker with no engine
configured serves none. A submission of a run that holds an identity asks
every uncordoned Orker of every pool the run, or any child it plans, runs a
container on, and is refused `POOL_NO_IDENTITY_SUPPORT`, naming the Orker
and its build, while one does not serve it. Where another Orker of the pool
answers, an Orker that polls the pool's channel and does not answer on its
own is refused the same way, as one that did not answer, which may pass:
submit again once it answers, or cordon it. A pool none of
whose Orkers answers, and a silent Orker whose pool cannot be told, are
logged, not refused. Dispatch is the guard for those: an Orker that does
not serve task identity refuses a task that holds one before its container
is created, `IDENTITY_NOT_CONFIGURED` (no engine, not retried) or
`IDENTITY_NOT_SERVED` (its self-check does not find support now, or has not
answered since boot; retried only under the task's own `retry:`).
These checks fail early; neither is the boundary. An Orker is trusted
with nothing it reports about itself: the mint decides every token from
the cluster's record of who holds the attempt and the caller's verified
permissions ([The mint](#the-mint)).

### What a stolen Orker gets

A stolen Orker can ask the engine for tokens only as long as its credential
is accepted. Under `auth.orker_attestation: enforce`, at an attested pool, a
static credential (a service-account key or a static token) gets no mint,
no commit, no payload key and no event-source host there, and fails
`ORKER_NOT_ATTESTED`. An attested credential copied off its host works until
its token expires, which is `max_lifetime` plus the clock skew: 11 minutes as
recommended, 61 at most. Deleting its pod does not end that. Tokens already
minted for tasks live to their own expiry. To stop a stolen Orker at once,
disable its principal, or `orker:<Orker id>` for every credential that names
it ([ACCESS.md](ACCESS.md), "Changing it"). Its Orker id, and so its tokens,
belong to one pod, so a copy of a dead pod's token does not speak for its
successor. Attestation does not change the Orker's Temporal credential or its
storage credential. [SECURITY_MODEL.md](SECURITY_MODEL.md), "Attested
Orkers", gives the bounds in full.

## On the Orker

An attempt of a task that declares an identity asks the engine for its
tokens after the commit check and the memo step, so neither a committed
result nor a memo hit mints, and before the container exists. Each token is
masked in the task's logs before any file holds it, and the files are bound
read-only at `/orkstack/identity/<name>/` (`docs/OCI_ACTIVITY_CONTRACT.md`).
The request carries the task's spec digest as the Orker computes it from
its input (`task.IdentitySpecDigest`), which the engine compares with the
digest it admitted.

- **The first tokens** are asked again while the answer says asking again
  may help, by the one retry rule below, within `orker.identity.setup_budget`
  (2 minutes); past it the attempt fails with the last answer's reason. An
  answer that ends the attempt (`IDENTITY_ATTEMPTS_EXHAUSTED`,
  `IDENTITY_ATTEMPT_EXPIRED`, `TASK_NOT_AS_ADMITTED`, `IDENTITY_SPEC_SKEW`,
  `IDENTITY_REVOKED`) is never asked again.
- **A refresh** lands at a random point between a third of the token's life
  and a quarter of its life later than that, so the items of a fan-out do
  not refresh together, and never earlier than a third. A refresh that
  could not ask, a failed local write included, is retried by the one rule;
  what is on disk stays until it expires. `IDENTITY_REVOKED` stops a
  `required` identity's container at once and ends the refreshing of a
  `best_effort` one.
- **The one retry rule:** the n-th delay after a failure is drawn between
  half of `b` and `b`, where `b` is `orker.identity.retry_min` (5 s) doubled
  n times and capped at a minute: 5–10 s, 10–20, 20–40, then 30–60.
- **The watchdog** reads, every 5 s, both the boot clock since the request
  was sent (which runs on while a host is suspended) and the wall clock
  against the engine's `issued_at`, and fires at the earlier. A `required`
  identity whose token expired unrefreshed stops the container, SIGTERM
  then SIGKILL after the grace, and the attempt fails
  `IDENTITY_REFRESH_FAILED`; a `best_effort` one writes one `[ork]` line and
  the task runs on. A replaced token stays masked until it has expired plus
  `orker.log.mask_grace` (5 minutes).
- **The clock check runs at every mint.** An `issued_at` more than 30 s from
  the Orker's clock is logged; more than `orker.identity.max_clock_skew`
  (2 minutes) fails that attempt `IDENTITY_CLOCK_SKEW`, writes no token and
  is not asked again in the attempt; it is retried only under the task's
  own `retry:`. Three such mints in a row clear the Orker's identity support
  (`DescribeOrker` says why), so no identity task is sent to it; while
  unfit it asks the engine every 2 minutes instead of 5 and reads the
  `Date` header of the answer, and one within `max_clock_skew` (plus a
  second, the header's resolution) restores support. A missing or
  unreadable `Date` is no evidence. Behind a proxy that sets its own
  `Date`, the header is the proxy's clock: reach the engine directly, or
  keep the proxy's clock in sync.
- **While the attempt runs**, its heartbeat says of each identity when what
  is on disk was issued, when it expires, and whether it is `fresh`,
  `retrying` (a refresh failed since) or `expired`; never a token, a `jti`
  or a path, at most 16 entries. The run page and `orkctl run inspect` show
  it; for an attempt whose Orker says nothing they show what the records of
  what was issued imply.
- **The attempt's record** (`TaskAttempt.identities`) says, for each
  identity, its audience, how many tokens the attempt was given, the first
  and last `jti`, the last `kid` and when the last expires; never a token.
  It is best-effort, as the record is: an Orker that is killed writes none,
  and [What was issued](#what-was-issued) is the engine's own trail. It
  says the same of each credential (`TaskAttempt.credentials`): its grant,
  provider and type, how many times the attempt was given it (the first and
  each refresh that landed), when the last expires, its refresh policy and how
  its last refresh ended (`refreshed`, `retried`, `failed`, `stopped`); never
  a value, a lease id, a login or a path. `orkctl run attempts` and the run
  page's attempt row name them. Whoever may read the run reads them, the grant's
  and the provider's names included. Like the identities, they are what the
  Orker reported, not what the engine attests: the trail of what was issued is
  the provider's own.
- **Where the files live** is chosen at boot (`orker.identity.dir`): under
  `auto`, the first of `$XDG_RUNTIME_DIR/orkstack` and
  `/dev/shm/orkstack-<uid>` that is memory-backed, the Orker's own at
  `0700` and readable from a probe container, else the work root, logged at
  warning. Under `memory`, the same candidates and never the work root: an
  Orker that finds none serves no task identity ("no memory-backed identity
  storage"). `DescribeOrker` reports `identity_storage` as `memory` or
  `disk`, or nothing when `memory` found none. A boot removes what an earlier process under the same Orker id
  left there, and each use holds the directory to the boot's checks again,
  making one the host cleared again where its parent is still memory-backed. Memory-backed storage can still be written to swap: encrypt or
  disable swap on Orker hosts.

## What was issued

Each granted mint writes one record of what it issued, beside the run's
saved state, before any token is returned (`identity.issuance.records:
required`, the default): the task, item and attempt, the calling Orker and
principal, and for each token its name, audience, subject, `jti`, `kid`
and lifetime. No token is ever recorded. `orkctl run tokens RUN [-t TASK]
[--item N]` lists them in the order they were issued (`ListIssuedTokens`,
which needs `run.read`). While an attempt runs, `orkctl run inspect` shows
each identity it holds: when it was last minted and when that expires,
`FRESH` until then and `EXPIRED` after.

What an event source's instances were issued is recorded beside the source
the same way, by instance, epoch and attempt. `orkctl event-source tokens
NAME [--instance N]` lists it, fifty records a page (`ListIssuedTokens` with
`event_source`, which needs `eventsource.read` at the source's Orkflow).

## An event source's instance

A source whose spec declares an identity, a credential or a secret through
a grant is admitted when it is saved: a create or an update that changes
its spec, or a restart. A save is admitted under a new save id, which the
source's document names (`admission_save`, written by the engine alone); a
restart is admitted under the save it restarts, and asks nothing that save
did not admit. Admission checks each audience against the namespace's
identity policy, refusing one the deployment reserves
(`IDENTITY_AUDIENCE_RESERVED`) before any other; each grant against its
provider and the source and Orkflow it lists; the saver's
`eventsource.write` (a save under `auth.mode: asserted` admits nothing);
and the source hosts of the pool its instances wait in, warning when one
does not serve task identity. It writes the save's admission record, after
the spec and before the document; a refusal changes nothing. A restart
whose save is missing or whose record cannot be used is refused
`IDENTITY_NOT_ADMITTED`: save the source again. A save that binds a writer
other than the one the source's save was admitted under (an update that
changes what it submits, or `--rebind`) admits its spec again under a new
save, naming the binder: a new service revision its instances move to one
at a time, so its identities rest from then on on the binder's
`eventsource.write`. An update that binds nobody, and a binding by the same
writer, keep the save and its writer.
When a source is deleted, its admission and issued records are removed with
what else it kept, after its tombstone.

An Orker that hosts an event source's instance asks the same mint for what
the instance holds, naming the instance and its service spec's digest in
place of a run's task. The engine answers in this order, and nothing the
request chooses pauses a source:

1. Each calling Orker's instance mints are held to a token bucket in the
   replica's memory, and each instance's to a smaller one, before anything
   is read. A credential that names no Orker is refused
   `SOURCE_HOST_NOT_PERMITTED` before anything is read.
2. The held check ([EVENT_SOURCES.md](./EVENT_SOURCES.md#how-its-instances-are-kept)):
   the Orker holds the instance's attempt, the source is neither deleted,
   paused nor being deleted, and the Orker holds `eventsource.host` and
   `identity.token.mint` at the source's pool.
3. Nothing is given for a save whose revoke is pending.
4. Each token asked must be in the admission record of the save the attempt
   was confirmed with, and, where a newer save withdraws at once, in that
   save's record too. A grant's token may name no audience: the engine
   answers the provider's.
5. The save is still allowed: each audience listed, each grant there with
   its provider and principal and still listing the source and the Orkflow
   it binds, and the save's writer still holding `eventsource.write` through
   the binding that let them save. A revocation is relayed to the source's
   workflow, whose hold-down decides any pause: it asks the same check again
   of every save the source runs, on reads sent after it began. Every save
   allowed ends the revocation; one revoked pauses the source
   (`EVENT_SOURCE_INSTANCE_FAILED`, refusal `revoked`); a check it cannot
   read is asked again, and the source is paused the same way once the
   revocation has stood an hour unanswered.
6. The tokens are signed with the instance's claims (`ork_event_source`,
   `ork_event_source_id`, `ork_instance`, `ork_epoch`, `ork_service_digest`;
   none of a run's, a task's or an Orkflow's), each living what its
   `ttl_seconds` asked, within `identity.token`'s bounds, and at most
   `identity.token.instance_max_ttl` (2 hours), and the record of what was
   issued is written first. An audience the deployment reserves is refused
   `IDENTITY_AUDIENCE_RESERVED`, as a task's is. The answer names that
   ceiling and each grant's provider, principal and audience, from the
   save's record: the Orker logs in through those alone, never through what
   the spec says of a grant.

Every answer that is not a refusal is `IDENTITY_UNAVAILABLE`, with which of
a closed set in the `Ork-Held` header and never in the message: `not-held`,
`tombstoned`, `other-id`, `no-document`, `paused-or-marked`, `unanswered`,
`revoke-pending`, `request-not-declared` and `record-missing`. The Orker asks
again within `orker.identity.setup_budget` at an instance's start; only
`SOURCE_HOST_NOT_PERMITTED` ends a start at once, and an instance is never
stopped for `IDENTITY_REVOKED`. A source's newest save is the one its
workflow applies, as the workflow's memo names it, so a save stored and not
yet applied moves nothing until the workflow loads it, on its sync or within
one `event_sources.reconcile` interval when that is lost; a mint whose
source's memo names none yet answers `record-missing`.

## Which run a token is for

A token is for one attempt of one task of one admitted run. A run is
admitted when it, or any run of its tree, holds an identity: before its
idempotency key is claimed and before it is started, the engine writes the
run's admission record,
`metadata/snapshots/{ns}/{run-id}/identity/admission-{sha256}.json`, under
the run id it is about to start, and one for each child run the tree
composes, each naming its parent's run and record. A record holds what each
task that runs a container may hold (its pool, its spec digest, and for a
task that holds an identity its identities, the attempts that may hold them
and each attempt's deadline), what started the tree and the principal that
submitted it (never in the record of a run of another namespace's Orkflow, or
of one below it, so that no token of theirs holds `ork_submitted_by`), and who
may start the run: an engine itself, a
schedule's fire, or the parent run. It is named by the SHA-256 of its own
bytes, and a 128-bit random nonce in it keeps that name secret until the run
starts: the run's plan carries the name, and nothing else does. A write that
fails refuses the submission, unavailable, with no key claimed; a submission
that loses its key to another deletes what it wrote. A task whose attempts,
`max(1, retry.maximum_attempts)` plus `attempts_extra`, exceed
`identity.attempts.max` is refused `IDENTITY_ATTEMPTS_OVER_LIMIT` before
anything is written. Before it signs, the engine checks:

- that the attempt is the cluster's current one for that task, held by the
  calling Orker;
- that the run is the one its record was written for;
- that the task is as it was admitted: its spec digest, one projection of
  the fields the engine copies unchanged from the definition into the
  task's input (`internal/task`, `IdentitySpecDigest`), is the one the
  record holds. It binds the pinned image, the command, `env`, `with`, the
  secrets, the network mode, `run_as_orker_user`, the identities, the
  credentials, the grants, and the device profiles the task names with the
  contract it needs of each. It does
  not bind the run's input, what a task reads from its needs, its pool or
  its resources.

A run an engine started itself is tied to its record by
`metadata/snapshots/{ns}/{run-id}/identity/chain.json`, which names the
first execution of the run's chain and the record's digest. The engine that
starts the run writes it from the start's answer. If that write is lost, it
is written when the run stores the snapshot of its first event, when it
carries on into a new generation, after that switch's own objects are safe
and without ever failing it, or by the first mint that needs it: only for
an execution with no parent whose first start's input names the digest of
a record written for that run id, read from object storage and never taken
from the run's history. It is create-only: once
it is there, no other execution of that run id fits it.

**What is left** (accepted in the task identity design). After the run
starts, its record's digest is in the cluster's history, readable by
anyone who can read the cluster. Whoever holds the cluster's write access
could start a second execution under the run id, with the same input, once
the real one has ended. That execution would be taken for the run if no
engine had yet written `chain.json` for it: not the starting engine, not a
generation change and not a mint. The window is from the run's start until the first of those writes.
It is open only to a holder of the cluster's write access, who can already
drive the real run. For a run a schedule fires, the digest is also in the
fire's own history from the moment the fire prepared the run; a start under
that id must still be a child of exactly that fire's execution, so the same
holder is the only one who could use it (accepted, 2026-11-20). An approval a task follows will be guarded separately:
no approval will be applied, and no task's identity granted, without the
engine's own record of it.

## What a task follows

In a run whose tree holds an identity, each task that runs a container, is
awaited or is composed **follows** the tasks of its run whose record of
success it needs before it starts: under the default join, each task it
names in `needs:` that leaves a record (a container task that is not a
fan-out, an awaited task, a composed task); under `none_failed`, only such
needs that always run (no `condition:`, the default join, and needs that
always run); under `any_failed` or `all_done`, nothing. Through a sleeping
task or a fan-out, which leave no record of their own, a task follows what
they follow. A record stands for the chain behind it, so an approval three
tasks upstream is followed without being named.

The admission holds it: what each task follows and, for a run below the
root, what the run's start follows (what its composing task follows, named
with its run) and the tasks every successful run of the definition completes.
A task that follows nothing of its own run follows what its run's start
follows.

The engine asks for those records at a mint and at both ends of a commit,
after the attempt and its spec are checked and before any token is signed, a
slot of the attempt cap taken or a result written. Each is read by its key
and held to this run and its admission: a container task's result under
`metadata/attested/`, an awaited task's resolution that is not a rejection, a
composed task's record. A task with none is refused
`REQUIRED_RESULT_NOT_RECORDED`, and only a store that said "no such key"
twice is a miss: a record that could not be read, or cannot be trusted, is
`IDENTITY_UNAVAILABLE`, asked again.

An attempt's resume scope is held against the run's resumes and never
believed: one a later resume replaced, or that no resume opened, is
`IDENTITY_NOT_ADMITTED`. In a resumed run a followed task's record counts
under the newest resume that ran the task again or opened it again, and
nowhere else, so an approval that resume opened again and nobody has given
since is a miss. An approval or a composed result left standing by a later
resume must still follow what is current: one given on a result since
replaced by a different one is a miss too.

A resume of a run that holds an identity keeps what the engine recorded and
nothing an Orker committed: each kept result is read from its record, at the
resume its run's resume records give it, never at the one its state names; an
approval or a composed task is kept only while what its record follows is
current, and an answer recorded in time that the run never applied is applied
then. A composed task whose values were not recorded is kept from its child's
outputs on record, once the cluster says the child the run's plan names
succeeded: the resume records its values from them, by the steps any composed
task's are recorded with, before it resets the run. What the attempts of a
resumed run are held to is this.

A resume opens a new set of the attempts that may hold a task's identities,
and nothing else does: an attempt's slot, its commit key and its idempotency
key are its scope's, and the record its task had before is neither answered
nor touched. A result a resume keeps is read back from the engine's record,
and a dependent stages it at the scope it was made in, never past its own
attempt's. What an Orker does not check is that the scope is the one that
decides: whoever writes the cluster can have an honest Orker stage an earlier
resume's record of a task, which is a real record of that task, once a newer
one exists.

The check asks whether a resolution is on record, not whether the run took
it: an approval someone gave that the store finished writing after the
await's deadline is one the run leaves, and is still on record here. Only a
holder of the cluster's write access could dispatch a task behind it, and a
person did give it.

An artifact a composed run receives at its start is held to its producer's
record too. The admission of a run below the root names, for each artifact
input, the task that produced it and its run, through any run that only
passes it on, and which of its tasks name it. The engine answers a mint and a
commit's preflight with those artifacts exactly as the producers' records
name them, and refuses one whose producer has no record
(`REQUIRED_RESULT_NOT_RECORDED`). One a failure handler passes may come from a
need that failed, which leaves no record: it is answered by its name alone,
and is staged as the cluster carries it. An artifact the answer does not name
is not staged. The artifacts a composed task returns are
in its record and in its child's outputs record, and count in their results'
digests.

`orkctl run plan` shows what each task follows, and so does each task row of
the run that `GetRun` answers (`TaskRun.follows`), read from the definition
it pinned when the caller may read it. Creating and validating an
Orkflow warn of a task that holds an identity and does not follow an
approval or a composed task upstream of it (under its join, or through a
need that may be skipped), and of one directly behind a sleeping task: a
sleep has no record, so it does not hold the identity back.

## Administering the issuer

| Command | Does |
|---|---|
| `orkctl admin identity issuer get` | the issuer URL, the subject format and trust domain, when this engine last read the keys and what the issuer URL served |
| `orkctl admin identity issuer export --out DIR` | writes `.well-known/openid-configuration` and `jwks.json`, and `spiffe-bundle.json` with a trust domain set |
| `orkctl admin identity keys list` | every key: its id, algorithm, when it was published and activated, whether it is retired, whether it is eligible to sign here and why not, and whether this engine signs with it, and the engines that hold it |
| `orkctl admin identity keys retire [--] KID` | retires a key: no engine signs with it again, and it is no longer served. A key id may begin with `-`; give it after `--`, with every flag before the `--` |

The reads need `identity.read` at the deployment. Retiring needs
`identity.keys.retire`, which only `admin` holds
([ACCESS.md](./ACCESS.md)). With task identity off, each command says so.
