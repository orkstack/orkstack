# orkctl

<!-- Generated from the Cobra tree by `make cli-reference`; do not edit. -->

orkctl drives the OrkStack engine: create orkflows from DSL files, submit runs,
watch their events live, and inspect runs, orkflows, and activities.

Everything an orkflow or a run belongs to is scoped by a namespace.
--namespace picks one for a single command; `orkctl namespace use`
remembers one so it does not have to be typed again.

## `orkctl access`

Apply and export the access document

The access document (kind: Access) declares the deployment's custom roles,
bindings, service accounts and disabled principals, authored as YAML and
kept in Git (docs/ACCESS.md). apply plans it against the stored document
and sends each planned write in order; export prints the stored document
as one. orkctl admin binding, role and service-account change one thing at
a time.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl access apply`

Apply an access document

apply plans the access document (kind: Access) against the stored one, then
sends each planned write to the existing RPC it names, in order, each with
the etag the write before it answered. Nothing is written when the plan has
an error.

--dry-run prints the plan and writes nothing. --check is a dry run that
exits 4 when anything would change. Only --prune deletes roles, bindings
and service accounts the document does not declare, and enables principals
it no longer lists as disabled. --expect-plan refuses a plan whose digest
differs from the one reviewed.

A binding at a namespace or an Orkflow is pinned to the one it names when
it is saved; one made again under its name since is matched by no stale
binding, which the plan warns of. --repin NAME pins it again.

Flags:

- `--check` — a dry run that exits 4 when anything would change
- `--dry-run` — print the plan and write nothing
- `--expect-plan STRING` — refuse unless the plan digest equals this one (sha256:HEX)
- `--prune` — also delete what the document no longer declares
- `--repin STRINGARRAY` — NAME: pin this binding again to what its scope names now (repeatable)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl access export`

Print the stored access document as kind: Access

export prints the stored access document as the kind: Access document an
apply would make no change from, so access managed by hand can start
being reviewed in Git (docs/ACCESS.md):

  orkctl access export > access.ork.yaml

It holds no pin, key id or revision: those are the store's.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity`

Inspect the activities this deployment can run

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity build`

Build an activity image and print the reference to pin

Build an OCI image from a Dockerfile context and push it, printing the
pinned reference to paste into `uses:`.

The push is what mints a real registry manifest digest. A locally built,
never-pushed image has none — a local image ID is not a manifest digest and
does not transfer to a second Orker — so `--push=false` produces an image you
can smoke-test but cannot pin.

This wraps the ordinary container toolchain and adds no privileged path: a
first-party image is built exactly the way any third-party image is.

Flags:

- `-f, --file STRING` — path to the Dockerfile
- `--interface STRING` — a kind: ActivityInterface document to pack into the image's org.orkstack.activity.interface, org.orkstack.activity.icon and org.orkstack.activity.docs labels (each replaces a LABEL of that key in the Dockerfile; an icon or descriptions the document does not declare are set empty, clearing a base image's)
- `--platform STRING` — target platform(s), e.g. linux/amd64,linux/arm64
- `--push` (default `true`) — push after building; --push=false builds only
- `--tag STRING` — the registry reference to build and push (required)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity inspect`

Resolve one activity and show the with: interface its image declares

Resolve one reference the way `uses:` would — a catalog name ("file") or a
registry reference ("ghcr.io/acme/migrate:v3") — and show the digest it pins
and the with: interface the image declares in its
org.orkstack.activity.interface label: which keys each op reads, their type,
whether each is required, and the keys the image writes to values.json.
It also shows whether the image declares an icon (org.orkstack.activity.icon)
and the descriptions it gives of itself, its ops and its keys
(org.orkstack.activity.docs); --json carries them whole.

An image without the label is an ordinary activity; its with: is checked by the
image itself at run time. This reads engine configuration and the registry,
never an Orker, and writes nothing.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity interface`

Author the with: interface an activity image declares

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity interface pack`

Print a label value an image's interface document packs into

Read a kind: ActivityInterface document and print the value of one label it
packs into: one line — compact JSON, or the icon's canonical SVG — the same
bytes for the same declaration.
The document is checked by the rules the engine reads each label by, so a
value this prints is never one the engine refuses.

--label names the label: interface (the default) is org.orkstack.activity.interface,
icon is org.orkstack.activity.icon and docs is org.orkstack.activity.docs,
which hold the document's icon: and its descriptions. A document that
declares no icon, or no description, prints an empty line: the empty value
declares none, and clears a label a base image set.

Pass the values to any toolchain's --label, or use `orkctl activity build
--interface FILE`, which passes all three itself.

A kind: ServiceInterface document (a service image's, by convention
service.ork.yaml) packs into one label, org.orkstack.service.interface;
the image also carries org.orkstack.service.contract=1 and
org.orkstack.service.profile=event-source/1.

Flags:

- `--label STRING` (default `interface`) — the label to print: interface, icon or docs

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity list`

List the deployment's activity catalog

List the activities this deployment can run.

An activity is an OCI image. The catalog maps a short name — "shell" — to a
registry reference and the index digest it resolved to, so what a name will
actually run is visible before a run pins it.

This reads engine configuration and never asks an Orker: an Orker executes
images, it does not decide which ones exist. Use `orkctl pool list` to ask
whether a pool has Orkers to run them.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD          OPERATORS       VALUES
  name           = != =a,b ~ ^   text
  reference      = != =a,b ~ ^   text
  index_digest   = != =a,b       text
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl activity test`

Check an image against the OCI Activity Contract

Run an image against the activity ABI, with no Orkflow and no Temporal.

The image is executed through the same dispatcher an Orker uses, so a pass
here means the same workspace construction, output scan, readability check
and commit protocol that production will apply. Nothing is reimplemented for
the test.

The image reference is used verbatim: this command does not resolve it
through the catalog, because the point is to test an image you just built.

Each probe is a command run inside the image through activity-shell's config
(with: op exec or eval, plus a command), so the image needs sh and jq and must
accept that config. An image with its own config contract (activity-http,
activity-file) is refused before any assertion, as "cannot be driven"; test
it with a fixture that speaks its config (test/fixtures/).

The report also shows the with: interface the image declares in its
org.orkstack.activity.interface label, read as apply reads it: declared,
none, or malformed. The label is optional, so it is reported, never asserted.

Requires a working container runtime. Exits non-zero if any assertion fails.

Flags:

- `--grace-period DURATION` (default `10s`) — SIGTERM-to-SIGKILL window used by the cancellation assertion
- `--keep` — keep the temporary workspaces for inspection
- `--timeout DURATION` (default `2m0s`) — per-assertion activity timeout
- `--with-identity` — also check that the image reads an identity's files through current and sees a refresh swap them

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin`

Inspect the deployment: what it is made of, and what is serving it

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin access`

Explain a decision, read the access document's history, and acknowledge a revision written around the API

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin access acknowledge`

Acknowledge a revision written around the API, once you have read it, clearing its banner

Acknowledge a revision written around the API, named by its number and digest as `admin access history` lists them, or the head as it is now. The acknowledgement is recorded once, naming who made it and when; it clears the banner on every engine and changes no access.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin access diff`

Show what changed between two revisions

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin access explain`

Say whether a principal holds a permission, and which bindings decided it

Flags:

- `-n, --namespace STRING` — the namespace the permission is asked at
- `--orkflow STRING` — an Orkflow of that namespace
- `--pool STRING` — a pool, alone

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin access history`

List the access document's revisions, newest first

Flags:

- `--limit INT` (default `50`) — the most revisions to list

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin audit`

List control-plane writes: who changed what, when, newest first

List the control-plane audit trail: one immutable record per write RPC
(namespace, orkflow, trigger, webhook, schedule, retention, image policy,
release, cache purge, run cancel, await resolve and Orker cordon changes),
succeeded or refused, read from the shared store so any replica answers.
Reads, run submissions and trigger invocations are never recorded.

Every namespace is listed unless a namespace filter narrows it; -n is refused
here, and ORK_NAMESPACE and the namespace saved by 'orkctl namespace use' are
ignored. Deployment-wide writes (retention, image policy, webhooks, releases,
Orker cordons) carry no namespace: --filter 'namespace=' selects them.

The window is at: --filter 'at<T' ends it (default now) and --filter 'at>=T'
starts it (default seven days before its end), both RFC 3339 instants with a
zone. A window with more records than the engine will scan for one page is
refused — narrow it.

PRINCIPAL is marked (verified) when the engine authenticated the caller
(auth.mode observe or enforce). Otherwise it is (asserted): whatever the
caller's gateway asserted in the Ork-Principal header (ORK_PRINCIPAL makes
this CLI assert one), which OrkStack records and does not authenticate, so
a gateway that authenticates callers must overwrite the header rather
than pass it through.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD                OPERATORS       VALUES
  at                   >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
  namespace            = != =a,b ~ ^   a namespace (names joined by '.', as team_a.prod; each a-z, 0-9, _ and starting with a letter; at most 200 bytes) or empty
  action               = != =a,b ~ ^   text
  principal            = != =a,b ~ ^   text
  target               = != =a,b ~ ^   text
  succeeded            =               true false
  error_code           = != =a,b       text
  decision             = != =a,b       text
  principal_verified   =               true false
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT32` — records per page (0 = server default, 50; at most 200)
- `--page-token STRING` — page token from a previous listing with the same filters

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin auth`

Read or lower the deployment's authentication mode, and raise its Orker attestation

auth reads the deployment's authentication mode and lowers it. The mode record
holds the highest mode the deployment runs; an engine does not start beneath
it, so a mode comes down by a command and a restart, never by one replica's
configuration.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin auth lower`

Lower the deployment's authentication mode to observe or asserted

lower rewrites the mode record to MODE (observe or asserted), below the mode it
names; then restart the engines in MODE. It never raises one: an engine raises
the record when it starts in a higher mode.

enforce to observe is never refused. To asserted is refused until the
deployment has been out of enforce for one idempotency key's life (the
longest engine.idempotency_ttl any engine advertises, and five minutes): a
retried submission under a key claimed by a principal would otherwise start a
second run. Lower to observe first; --accept-duplicate-retries skips the wait
and is recorded in the audit trail. It needs access.write at the deployment.

--orker-attestation RUNG lowers the mode record's Orker attestation instead:
enforce only to observe, then observe to off a minute later, so every running
engine reads observe first; --drop-pool POOL stops attesting a pool. The mode is
not lowered below enforce while the attestation is enforce.

Flags:

- `--accept-duplicate-retries` — lower to asserted now, accepting that a retried submission may start a second run
- `--drop-pool STRINGARRAY` — with --orker-attestation, stop attesting this pool (repeatable)
- `--orker-attestation STRING` — lower the mode record's Orker attestation to RUNG (observe, or off from observe) instead of the mode

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin auth raise`

Record the answering engine's Orker attestation in the mode record

raise --orker-attestation writes the answering engine's auth.orker_attestation,
and the subjects of each pool its auth.orkers attests, into the mode record, after
checking that every engine of the deployment holds the same configuration and
build capability. It reads the fleet again at once and once more a minute later,
and puts the record back if an engine that does not hold it appears; so it takes
a little over a minute. It never lowers: the rung only rises and every recorded
pool stays. --replace-pool POOL records new subjects for a pool already recorded.
auth.mode is raised by an engine that starts higher, never by this command.
It needs access.write at the deployment.

Flags:

- `--orker-attestation` — raise the Orker attestation to the answering engine's
- `--replace-pool STRINGARRAY` — record new subjects for this recorded pool (repeatable)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin auth status`

Show the authentication mode, the mode record and the engines that do not enforce

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin binding`

List, create, update and delete bindings

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin binding create`

Create a binding; update replaces it

Flags:

- `--role STRING` — the role the binding grants
- `--scope STRING` — deployment, namespace:N, orkflow:N/O or pool:P
- `--subject STRINGARRAY` — a subject it grants the role to (repeatable): user:, group:, claims:, serviceaccount: or cert:

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin binding delete`

Delete a binding

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin binding list`

List the bindings, configuration's included

List the bindings, configuration's included: name, role, scope, subjects and where each comes from. A binding to a credential that Orkers share (orker_ids: any) has one more column, which says what it does not grant.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin binding update`

Update a binding; update replaces it

Flags:

- `--repin` — pin the binding again to what exists under its scope now
- `--role STRING` — the role the binding grants
- `--scope STRING` — deployment, namespace:N, orkflow:N/O or pool:P
- `--subject STRINGARRAY` — a subject it grants the role to (repeatable): user:, group:, claims:, serviceaccount: or cert:

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin concurrency`

Repair a concurrency limit's own record

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin concurrency reset`

Rebuild a limit's record from the runs that hold or wait for it

Rebuild the limit's record from the runs that hold or wait for it, and wait until
it is rebuilt. A limit that answers keeps every run that is still running: no run
is stopped, restarted or moved in line. --dry-run says what a reset would do and
changes nothing.

A limit that does not answer is reset only with --force-unanswered, which accepts
that more runs than the limit may hold the key until every run that holds it is
found.

A reset is named by its request id and the time it was issued, and acts once. To
ask again about one that timed out, pass the --request-id and --issued-at it
printed.

Exit status: 0 completed or a dry run, 4 still running at --timeout, 5 refused,
1 failed, interrupted, never applied, or the command itself failed.

Flags:

- `--dry-run` — say what a reset would do, and change nothing
- `--expected-epoch INT64` — refuse when the limit was rebuilt since this epoch was read
- `--force-unanswered` — reset a limit that does not answer
- `--issued-at STRING` — when that request was issued, as it printed it (RFC 3339)
- `--request-id STRING` — the request's id, to ask about one already made (with --issued-at)
- `--timeout DURATION` (default `2m0s`) — how long to wait for the reset to finish

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin gc`

Inspect artifact reclaim: what the artifact GC deletes

gc inspects the artifact GC (reclaim, as the API calls it), which deletes the
artifact bytes of retired runs during retention cleanup (docs/STORAGE.md,
"Reclaiming space").

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin gc preview`

Show what the artifact GC would delete now, and what it keeps and why

Show what a pass of the artifact GC would do now, for at most --limit retired
runs (1000 at most) after --cursor, within 30 seconds. It writes nothing. Any
replica answers, one preview at a time.

It names the run holding the low-water mark: nothing produced before that run
was created is deleted while it is open or unarchived. --samples names objects,
and needs --namespace. Run it before setting cleanup.artifact_gc to delete.

Flags:

- `--cursor STRING` — continue from a previous preview's next cursor
- `--limit INT32` — runs to cover, 1 to 1000 (default 1000)
- `-n, --namespace STRING` — limit the preview to one namespace's runs (needed for --samples)
- `--samples INT32` — objects to name, at most 100

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity`

Read and administer the task identity issuer

identity reads the task identity issuer: the documents it publishes and the
keys it signs with. Every answer is the answering engine's own.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity issuer`

Read or export the issuer's documents

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity issuer export`

Write the issuer's documents for an HTTPS host

export writes the issuer's documents into DIR, laid out as the issuer URL
serves them: .well-known/openid-configuration and jwks.json, and
spiffe-bundle.json when a trust domain is set. Upload DIR to the issuer URL,
and export again after every key change. Files already there are replaced.

Flags:

- `--out STRING` — the directory to write the documents into

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity issuer get`

Show the issuer and what the engine last read

get shows the issuer URL, the subject format and trust domain, when the engine
last read the published signing keys, and what the issuer URL served when the
engine last checked it before a key's first signature.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity keys`

List or retire the issuer's signing keys

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity keys list`

List the signing keys

list shows every published signing key and every key the engine holds: when it
was published and began to sign, whether it is retired, whether this engine
would sign with it and why not, and how many of the engines that hold it are
polling now.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity keys retire`

Retire a signing key

retire retires a signing key: each engine stops signing with it at its next
read of the published keys, within a minute while the store answers, and it is
no longer served. It cannot be undone. Export and upload the issuer's documents
afterwards. It asks for confirmation first, and refuses when standard input is
not a terminal unless --yes is given.

--compromised-from T (RFC 3339) also retires the key as compromised from T,
which may lie in the past: what it signed for an instant before T still
verifies, and nothing from T on does. Choose the earliest moment the key may
have leaked. A run force-cancelled under it from T on reads as terminated
outside OrkStack and cannot be resumed; ask again the force cancels you still
need. It may be added to a key retired before, and only ever moves earlier.

A key id is base64url and may begin with "-": give it after "--", with
every flag before the "--", as in
`orkctl admin identity keys retire --yes --server URL -- -ZXD…`.

Flags:

- `--compromised-from STRING` — retire the key as compromised from this RFC 3339 instant, the earliest it may have leaked
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin identity providers`

List the providers each pool's Orkers declare

providers shows, for each pool, every provider any of its live Orkers
declares: its type, the Orkers that declare it, and whether an Orker that
answered lacks it or declares it otherwise. Orkers that did not answer are
listed apart. -j shows each Orker's own declaration.

Flags:

- `--pool STRING` — show this pool alone

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin image-policy`

Read or change the deployment's image supply-chain policy

image-policy reads or changes which images this deployment may apply and run:
whether a `uses:` may be a mutable tag, which registries images may come from,
and which cosign public keys a namespace may require by name. A namespace may
tighten this policy (`orkctl namespace update --require-signed-by
cosign:<key>`) and may never loosen it.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin image-policy get`

Read the deployment's image policy

Read the deployment's image policy from the store, so any replica answers the
same. A deployment that never wrote one has the empty policy: every image is
permitted, as before the policy existed.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin image-policy set`

Change the deployment's image policy

set reads the policy, applies the flags given, and writes the whole document
back. A flag left out keeps its current value.

--allowed-registry replaces the whole list (repeat it for several prefixes);
--clear-allowed-registries removes the restriction. A prefix is a literal
{registry}/{repository} prefix matched on "/" boundaries, e.g. ghcr.io/acme/.

--signing-key NAME=PATH adds or replaces a cosign PUBLIC key (cosign.pub; PATH
may be - for stdin). --remove-signing-key NAME removes one; the engine refuses
the removal while a namespace still names it.

A list that would exclude an activity of the engine's catalog is refused and
names the activities. Definitions already stored are re-checked at their next
submit; runs already accepted finish on the policy they were submitted under.

Flags:

- `--allowed-registry STRINGARRAY` — a {registry}/{repository} prefix images may come from, e.g. ghcr.io/acme/ (repeatable; replaces the whole list)
- `--clear-allowed-registries` — remove the registry restriction: every registry is permitted
- `--remove-signing-key STRINGARRAY` — remove the signing key NAME (repeatable; refused while a namespace names it)
- `--require-digest` — refuse a uses: written as a mutable tag (--require-digest=false clears it); catalog names are exempt
- `--signing-key STRINGARRAY` — add or replace a cosign public key as NAME=PATH (PATH of - reads stdin; repeatable)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin info`

Describe the engine replica that answers

Describe the engine replica that answers.

Every value except the server time is read from the replica's own build and
configuration, not observed from the cluster. Two replicas of one release
therefore answer identically; mid-rollout the build id is what differs, which
is the field to compare. Behind a load balancer this describes whichever
replica took the request.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin payload-keys`

List, rotate and re-wrap a namespace's payload data keys

payload-keys administers the data keys a namespace's runs are sealed under.
Each command names the namespace and needs payload.keys.manage on it.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin payload-keys list`

List a namespace's stored data keys and the runs sealed under each engine key

list shows each data key stored for the namespace: when it was made, the
provider key that wraps it, whether that is the key the namespace selects now,
and when it was last re-wrapped. It never shows a key's bytes. It then counts,
for each key of the engines, the open runs sealed under it, and says when the
namespace was last rotated. A count the cluster cannot give says why.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin payload-keys rewrap`

Wrap the namespace's data keys under the key it selects now

rewrap wraps every data key stored for the namespace under the key the
namespace selects now, so that the key it used before can leave
payload_encryption.allowed_keys. Repeat it until nothing remains, and only then
remove the old key from allowed_keys: a data key under a key that is no longer
allowed stays where it is (KeyNotAllowed). A data key already under the selected
key is left alone, so a rewrap is safe to repeat. It exits non-zero while any
key remains under another key.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin payload-keys rewrap-schedules`

Wrap the keys the namespace's schedules hold under the key it selects now

rewrap-schedules is for the key each schedule of the namespace holds. No
schedule holds a key yet, so for now the engine refuses it.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin payload-keys rotate`

Make the namespace's next run use a new data key

rotate records that every data key made for the namespace before now is
dropped: each engine stops serving the one it holds within 10 seconds, and the
next run it admits makes and stores a new one. A run already sealed keeps its
key. It changes no key at the provider: select another key in the namespace's
identity policy for that, then rewrap.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin principal`

List the principals seen to sign in, and disable and enable principals

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin principal disable`

Disable a principal, whatever it presents

Flags:

- `--orker STRING` — disable every credential that names this Orker id, static or attested (writes orker:<id>)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin principal enable`

Enable a principal, whatever it presents

Flags:

- `--orker STRING` — enable the credentials a disable --orker of this Orker id refused (removes orker:<id>)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin principal list`

List the principals seen to sign in over a window, newest first

List the principals seen to sign in over a window, newest sign-in first: read
from the audit trail's sign-in events and the sign-ins alive now, with whether
each is disabled and how many sign-ins it holds. Nothing stores this list; it
is derived on each read. A window whose audit trail is too large to read in
one step is refused: ask for a shorter --window.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD       OPERATORS       VALUES
  id          = != =a,b ~ ^   text
  display     = != =a,b ~ ^   text
  issuer      = != =a,b       text
  last_seen   >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT32` — principals per page (0 = server default, 100; at most 500)
- `--page-token STRING` — page token from a previous listing with the same filters
- `--window DURATION` — how far back sign-ins are read (0 = server default, 30 days)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin restore`

Reconcile the deployment after a restore of Temporal or the bucket

restore holds the steps of a restore that only OrkStack can take
(docs/RUNBOOKS.md, "Backup and disaster recovery").

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin restore reconcile`

Find runs a restore of Temporal brought back after cleanup retired them

After Temporal was restored to the instant --temporal-restored-at, list the
runs retention cleanup retired after that instant whose executions the restore
brought back, and, without --dry-run, delete those executions where the bucket
holds the run's archive, which then answers for the run. A running execution
is never deleted: cancel it, or let it finish. It also lists the runs Temporal
shows open whose finished archive the bucket holds: they will run their tail,
and send its events and webhooks, again. Nothing acts on them.

It deletes no object. Without --dry-run the engine refuses while its retention
cleanup is on: turn cleanup off on every engine first (ORK_CLEANUP_ENABLED=false).
Without --dry-run it asks for confirmation; it refuses when standard input is
not a terminal unless --yes is given.

Flags:

- `--dry-run` — list what it would delete, and delete nothing
- `--limit INT32` — cleanup records each request reads, 1 to 1000 (default 1000)
- `--temporal-restored-at STRING` — the instant Temporal was restored to, in RFC 3339 (required)
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin retention`

Read or change the deployment's maximum run retention

retention reads or changes how long a finished run may be kept, at most, in
this deployment. Every namespace's own run retention (`orkctl namespace
update --run-retention`) is bounded by it, and a namespace that sets none
inherits it.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin retention get`

Read the deployment's maximum run retention

Read the deployment's maximum run retention from the store, so any replica
answers the same.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin retention set`

Change the deployment's maximum run retention

Change the deployment's maximum run retention.

<duration> uses Go's time.ParseDuration syntax ("168h", "24h30m", …), the same
flavour every ORK_*_TTL/ORK_*_INTERVAL environment variable in this deployment
uses. It must be positive: a zero or negative duration is refused before any
request leaves this process.

Lowering it below a namespace's own run retention is refused and names that
namespace — lower the namespace first (`orkctl namespace update
--run-retention`). Namespaces that set no run retention follow the new maximum
at once: finished runs already older than it are retired on the next cleanup
pass.

Lowering it reads the current maximum, states what the next cleanup pass
removes and asks for confirmation; it refuses when standard input is not a
terminal unless --yes is given. Raising it asks nothing.

Flags:

- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role`

List, show, create, update and delete roles

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role create`

Create a custom role; update replaces its permissions

Flags:

- `--description STRING` — what the role is for
- `--permission STRINGARRAY` — a permission the role holds (repeatable)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role delete`

Delete a custom role no binding names

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role get`

Show one role and its permissions

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role list`

List the built-in and custom roles

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin role update`

Update a custom role; update replaces its permissions

Flags:

- `--description STRING` — what the role is for
- `--permission STRINGARRAY` — a permission the role holds (repeatable)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account`

List, show, create and delete service accounts and their keys

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account create`

Create a service account, with a key given or generated

Flags:

- `--description STRING` — what the account is for
- `--generate-key STRING` — generate a P-256 key pair and write its private key to this file, once
- `--public-key STRING` — a PEM public key file

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account delete`

Delete a service account

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account get`

Show a service account and its keys

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account key`

Add or remove a service account's key

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account key add`

Add a public key to a service account

Flags:

- `--public-key STRING` — a PEM public key file

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account key remove`

Remove a key, named by its thumbprint, from a service account

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl admin service-account list`

List the service accounts

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl auth`

Credentials for requests another tool makes

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl auth assertion`

Print one service-account assertion bound to one request

Print one assertion of --service-account, signed with --service-account-key, bound to the request
another tool will make: its method, its URL with its query (not its fragment) and its body.
Send it as `Authorization: Bearer <assertion>` within a minute; the engine accepts it once.

Flags:

- `--body-file STRING` — a file holding the request's exact body (none: an empty body)
- `--method STRING` — the request's HTTP method
- `--url STRING` — the request's URL

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl automation`

Apply and export automation documents

An automation document (kind: Automation) declares one namespace's
settings, schedules, triggers and webhooks by name (docs/AUTOMATION.md).
apply plans it against what the namespace holds and writes the plan;
export prints the document a namespace's current objects would be applied
from. Orkflows are created with orkctl orkflow create.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl automation apply`

Apply automation documents

apply plans each automation document (kind: Automation) against what its
namespace holds, then sends each planned write to the existing RPC it
names, in order. Nothing is written until every document has been
validated and planned. One document describes one namespace.

A directory is read non-recursively for *.ork.yaml and *.ork.yml files.
Its activity interfaces (kind: ActivityInterface) are skipped, each named
on stderr. An Orkflow (kind: Orkflow) is refused, in a directory too:
create Orkflows with orkctl orkflow create first, then apply the
automation that names them.

An automation document names its own namespace, which is authoritative:
only an -n given on this command line is checked against it, and
ORK_NAMESPACE and the saved default never apply to it.

--dry-run prints the plan and writes nothing. --check is a dry run that
exits 4 when anything would change. Only --prune deletes, and only named
objects of the sections a document declares. --expect-plan refuses a plan
whose digest differs from the one reviewed. A trigger token or a generated
webhook secret is shown once; --secrets-out writes them to a new 0600 file
instead.

An apply that creates a schedule, trigger or event source, or changes what
one submits, makes you its binder, and needs --consent KIND/NAME=DIGEST when
its Orkflow asks for an identity: the plan warns with the digest. An apply
of an unchanged document changes no binder and no consent.

Flags:

- `--check` — a dry run that exits 4 when anything would change
- `--consent STRINGARRAY` — KIND/NAME=DIGEST: consent to what the Orkflow of a schedule, trigger or event-source this apply saves asks for (repeatable)
- `--dry-run` — print the plan and write nothing
- `--expect-plan STRING` — refuse unless the plan digest equals this one (sha256:HEX)
- `--prune` — also delete named objects of a declared section the document no longer declares
- `--secrets-out STRING` — write disclosed one-time secrets to this NEW file (mode 0600) instead of stdout

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl automation export`

Print a namespace's automation as a document

export renders the automation document a namespace's current settings,
schedules, triggers and webhooks would be applied from (docs/AUTOMATION.md),
so a namespace managed by hand can start being reviewed in Git:

  orkctl automation export -n payments > automation.ork.yaml

An unnamed trigger or webhook is outside every document. The export lists
each one in a trailing comment with the command that names it in place —
keeping its token or secret — and repeats that list on stderr.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl cache`

Read and trim the memos cached tasks reuse

A cached task (cache: in an Orkflow) reuses the result of an identical earlier
run through a memo. Memos are advisory: purging them changes no result, only
whether the next run of a cached task runs its container.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl cache purge`

Delete memos, so the next run of those cached tasks runs its container

purge deletes memos and nothing else: no run, commit or artifact is touched.
It changes no result — only whether the next run of a cached task runs its
container and writes a fresh memo. It never has a default scope.

It names the memos it will delete and asks for confirmation first, and
refuses when standard input is not a terminal unless --yes is given.

Flags:

- `--all` — purge every memo of the namespace
- `--namespace-scoped` — purge the namespace-scoped memos
- `--older-than STRING` — keep memos written within this duration, e.g. 72h
- `--orkflow STRING` — purge this orkflow's orkflow-scoped memos
- `-t, --task STRING` — narrow --orkflow or --namespace-scoped to one task
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl cache stats`

Hit rate per cached task over a window, and the memos stored now

Flags:

- `--orkflow STRING` — only this orkflow's runs and orkflow-scoped memos
- `-s, --since STRING` — how far back to look: a duration such as 24h, or an RFC3339 instant (default: the last 24 hours)
- `--until STRING` — the window's exclusive end, an RFC3339 instant (default: now)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl concurrency`

Read the namespace's concurrency limits: who holds each key and who waits

A concurrency limit (concurrency: in an Orkflow) bounds how many runs hold one
key at once. These commands read each key's limit as it stands: the runs
holding its slots and the runs waiting in line, in the order they start.

A key is readable by anyone who may read the namespace's runs, and is stored
unencrypted: never render a secret or personal data into one.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl concurrency get`

Show one key's holders and line

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl concurrency list`

List the keys with runs holding or waiting

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD   OPERATORS       VALUES
  key     = != =a,b ~ ^   text
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source`

Create, inspect and evaluate event sources

An event source binds one Orkflow to one source image: each message the
image receives from its broker starts one run (docs/EVENT_SOURCES.md).

Event sources are on by default (event_sources.enabled) and need a
deployment run as a release and authenticated callers (or
event_sources.allow_asserted, under which no instance runs); list says
which is missing. Their instances run on source hosts.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source create`

Create an event source

create stores a new event source after checking it against its Orkflow's
declared inputs, its image's declared interface, the namespace's pools and
secrets, and the deployment's quotas. Its name and its Orkflow are fixed.

Give the source as flags, or as a kind: EventSource document (--file);
flags given beside a document override it.

Flags:

- `--concurrency INT32` — messages one instance handles at once
- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…)
- `--delivery STRING` — the image's delivery class: at-least-once or at-most-once
- `--description STRING` — an operator's label
- `-f, --file STRING` — read the source from this kind: EventSource document
- `--format STRING` — how a body is read: bytes or json
- `--instances INT32` — how many containers of the source run
- `--no-wait` — return once the source is written, without waiting up to 90s for its revision to be applied
- `--orkflow STRING` — the Orkflow each message starts, fixed at creation
- `--pool STRING` — the pool whose source hosts run the instances
- `--rate INT32` — messages a second one instance starts runs for
- `--uses STRING` — the source image's registry reference
- `--version STRING` — the Orkflow version to pin (default: the current one, for each message)
- `--with STRINGARRAY` — an image setting, KEY=VALUE, as a string; repeatable

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source delete`

Delete an event source

delete reads the source the name holds and deletes that source, by its id:
a source created under the name meanwhile is never touched.

--id deletes the source of that id without reading it first: the way to
remove a source this engine cannot read (EVENT_SOURCE_DOCUMENT_UNREADABLE).

Flags:

- `--id STRING` — delete the source of this id without reading it first
- `--no-wait` — return once the delete is written, without waiting for the source to be gone

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source evaluate`

Run a source's filter and mapping over a message, and say what would happen

evaluate runs a stored source (by name) or a candidate (--file) over the
message given, in the engine, with the code a source host judges by. It
starts nothing and writes nothing.

Flags:

- `--attribute STRINGARRAY` — a message attribute, KEY=VALUE; repeatable
- `--body-file STRING` — the message's body
- `-f, --file STRING` — a candidate source to evaluate, as a kind: EventSource document
- `--group STRING` — the message's group
- `--id STRING` — the message's identity
- `--subject STRING` — the message's subject

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source get`

Show an event source and its state

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source images`

Show what a source image declares

images reads one source image's labels: the contract and profile versions it
implements and its declared interface. A reference is a registry reference
or a first-party name (nats, nats_jetstream, sqs). With no reference it
lists every first-party name and the image it resolves to.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source list`

List the event sources of a namespace

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD          OPERATORS       VALUES
  id             = != =a,b       text
  name           = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  orkflow_name   = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  uses           = != =a,b ~ ^   text
  pool           = != =a,b       a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  delivery       = != =a,b       AT_LEAST_ONCE AT_MOST_ONCE
  paused         =               true false
  created_at     >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source logs`

Print one instance's stdout or stderr, of one start

logs prints what one instance of a source wrote, of its latest start unless
--start names another, from the stored log, with the Orker's own lines. -f
follows it until the instance starts again. Where the rolling window dropped
lines, stderr says how many bytes.

Flags:

- `-f, --follow` — follow the log until the instance starts again
- `--instance INT32` — the instance's index
- `--start INT32` — which start of the instance, from 1; 0 is the latest
- `--stderr` — print stderr instead of stdout

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source pause`

Pause an event source

Flags:

- `--reason STRING` — why the source is paused (required)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source receipts`

List what was decided about an event source's messages, newest first

receipts lists a source's receipts, newest first: each message delivery and
what was decided about it, with the run it started, or the reason it was not
accepted. A dead letter is expected, and superseded when the same message was
accepted later.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD         OPERATORS   VALUES
  outcome       = != =a,b   ACCEPTED DUPLICATE FILTERED REJECTED RELEASED DEAD_LETTERED DROPPED
  message_id    =           text
  received_at   >= <        RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT` (default `50`) — the most receipts to print
- `-s, --since DURATION` — only receipts of messages received in this long before now

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source restart`

Replace an event source's instances, one at a time

restart replaces a source's instances without changing the source: each new
instance starts beside the one it replaces, which stops once the new one is
ready. On a pool with no room for one more it waits for room; --in-place
stops each instance first instead.

--refresh-image resolves a registry reference in uses to its digest again;
without it the digest the source was written with stays.

Flags:

- `--in-place` — on a pool with no room for one more instance, stop each instance before its replacement starts
- `--refresh-image` — resolve a registry reference in uses to its digest again
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source resume`

Resume a paused event source

resume clears a source's pause after the checks a create makes. It neither
rebinds nor consents.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source tokens`

List the identity tokens an event source's instances were issued

tokens lists one line a token each mint of the source's instances issued, fifty
records a page, by instance, epoch and attempt and then in the order they were
issued: the instance, its epoch and attempt, the identity, its audience and
subject, the token's id and when it expires. No token is ever shown or kept.
--page-token continues a listing.

Flags:

- `--instance INT32` — only this instance's, every epoch of it
- `--page-token STRING` — continue a listing where its last page ended

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl event-source update`

Change an event source

update reads the source, applies the flags given, and writes it back under
the version it read. With --file it replaces every field you write with the
file's. Its name and its Orkflow cannot change.

A change of the Orkflow version, the constants, the mapping or the artifacts
makes you the source's binder; --rebind does without changing anything else.

Flags:

- `--concurrency INT32` — messages one instance handles at once
- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…); with no value, show it and ask
- `--delivery STRING` — the image's delivery class: at-least-once or at-most-once
- `--description STRING` — an operator's label
- `-f, --file STRING` — read the source from this kind: EventSource document
- `--format STRING` — how a body is read: bytes or json
- `--in-place` — on a pool with no room for one more instance, stop each instance before its replacement starts
- `--instances INT32` — how many containers of the source run
- `--no-wait` — return once the source is written, without waiting up to 90s for its revision to be applied
- `--pool STRING` — the pool whose source hosts run the instances
- `--rate INT32` — messages a second one instance starts runs for
- `--rebind` — make yourself the source's binder
- `--uses STRING` — the source image's registry reference
- `--version STRING` — the Orkflow version to pin (default: the current one, for each message)
- `--with STRINGARRAY` — an image setting, KEY=VALUE, as a string; repeatable
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl login`

Sign in to the server as yourself, with its identity provider

Sign in with one of the server's identity providers: by default in a browser, with a redirect
to this machine; with --device, by entering a code on any device. The tokens are kept in the
user's config directory (orkctl/credentials.json, mode 0600), one login per server, and sent
by every command that is given no other credential.

Flags:

- `--device` — sign in with a code entered on any device (the device grant)
- `--issuer STRING` — the issuer to sign in with, when the server trusts several
- `--issuer-ca-file STRING` — PEM roots to trust for the identity provider, in place of the system's
- `--no-browser` — print the sign-in URL instead of opening a browser

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl logout`

Forget the login to the server, and revoke its refresh token at the issuer

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace`

Aliases: `ns`

Manage namespaces

A namespace scopes orkflow names, runs and pool defaults. Two namespaces
may each hold an orkflow called "deploy" and never see each other's.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace create`

Register a namespace

create registers a namespace. It is idempotent for an identical spec, so a
provisioning script can be re-run; a second create that differs is refused
and says which field differs.

Flags:

- `--allow-pool STRINGARRAY` — pool this namespace may dispatch onto (repeatable; empty = unrestricted)
- `--allow-secret STRINGARRAY` — secret source this namespace's tasks may name, as scheme:pattern, e.g. 'env:SANDBOX_*' (repeatable; empty = unrestricted; on update, replaces the whole set)
- `--budget-cpu-seconds INT64` — bound on the namespace's RESERVED cpu-seconds (cpu x attempt time) over --budget-period; 0 unbounds the dimension
- `--budget-enforce` — refuse new runs once the budget is reached (=false only reports it); check that 'orkctl stats usage --since <period>' answers before enforcing: an enforced budget that cannot be measured refuses every submit
- `--budget-gib-seconds INT64` — bound on the namespace's RESERVED GiB-seconds (memory x attempt time) over --budget-period; 0 unbounds the dimension
- `--budget-period STRING` — the rolling period a budget is held against, e.g. 720h (1h0m0s to 744h0m0s)
- `--default-pool STRING` — pool a task of this namespace runs on when it names none (default "main")
- `--description STRING` — human description
- `--fair-share-weight FLOAT64` — this namespace's share of dispatch when several namespaces' tasks wait for one pool, pinned into each run at submit; 0 = the default weight of 1, else 0.001 to 1000. It takes effect only where the cluster has fair dispatch enabled
- `--hold STRING` — close this namespace to new runs, with the reason the next operator reads (runs already accepted finish untouched)
- `--label STRINGARRAY` — label as key=value (repeatable)
- `--max-running INT32` — most runs of this namespace in flight at once (0 = unlimited)
- `--require-signed-by STRING` — require every image executed in this namespace to carry a valid signature, as cosign:KEY naming a key of 'orkctl admin image-policy get' (tightens the deployment policy; never loosens it)
- `--run-retention STRING` — how long a finished run stays readable, e.g. "168h" (default: the deployment maximum; "inherit" clears a value)
- `--task-logs STRING` (default `inherit`) — override the Orker's task-log export for this namespace's runs: enabled, disabled, or inherit
- `--telemetry-attribute STRINGARRAY` — attribute stamped on every signal of this namespace's runs, as key=value (repeatable; on update, replaces the whole set)
- `--telemetry-sink STRING` — telemetry sink this namespace's runs use, by the name the deployment declares in ORK_TELEMETRY_SINKS; an unknown name is refused with the known list (default: the deployment's default sink)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace delete`

Remove an empty namespace

delete removes a namespace that holds no orkflows. One that still holds any
is refused, and the refusal names them: removing the namespace would not
remove the definitions, and they would survive where nothing lists them.

It asks for confirmation first, and refuses when standard input is not a
terminal unless --yes is given.

Flags:

- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace get`

Show one namespace

get shows one namespace. With no argument it shows the one this command
would act in — the --namespace flag, ORK_NAMESPACE, or the saved default.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace identity`

Read a namespace's identity policy history

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace identity history`

List the identity policy's revisions, newest first

history lists every revision of the namespace's identity policy, newest
first: who wrote it, verified or asserted, and when. A write that lost its
race and an earlier namespace of the same name are never in it. With no
argument it reads the namespace this command would act in.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace identity revision`

Show one revision of the identity policy, with the policy it held

revision shows revision N of the namespace's identity policy: who wrote it,
when, and the policy it held. With one argument, N, it reads the namespace
this command would act in.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace list`

List namespaces

list shows every namespace, ordered by name, narrowed by --filter — the same
filters Admin → Namespaces offers. Every match is listed; the browser's pages
are presentation.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD               OPERATORS       VALUES
  name                = != =a,b ~ ^   a namespace (names joined by '.', as team_a.prod; each a-z, 0-9, _ and starting with a letter; at most 200 bytes) or empty
  description         = != =a,b ~ ^   text
  labels.KEY          = != =a,b ~ ^   text
  default_pool        = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  hold.reason         = != =a,b ~ ^   text
  require_signed_by   = != =a,b ~ ^   text
  telemetry.sink      = != =a,b ~ ^   text
  created_at          >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
  updated_at          >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace update`

Change a namespace

update reads the namespace, applies the flags given, and writes it back
compare-and-swapping on the version it read. A flag left out keeps its
current value; if somebody else changed the namespace in between, the
write is refused rather than silently overwriting theirs.

--hold REASON closes the namespace to new runs (runs already accepted
finish untouched); --release-hold reopens it.

--budget-cpu-seconds/--budget-gib-seconds/--budget-period bound the
namespace's RESERVED cpu and memory over a rolling period; --budget-enforce
refuses new runs once it is reached, --budget-enforce=false only reports it,
and --clear-budget removes it.

Flags:

- `--allow-pool STRINGARRAY` — pool this namespace may dispatch onto (repeatable; empty = unrestricted)
- `--allow-secret STRINGARRAY` — secret source this namespace's tasks may name, as scheme:pattern, e.g. 'env:SANDBOX_*' (repeatable; empty = unrestricted; on update, replaces the whole set)
- `--attempts-extra INT32` — how many attempts past a task's own retries may hold its identity, up to identity.attempts.max_extra
- `--audience STRINGARRAY` — add a token audience the namespace's tasks may ask for; a trailing * matches any rest (repeatable)
- `--budget-cpu-seconds INT64` — bound on the namespace's RESERVED cpu-seconds (cpu x attempt time) over --budget-period; 0 unbounds the dimension
- `--budget-enforce` — refuse new runs once the budget is reached (=false only reports it); check that 'orkctl stats usage --since <period>' answers before enforcing: an enforced budget that cannot be measured refuses every submit
- `--budget-gib-seconds INT64` — bound on the namespace's RESERVED GiB-seconds (memory x attempt time) over --budget-period; 0 unbounds the dimension
- `--budget-period STRING` — the rolling period a budget is held against, e.g. 720h (1h0m0s to 744h0m0s)
- `--clear-allowed-secrets` — remove the namespace's secret-source list, leaving it unrestricted (each Orker's ORK_ORKER_SECRET_ALLOW still applies)
- `--clear-attempts-extra` — take the deployment's identity.attempts.extra again
- `--clear-audiences` — remove every audience
- `--clear-budget` — remove the namespace's budget, leaving it unbounded
- `--clear-require-signed-by` — stop requiring a signature: the deployment image policy alone applies
- `--default-pool STRING` — pool a task of this namespace runs on when it names none (default "main")
- `--description STRING` — human description
- `--fair-share-weight FLOAT64` — this namespace's share of dispatch when several namespaces' tasks wait for one pool, pinned into each run at submit; 0 = the default weight of 1, else 0.001 to 1000. It takes effect only where the cluster has fair dispatch enabled
- `--grant STRINGARRAY` — set a grant as NAME=PROVIDER:PRINCIPAL (repeatable)
- `--grant-current-only STRINGARRAY` — let only a run of its Orkflow's current version use the grant NAME (repeatable)
- `--grant-event-source STRINGARRAY` — let an event source's instances use a grant, as NAME=SOURCE:ORKFLOW: the source and the Orkflow it binds (repeatable)
- `--grant-origin STRINGARRAY` — let a grant serve one kind of start, as NAME=KIND: submit, schedule, trigger, event-source, parent-run or run-again (repeatable)
- `--grant-orkflow STRINGARRAY` — let an Orkflow use a grant, as NAME=ORKFLOW: a name, * or <owner>/<name> (repeatable)
- `--hold STRING` — close this namespace to new runs, with the reason the next operator reads (runs already accepted finish untouched)
- `--identities-current-only` — give an identity only to a run of its Orkflow's current version
- `--label STRINGARRAY` — label as key=value (repeatable)
- `--max-running INT32` — most runs of this namespace in flight at once (0 = unlimited)
- `--release-hold` — reopen a held namespace to new runs (nothing refused while it was held is started)
- `--remove-grant STRINGARRAY` — remove the grant NAME (repeatable)
- `--require-signed-by STRING` — require every image executed in this namespace to carry a valid signature, as cosign:KEY naming a key of 'orkctl admin image-policy get' (tightens the deployment policy; never loosens it)
- `--run-retention STRING` — how long a finished run stays readable, e.g. "168h" (default: the deployment maximum; "inherit" clears a value)
- `--task-logs STRING` (default `inherit`) — override the Orker's task-log export for this namespace's runs: enabled, disabled, or inherit
- `--telemetry-attribute STRINGARRAY` — attribute stamped on every signal of this namespace's runs, as key=value (repeatable; on update, replaces the whole set)
- `--telemetry-sink STRING` — telemetry sink this namespace's runs use, by the name the deployment declares in ORK_TELEMETRY_SINKS; an unknown name is refused with the known list (default: the deployment's default sink)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl namespace use`

Remember a namespace as the default for later commands

use saves a namespace in orkctl's config file so it does not have to be
typed on every command. --namespace and ORK_NAMESPACE still win over it.

The namespace is read from the engine first: saving a name that does not
exist would make every later command fail for a reason recorded in a file
the user has stopped thinking about.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker`

List the deployment's Orkers, cordon one, or wait for one to drain

An Orker is one execution process. This command lists the deployment's
Orkers, cordons one so it takes no new task and opens no new pin, and waits
for one to drain. Orkers are deployment infrastructure, not namespace
objects: these commands ignore --namespace.

An Orker also cordons itself while object storage does not answer it, and
resumes by itself; the list says which cause holds.

A cordon is a flag in the Orker process and nowhere else: it touches nothing
already running, and a restarted Orker comes back ready.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker cordon`

Stop one Orker taking new tasks and opening new pins

Cordon one Orker: it takes no new task and opens no new pin, and everything
already running on it — containers and open pins — finishes where it is.
The reason is required; it is what every reader of the fleet sees beside
the state. The cordon is lost if the Orker restarts.

Flags:

- `--force` — go on even where this source host's event-source instances would have no room on its pool's other source hosts
- `--reason STRING` — why this Orker is cordoned (required)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker drain`

Cordon one Orker and wait until it runs no task and hosts no pin or event-source instance

Cordon one Orker, then ask it every few seconds how much work it still holds,
until it reports no running task, no open pin and no event-source instance.
The cordon moves each instance to another source host of its pool, where one
has room; an instance never ends by itself.

Exit 0 means the Orker measured zero: it is safe to stop the process.
Exit 4 means --timeout passed first; what is still running is printed, and
stopping the process then fails any open pin's run with PIN_HOST_LOST.
An Orker cordoned only because object storage does not answer gets an
operator's cordon too, so it does not resume in the middle of the drain.

Exit 1 means the Orker stopped answering, or was uncordoned or restarted
(a restart clears the cordon, so it is taking work again).

Nothing server-side holds drain state: this is a loop in orkctl.

Flags:

- `--force` — go on even where this source host's event-source instances would have no room on its pool's other source hosts
- `--reason STRING` — cordon reason; default keeps an existing one, else "orkctl orker drain"
- `--timeout DURATION` (default `30m0s`) — how long to wait for the Orker to finish its tasks and pins (on this command, not the per-request timeout)
- `-w, --watch` — print a line each time the running tasks or open pins change

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker get`

Show one Orker: its state, profiles, load and open pins

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker list`

List every live Orker with its pool, load and cordon state

List every live Orker of the deployment, narrowed by --filter
(--filter pool=build keeps the Orkers that report serving build).

The list comes from the cluster (who is polling) and from each Orker's own
answer, so any replica answers the same. An Orker that could not be asked is
listed as `unknown (unreachable)` with the reason under the table: its load
is unknown, never zero, and a filter on pool, build_id, cordoned or attestor
keeps it.
An Orker that stopped reads this way for up to 90 seconds, because the cluster
still remembers it polling.
STATE names every cause that holds a cordon, an operator's first:
cordoned (operator; profile drifted). PROFILES is each profile the Orker
offers with its kind and the cause on it, a100 (gpu; drifted), and for a
profile of more than one contract or another label its contracts, the
default of several starred, sensor:1*,2 (devices), and what the default
accepts, sensor:2 +acc 1 (devices);
each profile cause is a line under the table with what was found and how it ends.
PINS is open/max for a pin host and - otherwise. CAPACITY is what an Orker
declaring one admits tasks within, and RESERVED what stands reserved against
it, pinned members included and each outstanding poll counted at the per-task
cap, so an idle Orker shows its pollers' share; both are - for an Orker that
declares none.
CREDENTIAL is what the Orker reported of its own credential: kubernetes or
spiffe when an attestor's token, none when not attested, unknown for an Orker
from before Orker attestation or one that could not be asked; PRINCIPAL is the
principal it reported. Both are the Orker's own report, never a decision:
--filter attestor!=kubernetes keeps every Orker that could not be asked.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD      OPERATORS       VALUES
  orker_id   = != =a,b ~ ^   an Orker id
  pool       = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty; an unreachable row is kept
  build_id   = != =a,b ~ ^   text; an unreachable row is kept
  cordoned   =               true false; an unreachable row is kept
  attestor   = != =a,b       text; an unreachable row is kept
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orker uncordon`

Clear an operator's cordon so the Orker can take work again

Clear the operator's cordon on one Orker. An Orker that has cordoned itself
because object storage does not answer stays cordoned until the store answers
again, then resumes by itself; this command cannot override that.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow`

Aliases: `of`

Create and inspect orkflows and their versions

An orkflow's versions are immutable: creating an edit adds a version and
never rewrites one. Which version runs is a pointer you move with
`promote`, and move back the same way.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow callers`

List what in this namespace starts or composes an orkflow, and the version it pins

callers lists every composing orkflow task, trigger and schedule in the
namespace that references the orkflow, with the version each one pins, or
`current` when it follows the current version — which is what a promotion
moves. A composing orkflow always pins a version.

It is a scan made per request (there is no caller index): by default the
version each orkflow runs now; --all-versions reads every stored version.

Flags:

- `--all-versions` — scan every stored version of every orkflow, not only the version each one runs now

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow compat`

Show what a version changes in the declared interface (inputs and outputs)

compat classifies how the declared interface of one stored version — its
inputs: and its outputs: — changes in another. Every input and output gets a
finding marked compatible, BREAKING or unknown. Tasks, images, with:, pools
and output templates are implementation and never findings; `orkflow diff`
shows them.

With two arguments the comparison is from the current version. An empty
version ("") on either side also means the current one.

An orkflow with no outputs: declares no return contract, so its output side
is unknown, never compatible. compat is a read: it exits 0 whatever the
verdict; --json's verdict is what a CI job checks.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow create`

Create orkflow versions from Orkflow documents

create uploads Orkflow documents (kind: Orkflow) to the engine, which
compiles, validates and stores each one as a version. Compilation errors
are reported by the engine.

A version is immutable: creating a document whose version is already
stored with the same source writes nothing, and one stored with different
source is refused. An edit is a new version; a document with no version:
is given one when it is first created.

A directory is read non-recursively for *.ork.yaml and *.ork.yml files,
and nothing is stored until every document has been validated. A
directory's activity interfaces (kind: ActivityInterface) are skipped,
each named on stderr; one named on the command line is refused. An
automation document (kind: Automation) is refused, in a directory too:
orkctl automation apply applies those.

--dry-run prints what would be stored and writes nothing. --check is a dry
run that exits 4 when a version is not stored yet.

Flags:

- `--check` — a dry run that exits 4 when a version is not stored yet
- `--dry-run` — print what would be stored and write nothing

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow delete`

Delete an orkflow and all its versions

delete permanently removes an orkflow definition and all its stored versions.
This action will delete all versions and cannot be reversed.

It asks for confirmation first, and refuses when standard input is not a
terminal unless --yes is given. Deletion is still refused when active or
recent runs use the orkflow: --yes skips only the local confirmation prompt;
server run-safety checks still apply.

Flags:

- `--yes` — do not ask for confirmation (required when standard input is not a terminal); server run-safety checks still apply

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow diff`

Show what changed between two versions

diff renders the unified diff between two versions' source YAML. The diff
is computed by the engine, so every client shows the same answer.

An empty version ("") on either side means the current one, so
`orkctl orkflow diff deploy "" 2.0.0` reads as "what would promoting change".

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow edit`

Edit an orkflow in $EDITOR and apply the result

edit fetches a version's source YAML, opens it in $EDITOR, and applies
what you save as a NEW version — a stored version is never rewritten.
Saving without changing anything applies nothing.

--version picks the version to start from. ANY stored version is a valid
base, and editing an old one is how you fork forward from it: the result
becomes the newest applied version, and what runs does not change until
you promote it. Without --version the base is the newest applied version.

If somebody applies a version while your editor is open, the apply is
refused and names both versions so you can diff them — whichever version
you started from. Your edit is kept in a file the refusal names.

Flags:

- `--editor STRING` — editor command to open the document with (default: $ORK_EDITOR, $VISUAL, $EDITOR)
- `--version STRING` — version to edit; any stored version is a valid base (default: the newest applied)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow get`

Show one orkflow

Flags:

- `--version STRING` — orkflow version (default: the current one)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow list`

List registered orkflows

list shows the current version of every orkflow in the namespace, ordered by
name, narrowed by --filter. Filters apply before the page is cut; when more
orkflows match than one page holds, the command prints the next page's
command.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD               OPERATORS       VALUES
  name                = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  version             = != =a,b ~ ^   text
  description         = != =a,b ~ ^   text
  labels.KEY          = != =a,b ~ ^   text
  definition_digest   = != =a,b       text
  created_at          >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT32` — maximum number of orkflows to return (0 = server default)
- `--page-token STRING` — page token from a previous list

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow promote`

Make one version the current one

promote points an orkflow at an existing version. Runs submitted after it
with no --version execute that version; runs already in flight finish on
the version they started with.

Rolling back is the same command with the older version.

Promoting compares the version's declared interface (its inputs: and
outputs:) with the version that runs now. A BREAKING change is refused,
naming each change, until you pass --acknowledge-breaking; compatible and
unknown changes are never refused. A rollback is gated alike: rolling back
across an added input removes it. See orkctl orkflow compat and callers.

Flags:

- `--acknowledge-breaking` — promote even when the version breaks the declared interface of the one that runs now; see orkctl orkflow compat

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow validate`

Validate an orkflow without storing it

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl orkflow versions`

Aliases: `vs`

List an orkflow's versions, newest first

versions lists every stored version of one orkflow, newest applied first.
CURRENT marks the version a run with no --version executes: the promoted
one, or the most recently applied when nothing was ever promoted.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl pool`

Inspect the pools a namespace may dispatch onto

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl pool list`

List the pools in scope, with the Orkers serving each

List the pools this namespace may dispatch onto.

A pool is a set of Orkers. The counts come from the cluster — who is polling
for the pool's work right now — so any replica answers the same. A pool with
no live Orkers is listed, and says so: a task sent there waits for a worker
that is not running.

This read NARROWS and never refuses. A pool the cluster could not answer for
is still listed, with `unknown (unreachable)` where its count would be and the
reason printed under the table — one unreachable pool must not hide the
healthy ones. `unknown` and `0` are different answers: 0 means start an Orker,
unknown means ask again.

The count includes an Orker that stopped in the last 90 seconds, which the
cluster still remembers polling and `orkctl orker list` shows as
`unknown (unreachable)`. An Orker restarted under the same id is one Orker
throughout; one restarted under another id, as a new host gives it by
default, is two until then. Set ORK_ORKER_ID to keep it one.

Which activities a pool can run is engine configuration, not something an
Orker reports: use `orkctl activity list` for the catalog; this command
answers who is available to run it.

LAST SEEN is how fresh the count beside it is; a pool whose Orkers have all
gone quiet shows no time at all rather than the moment the last one was
heard.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD        OPERATORS       VALUES
  name         = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  is_default   =               true false
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release`

Show which release takes new runs, change it, and wait for one to drain

A release is one build of OrkStack: ork and orker built and deployed together,
named by ORK_BUILD_ID. These commands show which release takes new runs,
change it, and wait for the release before it to finish its runs. Releases
are deployment-wide, not namespace objects: these commands ignore --namespace.

ramp and promote are refused, with nothing changed, when the release could not
carry the runs it would take: no engine of it is running, a pool in use has no
uncordoned Orker of it, a pool that hosts pins has no pin host of it, or runs
started before any release was current are still executing.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release promote`

Make one release take every new run

Make one release take every new run. Runs already executing on the release before it
finish there and are never moved. Refused, with nothing changed, when the release
could not carry the runs it would take; the refusal names every reason and what to
start. There is no override: the cluster's own commands (docs/DEPLOY.md) remain.

Also refused while runs that use task identity are open, or cannot be counted, and
an engine of the release lacks task identity: those runs would stop until an
engine that has it returns. --abandon-identity-runs promotes it anyway
(docs/UPGRADING.md).

Likewise while runs with encrypted payloads are open, or cannot be counted, and an
engine of the release lacks payload encryption: --abandon-encrypted-runs promotes
it anyway (docs/UPGRADING.md).

It names the release that is current now and asks for confirmation before the
change, and refuses when standard input is not a terminal unless --yes is given.

Flags:

- `--abandon-encrypted-runs` — go ahead while runs with encrypted payloads are open and an engine of the release lacks payload encryption; those runs stop until an engine that has it returns
- `--abandon-identity-runs` — go ahead while runs that use task identity are open and an engine of the release lacks task identity; those runs stop until an engine that has it returns
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release ramp`

Send a share of new runs to a release that is not current

Send N% of new runs to one release that is not current, and the rest to the
current release. --percent 0 stops the ramp of the release that is ramping.
A ramp above 0 is refused, with nothing changed, when the release could not
carry the runs it would take. Runs already executing are never moved.

Flags:

- `--percent INT` — share of new runs, 1–100; 0 stops the ramp (required)
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release rollback`

Return new runs to a release that was current before

Return new runs to a release that was current before: promote, aimed only at a
previous release. Runs executing on the release rolled back from finish there.

Refused while runs that use task identity are open, or cannot be counted, and an
engine of the release lacks task identity: those runs would stop until an
engine that has it returns. --abandon-identity-runs rolls back anyway
(docs/UPGRADING.md).

Likewise while runs with encrypted payloads are open, or cannot be counted, and
an engine of the release lacks payload encryption: --abandon-encrypted-runs rolls
back anyway (docs/UPGRADING.md).

It names the release that is current now and asks for confirmation before the
change, and refuses when standard input is not a terminal unless --yes is given.

Flags:

- `--abandon-encrypted-runs` — go ahead while runs with encrypted payloads are open and an engine of the release lacks payload encryption; those runs stop until an engine that has it returns
- `--abandon-identity-runs` — go ahead while runs that use task identity are open and an engine of the release lacks task identity; those runs stop until an engine that has it returns
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release status`

List every release, its role, its engines and Orkers, its runs, and what blocks it

List every release the cluster knows: its role (current, ramping N%, previous,
candidate), its engines and Orkers, the pools it serves, its runs in flight,
whether it is drained, and every reason a release that does not take new runs
may not start to. A count that could not be read is `unknown`, never 0.

--watch reprints the view every few seconds when it changes, until interrupted.
--filter selects release rows; every other line is the deployment's, and
blockers are still judged against the whole deployment.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD      OPERATORS       VALUES
  build_id   = != =a,b ~ ^   text
  role       = != =a,b       CURRENT RAMPING PREVIOUS CANDIDATE
  drained    =               true false
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `-w, --watch` — reprint the view whenever it changes, until interrupted

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl release wait`

Wait until a release that takes no new runs is drained and may be stopped

Ask every few seconds until the release is drained: the cluster reports none of
its runs executing AND no Orker of it hosts an open pin. Each change in what still
holds it — its runs, and each open pin with the Orker it lives on — is printed.

Exit 0 means it is drained (or the cluster has already forgotten it): its engines
and Orkers may be stopped. Exit 4 means --timeout passed first; what remains is
printed. Exit 1 means it takes new runs, is unknown, or the engine stopped
answering. The cluster refreshes its drain verdict on a delay of minutes.

Nothing server-side holds wait state: this is a loop in orkctl.

Flags:

- `--timeout DURATION` (default `1h0m0s`) — how long to wait for the release to drain (on this command, not the per-request timeout)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run`

Submit and observe orkflow runs

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run again`

Submit a new run from a prior run's pinned definition and inputs

Flags:

- `--allow-empty-pool` — submit even when the selected pool has no live Orkers
- `--dry-run` — print the exact new submission without starting it
- `--idempotency-key STRING` — dedupe key for the new run; with no input, finds the run after the source lost its input or was removed
- `-i, --input STRINGARRAY` — override source input as key=value (repeatable)
- `--input-json STRING` — JSON object merged into source inputs before --input
- `--no-cache` — ignore every memo for this run: each cached task runs its container and refreshes its memo
- `--origin-ref STRING` — correlation reference recorded on the run, e.g. a CI job URL or a ticket; at most 256 bytes
- `--version STRING` — override the source run's pinned orkflow version

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run artifact`

Read one recorded artifact

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run artifact download`

Download one recorded run artifact

Flags:

- `--item INT32` — the item of the fan-out --task names (required for a fan-out)
- `--kind STRING` — artifact kind: output, values, stdout, stderr
- `--name STRING` — exact artifact name returned by run artifacts
- `-o, --output STRING` — destination file
- `--overwrite` — replace an existing destination file
- `-t, --task STRING` — task that recorded the artifact

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run artifact provenance`

Show whether a recorded artifact's bytes remain and which archived runs recorded the same object

provenance reads the object index the run archive keeps for cleanup: whether the
artifact's bytes are still in the object store, whether this run's reference is held,
released by cleanup, or absent, and every archived run of this namespace that recorded
the same object. Missing bytes are a finding, not an error: the command exits 0.

Flags:

- `--expect-sha256 STRING` — fail unless the recorded digest is this lowercase hex sha256
- `--item INT32` — the item of the fan-out --task names (required for a fan-out)
- `--kind STRING` — artifact kind: output, values, stdout, stderr
- `--name STRING` — exact artifact name returned by run artifacts
- `-t, --task STRING` — task that recorded the artifact

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run artifacts`

List artifacts recorded for a run

Flags:

- `--item INT32` — only this item of the fan-out --task names (0-based)
- `-t, --task STRING` — only artifacts for this task

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run attempts`

List every attempt of a run's tasks, including retried-away ones

attempts prints one row per try of each task of a run, oldest first.

A retry is invisible in `run get`: Temporal keeps only the final outcome
of a task, so the try that failed and was retried away is not in the run
snapshot. This reads the record the Orker filed for each attempt instead,
which is where the failed try's error, phase, exit code and Orker live.

An attempt whose Orker died before it could file one is still listed, as
UNREPORTED with dashes: the timeline never has a silent hole, and an
unreported attempt is an absent record rather than a failure.

PROFILES, for a run whose tasks name device profiles, is each profile an
attempt ran with and the contract it ran under: sensor (contract 2,
accepting 1), or sensor (contract 2, needed by the image) when the task's image
chose it.

CREDENTIALS, for a run whose tasks hold credentials, is each credential an
attempt held, how many times it was issued and how its last refresh ended:
lease (issued 2, refreshed), or lease (issued 1, refresh retried). Never a value.

With --task the full error of every failed attempt is printed under the
table, each with the command that prints that attempt's output.

Records are read from the artifact store, never from the engine's memory,
so any replica answers — including one that never started the run.

Flags:

- `--item INT32` — only this item of the fan-out --task names (0-based)
- `-t, --task STRING` — only this task's attempts, with the full error of every failed one

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run cancel`

Request cancellation of a run

cancel requests cancellation of a run of the namespace this command acts
in. A run of another namespace is not found here: cancelling is a write,
and holding an id is not authority over somebody else's tenant.

A failing run's failure handlers are stopped too; the run still ends
FAILED with its original reason.

A run this request cancels records who asked: the Ork-Principal your
gateway asserts, or $ORK_PRINCIPAL when this CLI talks to the engine
directly. It is an assertion, never authenticated; `run get` and
`run list` show it as asserted.

--force ends an open run that an ordinary cancel does not end. The run is
asked to cancel, and is ended only once it has made no progress for --grace,
or has still not ended at the deployment's ceiling. Nothing of a run ended
that way runs afterwards: no failure handler, no output, and its tasks read
as of its last event. It ends CANCELED with RUN_FORCE_CANCELED. Its child
runs are only asked to cancel; --cascade also force-cancels every open run
below it, each with its own grace, and needs the permission at the namespace.
A child run's own cancellation graces do not lengthen --grace: where they are
long, give one. Repeating the command joins, or finishes, what an earlier one
left.

Exit codes with --force:
  0  accepted; with --wait, the run has ended, and with --cascade nothing
     below it is open
  1  it failed, or the cascade left something open or unknown
  4  --wait-timeout passed first
  5  refused
  6  the cascade was accepted and still runs (without --wait)

--filter cancels the open runs of the namespace that match, in two steps.
Without --yes it previews them: newest first, up to --max, child runs listed
but never acted on (cancelling their root reaches them), and a digest of
what it listed; nothing is cancelled. --yes previews and then confirms that
exact preview: only the runs it listed are asked to cancel, each checked
again first. A run asked stays open until it ends; preview again once the
cancelled runs have closed. --filter needs a namespace, --reason, and the
run.cancel.bulk and run.read permissions in the namespace.

Exit codes with --filter:
  0  previewed, or every listed run was acted on
  1  some run was skipped, failed or not reached
  5  the request was refused

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD                OPERATORS       VALUES
  orkflow_name         = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  status               = != =a,b       PENDING RUNNING PAUSED SUCCEEDED FAILED CANCELED SKIPPED
  created_at           >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
  origin.kind          =               SUBMIT TRIGGER SCHEDULE PARENT_RUN RUN_AGAIN EVENT_SOURCE
  origin.id            =               text; needs origin.kind=
  origin.root_run_id   =               text
  queued               =               true; a row that has ended never matches
  queued_on            =               text; a row that has ended never matches
  holding              =               text; a row that has ended never matches
  results_recorded     =               true; a row that has ended matches too
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `--cascade` — with --force: also force-cancel every open run below it
- `--dry-run` — with --cascade: list the open runs below it and do nothing
- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--force` — end the run even if an ordinary cancel does not (needs --reason)
- `--grace DURATION` — with --force: how long the run may make no progress before it is ended (default: the least allowed)
- `--max INT32` — with --filter: the most runs to list (0 = the deployment's default)
- `--reason STRING` — human readable cancellation reason
- `--request-id STRING` — with --force: names this request to whoever repeats it, so the same id is the same request
- `--stop` — with --force: stop the run's newest cascade; those it started go on
- `--wait` — with --force: wait until it is over
- `--wait-timeout DURATION` (default `1h0m0s`) — with --force: how long --wait waits
- `--yes` — with --filter: confirm the preview and cancel the runs it lists

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run diff`

Compare two runs field by field

diff compares two runs of one namespace: the pinned definition, the input,
and per task its status, attempt, pool, pin, orker, exit code, error,
duration, the image it was dispatched with and the platform manifest the
Orker ran. Only differences are listed.

A value that does not apply prints as -, and evidence that is gone (a
reclaimed attempt record, a deleted definition) prints as unavailable with
its reason under the table: the two never look alike.

Two runs of different orkflows are compared and flagged, never refused.
--only narrows the fields (and what the engine reads); a task only one run
has is always listed, whatever --only names. The comparison is computed by
the engine on every call and stored nowhere. Exit status is 0 whenever the
comparison succeeded, identical or not; scripts read --json.

Flags:

- `--only STRINGSLICE` — compare only these fields (comma-separated or repeated); presence is always compared

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run evidence`

Export and verify a finished run's evidence bundle

A run's evidence bundle is one tar.gz holding everything the run recorded:
the archived run and events, the pinned definition's YAML, and per task
commit.json, values.json, every output artifact, every attempt record and
every attempt's stdout.log and stderr.log. Its first member, MANIFEST.json,
names each member's origin, size, sha256 and state. See docs/RUN_EVIDENCE.md.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run evidence export`

Write a finished run's evidence bundle to a file

Export assembles a finished run's evidence bundle on the engine and writes it
to --output. The file is committed only once the engine confirms a complete
bundle; an interrupted export leaves nothing behind.

--json writes no file: it prints MANIFEST.json itself — the exact document the
bundle would carry as its first member, not a proto envelope.

Flags:

- `--item INT32` — narrow a fan-out --task to one item
- `--no-artifacts` — leave out the tasks' output artifacts
- `--no-logs` — leave out every attempt's stdout.log and stderr.log
- `-o, --output STRING` — destination file (required unless --json)
- `--overwrite` — replace an existing destination file
- `-t, --task STRING` — narrow the per-task members to one task

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run evidence verify`

Check an evidence bundle's members against its MANIFEST.json

Verify hashes every member of a bundle and compares it with MANIFEST.json. It
needs no server, no credentials and writes nothing to disk. Reclaimed,
unrecorded and withheld members are findings, not failures; any member whose
bytes do not match is named and the command exits 1. It reads the bundles this
release's engine writes (schema_version 3) and refuses any other by name.

--against-store additionally asks the engine for the live manifest of the same
run and scope and compares the two member by member.

Flags:

- `--against-store` — also compare the bundle with the engine's live manifest of the run

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run get`

Show one run

get shows one run of the namespace this command acts in. A run id
addresses a run inside a namespace, so a run of another one is not found
here even when its id is known.

The task table shows each task's FINAL outcome, which is all Temporal
keeps: a try that failed and was retried away is not in it. --attempts
adds the per-attempt timeline underneath, the same table
`orkctl run attempts` prints. --timing adds the wait/run/total table and
each attempt's phases, the same output `orkctl run timing` prints.

The VALUES table shows what each task returned, for at most 50 tasks: up to
64 characters of its JSON, with anything a terminal could obey as an
escape. A longer value is cut, and one the run holds only by reference is not
fetched; each names the command that saves it. --tree adds the table under
each child run's tasks. --expand adds one for that fan-out's items, reading up to
50 of them from the store, because a run holds only a reference to an
item's values; that is one request per row. --json never reads them.

Flags:

- `--attempts` — also print every attempt of every task, including the ones that were retried away
- `--depth INT` — with --tree, stop descending below this level of child runs (default: the whole tree)
- `--expand STRINGARRAY` — print every item of this fan-out task (repeatable)
- `--timing` — also print each task's wait, run and total time and every attempt's phases
- `--tree` — also print every child run a composed task started, and theirs, depth first

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run inspect`

Show what each in-flight task of a run is doing right now

inspect prints, for every task of a run, what its in-flight attempt is
doing now: its state, the phase the Orker reports, the container, the
bytes the workload has written to stdout and stderr, how long the
attempt has been running and how long ago its Orker last heartbeated.

The detail is the Orker's heartbeat, read from the cluster. A heartbeat
that is not there is reported as unavailable with its reason, never as
zero. A heartbeat older than two ceiling ticks is STALE: the Orker is gone
or partitioned, and the footer names the instant Temporal will time the
attempt out.

An attempt no Orker has started is waiting for an orker on its pool. When
every Orker of that pool is at its declared capacity, the footer says it
is waiting for capacity instead, with what stands reserved against what
the pool's Orkers admit within. When no Orker of that pool takes new
tasks and at least one has cordoned itself only because object storage
does not answer, it says it is waiting for object storage, which uses no
attempt.

With --watch the table is printed again every --interval until the run is
terminal, and the exit code is the run's (0 succeeded, 2 failed,
3 canceled). --json prints the raw response; with --watch, one compact
response per line.

Flags:

- `--interval DURATION` (default `5s`) — poll period under --watch (at least 1s)
- `--item INT32` — only this item of the fan-out --task names
- `-t, --task STRING` — only this task
- `-w, --watch` — poll until the run is terminal

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run list`

List runs, newest first

list shows runs of the namespace this command acts in, live and finished,
newest first, narrowed by --filter. When more runs match than one page
holds, the command prints the next page's command.

--filter origin.kind=KIND keeps runs by what started them (SUBMIT, TRIGGER,
SCHEDULE, PARENT_RUN, RUN_AGAIN or EVENT_SOURCE), and --filter origin.id=ID
beside it narrows that to one originating object (a trigger, schedule or
event source id, a source or parent run id). A run started before origins
were recorded matches no origin.kind filter.

--filter origin.root_run_id=ID keeps every run below that root of a composed
chain, however deep. The root itself holds no root, so it is not listed.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD                OPERATORS       VALUES
  orkflow_name         = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  status               = != =a,b       PENDING RUNNING PAUSED SUCCEEDED FAILED CANCELED SKIPPED
  created_at           >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
  origin.kind          =               SUBMIT TRIGGER SCHEDULE PARENT_RUN RUN_AGAIN EVENT_SOURCE
  origin.id            =               text; needs origin.kind=
  origin.root_run_id   =               text
  queued               =               true; a row that has ended never matches
  queued_on            =               text; a row that has ended never matches
  holding              =               text; a row that has ended never matches
  results_recorded     =               true; a row that has ended matches too
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT32` — maximum number of runs to return, at most 200 (0 = server default, 200)
- `--page-token STRING` — page token from a previous list

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run logs`

Print a run's task output, and follow it live with -f

logs prints what a run's tasks wrote, in order.

With -f it follows the output as it is produced and returns when the run
reaches a terminal state. Without -f it prints what has been stored and
returns, even while the run is still going: a replay never turns into a
follow. Naming one task with --task prints that task's output verbatim;
without it every task of the run is printed, each line prefixed with the
task that wrote it.

Output is read from the artifact store, never from the engine's memory, so
any replica answers — including one that never started the run, one whose
Orker has exited, and a run that finished before this command was typed.

--from-seq resumes after a chunk sequence already seen, which is what a
reconnecting client hands back. A sequence is dense PER ATTEMPT and starts
again at 1 on a retry, so a cursor has to say which attempt it counted:
pin the try with --attempt, or name it with --from-attempt. A cursor with
no attempt is refused rather than applied to whichever try happens to be
latest, which would silently skip that try's first chunks.

With -f, a stream that ends as unavailable, as canceled when logs did not
cancel it, because its connection to the engine ended, or with no end of
the log, is opened again after the last chunk printed, so no line is printed
twice or skipped, and a try that ended meanwhile is printed whole before the
next; each resume is said on stderr. Any error the engine itself reports
ends it, as do 6 resumes in a row that deliver nothing. Without -f a read
is one read, and its failure ends it.

The exit code reports whether the log could be read, not how the run
ended; `orkctl run watch` is the command whose exit code is the outcome.

A fan-out task (each:) writes one log per item: name it with --task and
--item N. Without --task a fan-out prints one line naming that command.

Flags:

- `--attempt INT32` — print this attempt of the task (0 = the latest attempt that produced output)
- `-f, --follow` — follow the output live, returning when the run reaches a terminal state
- `--from-attempt INT32` — the attempt --from-seq counts chunks of (0 = the attempt --attempt pins)
- `--from-seq INT64` — resume after this chunk sequence (0 = from the start of the task's output)
- `--item INT32` — print this item of the fan-out --task names (0-based)
- `-t, --task STRING` — print only this task's output

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run pause`

Pause a run: running work finishes, nothing new starts

pause stops a running run starting anything new: no task, fan-out item,
child run, pin, await, sleep or failure handler, except what an
already-open pin needs to finish. Work it started finishes under its
own rules, and its running child runs are paused too. Every clock keeps
running: a timeout, an await's deadline or a sleep's wake-up is not
stretched. Unpause it with `orkctl run unpause`.

A pause lasts at most --timeout (the deployment's engine.run_pause_timeout,
7 days by default, when unset; at most engine.run_pause_timeout_max): a run
that is not failing then ends FAILED with RUN_PAUSE_TIMEOUT. A pause cannot
be changed: unpause and pause again.

The request records who asked, as cancel does: verified under auth.mode
observe or enforce, asserted otherwise.

--dry-run makes every check and prints the warnings, and sends nothing.

With --wait the command streams the run's events from the moment the
request was checked and decides by the request's own id. Exit codes:
  0  the run applied the request
  1  the request was refused or failed
  4  the run ended first; the request had no effect
  5  --wait-timeout passed before the run applied it
  6  the run became paused by another request, or by its parent, first
Codes 2 and 3 are not used: they mean failed and canceled to run watch.
Without --wait the command exits 0 once the run has recorded the request.
Warnings print to stderr.

Flags:

- `--dry-run` — check the request and print its warnings; send nothing
- `--reason STRING` — why the run is paused, recorded on the pause and its event
- `--timeout DURATION` — how long the pause lasts unless unpaused, in whole seconds (default: the deployment's engine.run_pause_timeout)
- `--wait` — wait until the run applies the request
- `--wait-timeout DURATION` (default `5m0s`) — how long --wait waits

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run plan`

Show which tasks a run would execute, without starting anything

plan answers, for one input, which tasks of an orkflow would run, which
would be skipped and exactly why, and in which dispatch wave each would
start. The engine evaluates every condition with the interpreter's own
evaluator; nothing is started, stored, or recorded.

Plan a registered orkflow by name (--version pins one; the default is the
current one), or a document not yet stored with --file.

A condition that reads an upstream task's output sees an empty output
unless one is supplied with --output TASK=JSON or --outputs-file PATH.

With --file, the document's warnings (validate's) are printed on stderr.

--assert-runs and --assert-skipped make the plan a CI check: a plan that
contradicts them exits 4, distinct from 1 for a plan that could not be
computed. Each takes ONE task per flag: --assert-runs rollback
--assert-runs notify checks two tasks, and --assert-runs rollback,notify
asks about one task named "rollback,notify". A plan proves wiring, never
behaviour, and is not an admission check: pools, holds, and limits are
asked by run submit.

--assume-failed TASK plans the run as if TASK, when it would run, failed
after its retries: its failure handlers are planned, every task that
depends on it and is not a failure handler is unreached, and independent
work is planned as if nothing had failed. Combine with --assert-runs to
check in CI that a handler is wired:

  orkctl run plan deploy --assume-failed deploy --assert-runs rollback --assert-runs notify

Flags:

- `--assert-runs STRINGARRAY` — exit 4 unless this task is planned to run (repeatable)
- `--assert-skipped STRINGARRAY` — exit 4 unless this task is planned to be skipped (repeatable)
- `--assume-failed STRINGARRAY` — plan as if this task, when it would run, failed after its retries (repeatable)
- `-f, --file STRING` — plan an orkflow document that is not stored instead of a stored version
- `-i, --input STRINGARRAY` — run input as key=value (repeatable); values that parse as JSON keep their JSON type
- `--input-json STRING` — run input as a JSON object; merged under --input values
- `-o, --output STRINGARRAY` — assume a task's values.json as TASK=JSON-object (repeatable); wins over --outputs-file
- `--outputs-file STRING` — a JSON object keyed by task id whose values are the assumed values.json objects
- `--version STRING` — orkflow version (default: the current one)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run records`

List what the engine recorded for a run that holds a task identity

records lists, for a run whose results the engine records, each result,
resolution, composed task and outputs on record, and each result the run's
state calls succeeded that has none.

not on record is the alarm: the run says the task succeeded, and no engine
recorded it. recorded, not applied is an answer the run has not taken.

With --not-applied and no run, it finds every answer on record that a run of
the namespace has not taken: of its open runs, and with --include-ended of
those that ended since --since (24 hours ago unless given), at most
--max-runs of them. With --redeliver it tells each open run whose await is
still before its deadline again. Told is not taken: run it again afterwards
to see what the runs took.

It exits non-zero when a row could not be read, and with --not-applied also
when it stopped at --max-runs or a telling was refused or is pending.

Flags:

- `--include-ended` — with --not-applied, read runs that ended since --since too
- `--max-runs INT` (default `200`) — with --not-applied, the most runs it reads
- `--not-applied` — across the namespace, list every answer on record that a run has not taken
- `--redeliver` — with --not-applied, tell each open run whose await is before its deadline again
- `-s, --since STRING` — with --include-ended, the instant ended runs are read from (RFC 3339; default 24 hours ago)
- `-t, --task STRING` — only this task's

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run resolve`

Complete or reject an awaited task of a running run

resolve delivers the outcome of an awaited task from outside its run.

A completion's values become the task's values.json, byte for byte:
--values-file sends the file's bytes verbatim (- reads stdin), and
neither --values nor --values-file means {}. --reject fails the task
with AWAIT_REJECTED and needs a --reason.

The resolution is stored and delivered to the run before this returns;
the run applies it next. Follow the run to see the outcome: a resolution
that loses a race is recorded on the run, never applied twice.

A run that holds a task identity keeps a record of each resolution, and
the first stands. --redeliver tells such a run again of the resolution on
record, without deciding anything, when its delivery was lost.

Flags:

- `--reason STRING` — why the await is rejected (with --reject)
- `--redeliver` — tell the run again of the resolution on record
- `--reject` — reject the await instead of completing it
- `-t, --task STRING` — the awaited task to resolve (required)
- `--values STRING` — the completion's values as one JSON object (default {})
- `--values-file STRING` — read the completion's values from a file, verbatim (- for stdin)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run resume`

Resume a failed run from its failed tasks, or retry it from a task

Resume a failed run: its failed tasks and everything downstream of them run
again, and every other task keeps its result. With --from, the chosen task and
everything downstream of it run again too (retry from here). The run keeps its
id, and its events continue after RUN_RESUMED.

The command first previews the plan. When work that succeeded before would run
again, it asks before going on (--yes answers for a script); a plan that
changed since the preview is never accepted.

Exit codes: 0 resumed (with --wait: succeeded); 1 an error, or a refusal no
resume can fix; 2/3 with --wait: the run failed / was canceled; 4 the resume
was sent and its outcome is not known yet; 5 with --wait: the run ended before
anything ran again; 75 refused for now, try again later; 76 refused, look
again and decide. See docs/RESUME.md.

Flags:

- `--accept-sequence-gap INT64` — go on above this event, the highest one the refusal named, although some of the run's events were never stored (needs run.resume.accept_gap)
- `--acknowledge-unknown-attempts` — go on although earlier attempts on Orkers that are gone may still be running (--yes does not imply it)
- `--dry-run` — show what would run again and what is kept, and change nothing
- `--from STRING` — retry from this task: it and everything downstream of it run again
- `--reason STRING` — why the run is resumed, recorded with it (at most 1 KiB)
- `--wait` — after resuming, watch the run until it ends
- `--yes` — do not ask for confirmation (required when standard input is not a terminal)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run submit`

Submit a run of a registered orkflow

submit starts a run of a registered orkflow.

Each --input value is parsed as JSON when it is valid JSON (so 3, true,
[1,2] and {"a":1} keep their types) and kept as a plain string otherwise.

Flags:

- `--allow-empty-pool` — submit even when the selected pool has no live Orkers
- `--idempotency-key STRING` — dedupe key for repeated submissions, scoped to this namespace
- `-i, --input STRINGARRAY` — run input as key=value (repeatable); values that parse as JSON keep their JSON type
- `--input-json STRING` — run input as a JSON object; merged under --input values
- `--no-cache` — ignore every memo for this run: each cached task runs its container and refreshes its memo
- `--origin-ref STRING` — correlation reference recorded on the run, e.g. a CI job URL or a ticket; at most 256 bytes
- `--version STRING` — orkflow version (default: the current one)
- `-w, --watch` — stream events until the run reaches a terminal state

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run timing`

Show where each task's time went: waiting, running, and each phase

timing splits each task's time into WAIT (scheduling to the start of the
attempt that produced its outcome), RUN (that start to its finish) and
TOTAL, and lists the phases every attempt passed through.

A value that cannot be known — a host that died before reporting, a run
recorded before scheduled time existed, attempt records that were
reclaimed, two clocks that disagree — prints `unavailable`, never 0s. A
dash means the quantity does not apply: the task was never scheduled or
has not finished yet.

Every quantity is the engine's: it derives them from the run snapshot
and the per-attempt records, and this command prints them.

--json prints this command's own timing document (the table's data), not a
response envelope.

Flags:

- `--item INT32` — only this item of the fan-out --task names, with its attempts
- `-t, --task STRING` — only this task, with its phases (a fan-out also lists its items)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run tokens`

List the identity tokens a run's attempts were issued

tokens lists one line a token each mint of the run issued, in the order they
were issued: the task, item and attempt, the identity, its audience and
subject, the token's id and when it expires. No token is ever shown or kept.

Flags:

- `--item INT32` — only this item of the --task fan-out
- `-t, --task STRING` — only this task's

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run unpause`

Unpause a run paused with run pause

unpause lifts a run's own pause, and the pauses of its child runs that it
caused; a child paused on its own stays paused. The run then starts what
it held, in the order it would have with no pause. A run paused because
its parent run is paused is refused (RUN_PAUSE_INHERITED): unpause the
parent.

With --wait the command streams the run's events from the moment the
request was checked and decides by the request's own id. Exit codes:
  0  the run applied the request
  1  the request was refused or failed
  4  the run ended first; the request had no effect
  5  --wait-timeout passed before the run applied it
  6  the run is still paused: its parent run's pause holds it too
Codes 2 and 3 are not used: they mean failed and canceled to run watch.
Without --wait the command exits 0 once the run has recorded the request.
Warnings print to stderr.

Flags:

- `--reason STRING` — why the run is unpaused, recorded on the audit record
- `--wait` — wait until the run applies the request
- `--wait-timeout DURATION` (default `5m0s`) — how long --wait waits

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl run watch`

Stream a run's events until it reaches a terminal state

watch consumes RunService.StreamEvents and prints each event as it arrives,
exiting when the run reaches a terminal state. The exit code reflects the
final status: 0 succeeded, 2 failed, 3 canceled.

A stream that ends as unavailable, as canceled when watch did not cancel
it (a reset connection to the engine), because its connection to the
engine ended, or cleanly while the run is still going (an engine replica
shutting down), is opened again after the last event printed, so no event
is printed twice or skipped; each resume is said on stderr. Any error the
engine itself reports ends the watch with that error. After
6 resumes in a row that deliver no event, watch gives up with the
engine's error.

Numbers the run used without publishing an event are printed as a
STREAM_GAP event naming them, and watch goes on to the run's end. A run
read from its archive ends the watch at such a gap with an error naming
them; --from-sequence past the gap reads on.

The run is addressed inside the namespace this command acts in; a run of
another namespace is not found here.

Flags:

- `--from-sequence INT64` — resume after this event sequence (0 = from the start of the run)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule`

Start runs of an orkflow on a schedule

A schedule starts a run of one orkflow at the times its cron
expressions or interval name, in its time zone. The cluster keeps the
schedule: overlap, catch-up, pause and backfill are its own. OrkStack
keeps only the record of who bound it and their consent.

Every run a schedule starts carries origin schedule:<id>, so
'orkctl run list --filter origin.kind=SCHEDULE --filter origin.id=<id>'
is its audit trail.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule backfill`

Fire once for every time the schedule names in a past window

backfill fires once for every nominal time the schedule's spec names in
[--start, --end], as if that time passed now. Each run's origin reference
is its nominal time. Without --overlap the schedule's own overlap policy
applies. The window is at most 366 days.

Flags:

- `--end STRING` — last nominal time to fire for, RFC3339 (required)
- `--overlap STRING` — override the schedule's overlap policy for this request: skip|buffer-one|buffer-all|cancel-other|allow-all (default: none, the schedule's own policy applies)
- `--start STRING` — first nominal time to fire for, RFC3339 (required)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule create`

Create a schedule that starts one orkflow

create binds a new schedule, named NAME in this namespace, to one orkflow.

--version pins a version; omitting it follows the orkflow's current
pointer, resolved at each fire. --overlap decides what happens when a
fire is due while the previous run still executes; the default is skip.
--paused creates it paused, so 'orkctl schedule get' shows the next fire
times before it ever fires.

When the orkflow asks for an identity, create needs --consent=DIGEST: the
digest of what it asks for, which a create without it hands out.

Flags:

- `--catchup-window STRING` — how late a fire missed while the cluster was down may still be taken (at least 10s)
- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…)
- `--cron STRINGARRAY` — cron expression (5-7 fields, @daily, "@every 15m"); repeatable, fires at the union
- `--description STRING` — operator label for this schedule
- `--end-at STRING` — no fire after this RFC3339 time
- `-i, --input STRINGARRAY` — input value as key=value, submitted at every fire (repeatable)
- `--input-json STRING` — input as one JSON object, submitted at every fire
- `--interval STRING` — fire every DURATION, aligned to the Unix epoch (e.g. 1h, 15m)
- `--jitter STRING` — delay each fire by a random amount up to DURATION
- `--orkflow STRING` — orkflow every fire starts (required)
- `--overlap STRING` — when a fire is due while the previous run still executes: skip|buffer-one|buffer-all|cancel-other|allow-all (default skip)
- `--pause-on-failure` — pause the schedule when a fire fails or is refused
- `--paused` — create the schedule paused
- `--start-at STRING` — no fire before this RFC3339 time
- `--timezone STRING` — IANA time zone the cron expressions are evaluated in (default UTC)
- `--version STRING` — orkflow version to pin (default: the current one at each fire)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule delete`

Delete a schedule

delete removes the schedule from the cluster. Runs it already started
continue; they keep their origin.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule fire`

Fire a schedule once, now

fire starts one fire now, as if its time had come, even while the
schedule is paused. Without --overlap the schedule's own overlap policy
applies. The run is not known when this returns: it appears in
'orkctl schedule get NAME' once prepared.

Flags:

- `--overlap STRING` — override the schedule's overlap policy for this request: skip|buffer-one|buffer-all|cancel-other|allow-all (default: none, the schedule's own policy applies)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule get`

Show one schedule, its next fire times and recent fires

get reads one schedule from the cluster: its spec, state, next fire
times, and recent fires with the run each one started or why it
started none.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule list`

List the schedules of this namespace

list shows the schedules of the namespace this command acts in, each
described on the cluster for this call, narrowed by --filter: a filter on
id, name or orkflow_name is decided before a schedule is described. A row
the cluster could not describe reads 'unavailable', and is kept under a
filter on a field it could not report.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD             OPERATORS       VALUES
  id                = != =a,b       text
  name              = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  orkflow_name      = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  orkflow_version   = != =a,b ~ ^   text; an unreachable row is kept
  description       = != =a,b ~ ^   text; an unreachable row is kept
  paused            =               true false; an unreachable row is kept
  created_at        >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z); an unreachable row is kept
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule pause`

Stop a schedule's fires without deleting anything

pause stops fires until 'orkctl schedule resume'. The reason is kept as
the schedule's note and shown on every read. 'schedule fire' still works
on a paused schedule.

Flags:

- `--reason STRING` — why the schedule is paused (at most 256 bytes)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule resume`

Let a paused schedule fire again

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl schedule update`

Change a schedule's version pin, input, description or spec

update reads the schedule, replaces only the fields whose flags you set,
and writes the whole schedule back. --cron given replaces every cron
expression. --follow-current clears a version pin; --clear-input clears
the input. The orkflow a schedule starts cannot change: delete and
create instead.

An update that changes the version pin or the input makes you the
schedule's binder: the principal its runs are recorded against. --rebind
makes you the binder without changing anything else. A save that binds
needs --consent when the Orkflow asks for an identity: the digest of
what it asks for, which schedule get shows (--consent alone shows it and
asks). A consent changes no binder.

Last writer wins: two concurrent updates are not detected.

Flags:

- `--catchup-window STRING` — how late a fire missed while the cluster was down may still be taken (at least 10s)
- `--clear-input` — clear the input
- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…); with no value, show it and ask
- `--cron STRINGARRAY` — cron expression (5-7 fields, @daily, "@every 15m"); repeatable, fires at the union
- `--description STRING` — replace the description
- `--end-at STRING` — no fire after this RFC3339 time
- `--follow-current` — clear the version pin: follow the current pointer at each fire
- `-i, --input STRINGARRAY` — replace the input with key=value pairs (repeatable)
- `--input-json STRING` — replace the input with one JSON object
- `--interval STRING` — fire every DURATION, aligned to the Unix epoch (e.g. 1h, 15m)
- `--jitter STRING` — delay each fire by a random amount up to DURATION
- `--overlap STRING` — when a fire is due while the previous run still executes: skip|buffer-one|buffer-all|cancel-other|allow-all (default skip)
- `--pause-on-failure` — pause the schedule when a fire fails or is refused (--pause-on-failure=false turns it off)
- `--rebind` — make yourself the schedule's binder, changing nothing else
- `--start-at STRING` — no fire before this RFC3339 time
- `--timezone STRING` — IANA time zone the cron expressions are evaluated in (default UTC)
- `--version STRING` — pin this orkflow version

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl service`

Work with service images (event sources, provider images)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl service test`

Check a service image against the Orker Service Contract

Run a service image through the Orker's own host code, with no deployment.

The image runs as this user's uid (never root), with network none, the
bounded answer filesystem, no swap and no core dumps, and is pinned by
digest first: push it to a registry (`orkctl activity build`), as for
`activity test`. The engine's side is played by an in-process door that
accepts every message.

--publish-exec runs a command that publishes one message to the image's
broker; it is given ORK_SERVICE_ROOT, the container's root as this host
sees it. Without it the message checks are skipped, never passed.

--with-file, --secret and --allow-network give the image what a source
would: its with: settings, its own secrets and a network, so a source
image can be tested against its real broker.

Requires a working container runtime on Linux. Exits non-zero if any check
fails.

Flags:

- `--allow-network` — give the container a network (a provider: each operation one of its own; default: none)
- `--keep` — keep the workspace for inspection (never a secret)
- `--locator STRING` — provider: the secret's source, or the credential's path, to ask for
- `--principal STRING` (default `service-test`) — provider: the subject of the test's token
- `--profile STRING` (default `event-source`) — the service profile the image implements: event-source or provider
- `--publish-exec STRING` — a command that publishes one message to the image's broker (run with ORK_SERVICE_ROOT)
- `--secret STRINGARRAY` — event-source: NAME=FILE, a secret the container reads at /orkstack/input/secrets/NAME (repeatable)
- `--startup DURATION` (default `1m0s`) — how long the image may take to write its first status
- `--token-file STRING` — provider: a token to give the image instead of one signed for the test
- `--with-file STRING` — a YAML file of the image's with: settings

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)

## `orkctl stats`

Summarise a namespace's runs

stats reports how a namespace is doing over a time window: how many runs
are running and how the finished ones ended, the success rate, how long
runs take, which orkflows fail most, and which pools have Orkers.

Every number is about the runs the window CREATED, whenever they end, so
the percentiles are over the same runs the success rate is a rate over.
A run started inside the window and still going is counted as running and
has no duration yet.

Every number is derived when it is asked for, from the same records
`orkctl run list` and `orkctl namespace get` read, so any engine replica
gives the same answer. Nothing here is a stored counter.

--by day or --by hour adds a series: the same window cut into days or
hours on the wall clock of --timezone (default: this machine's zone), each
bucket counting the runs it created. With --by and no --since the window
is the last 7 days (day) or 24 hours (hour), the current one included;
--buckets N asks for the last N instead. The server draws every boundary,
so a day is 23 or 25 hours long when the zone's clocks change in it.

Flags:

- `--buckets INT` — with --by: the last N days or hours, the current one included (default 7 days or 24 hours)
- `--by STRING` — add a series of the window by day or by hour
- `-s, --since STRING` — how far back to look: a duration such as 6h, or an RFC3339 instant (default: the last 24 hours; with --by, the last 7 days or 24 hours)
- `--timezone STRING` — with --by: the IANA time zone whose days or hours the series counts (default: this machine's zone, else UTC)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl stats failures`

Group a namespace's failed runs by what failed and why

failures groups the window's failed runs by fingerprint — which orkflow,
which task failed first, its code and failure category, and on request the
image the final attempt ran, the pool, the Orker and the phase it ended in —
worst first. The runs counted are the same ones `orkctl stats` counts as
failed for the same window.

Image and phase come from attempt records, which are reclaimed on the run's
retention schedule: a group whose evidence is gone says `unavailable`, never
a blank. A window with more failed runs than the server reads at once is
refused rather than answered from a subset; narrow it with --since, --until
or --orkflow.

Flags:

- `--category STRING` — only failures of one category: activity_failed, infrastructure_error, contract_violation, timed_out, cancelled
- `-g, --group-by STRING` — comma-separated dimensions, in column order: orkflow, task, code, category, image, pool, phase, orker (default: orkflow,task,code,category)
- `--limit INT32` — groups to show, worst first (0: the server's default)
- `--orkflow STRING` — only this orkflow's failed runs
- `-s, --since STRING` — how far back to look: a duration such as 6h, or an RFC3339 instant (default: the last 24 hours)
- `--until STRING` — the window's exclusive end, an RFC3339 instant (default: now); a duration --since is measured back from it

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl stats flakes`

Show which tasks needed more than one attempt, across a namespace's runs

flakes groups the window's dispatched tasks — of every finished run, succeeded,
failed or canceled — and reports how often each needed more than one attempt,
flakiest first. A task that failed twice and passed on the third attempt makes
a SUCCEEDED run: invisible to `orkctl stats` and `orkctl stats failures`, and
counted here. The runs counted are the ones `orkctl stats` counts as finished
for the same window.

The numbers come from the per-attempt records the Orker writes, which are
reclaimed on the run's retention schedule. A run whose records are gone is
EXCLUDED from every rate and counted, never treated as clean; a task with no
record anywhere in the window reads `unavailable`, never 0%. A window with more
finished runs than the server reads at once is refused rather than answered
from a subset; narrow it with --since, --until or --orkflow.

Flags:

- `-g, --group-by STRING` — comma-separated dimensions, in column order: orkflow, task, image, pool, phase, orker (default: task; orkflow is always a column)
- `--limit INT32` — groups to show, flakiest first (0: the server's default)
- `--orkflow STRING` — only this orkflow's runs
- `-s, --since STRING` — how far back to look: a duration such as 168h, or an RFC3339 instant (default: the last 24 hours)
- `--until STRING` — the window's exclusive end, an RFC3339 instant (default: now); a duration --since is measured back from it

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl stats usage`

Show how much cpu and memory a namespace RESERVED over a window

usage reports a namespace's reserved consumption over a window, from the
per-attempt records the Orker writes: task-seconds (how long Orkers held
its attempts), and cpu-seconds and GiB-seconds — each attempt's reserved
cpu and memory multiplied by that time. They are RESERVATIONS, not measured
utilization. The runs counted are the window's finished runs, the ones
`orkctl stats` counts as finished; a run still in flight is counted when it
finishes.

Records reclaimed on the run's retention schedule are reported as missing
evidence with a coverage boundary, never folded into a smaller number.
A window with more finished runs than the server reads at once is refused
rather than answered from a subset.

With a budget, `--since <its period>` asks the question the admission gate
asks, and prints the budget's share. --group-by namespace reports every
namespace side by side, one call each.

Flags:

- `-g, --group-by STRING` — comma-separated dimensions, in column order: orkflow, task, pool; or namespace alone, which reports every namespace (default: the namespace total)
- `-s, --since STRING` — how far back to look: a duration such as 720h, or an RFC3339 instant (default: the last 24 hours)
- `--until STRING` — the window's exclusive end, an RFC3339 instant (default: now); a duration --since is measured back from it

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl task`

Run one task of an orkflow on this machine

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl task run`

Run one task locally, against a run's recorded bytes or local files

run executes ONE task of an orkflow on this machine, through the same dispatcher,
renderer and workspace an Orker uses, and prints the rendered config.json before
the container starts.

With --from-run RUN, the task's upstream values and artifacts are the run's
committed bytes, read through the engine's integrity-checked artifact reads, and
its task.json carries the run's context (what started the run and when). With
--file, an edited document that is not stored is validated by the engine and run instead
of the stored definition. --output and --artifact supply an upstream task's
values.json and output files from local files. With --file alone, task.json says
the run context is unavailable; --context FILE gives it the context of the run
FILE holds, the JSON `orkctl run get RUN -j` prints, edited or not.

A failure handler (join: any_failed or all_done) is told how its needs ended:
with --from-run, as the run recorded it; --need TASK=STATUS overrides one direct
need ("what would this handler do had smoke failed?"), and without --from-run
every direct need must be named. A failed need's files come from the run or
from --artifact TASK/NAME=PATH.

Nothing is written to the deployment: no run, no commit, no attempt record, no
log. A local run is a new logical activity with its own run id and idempotency
key, and any external side effect it performs is real. Every secret the task
declares must be supplied with --secret or skipped with --omit-secret.

Each run labels its container ork.orker=orkctl-task-run-<hex>, from its own local
run id, and holds a lock file for that identity in its work directory
(ORK_ORKER_WORKDIR, else ~/.orkstack/task-run, else the temporary directory) while
it lives. A run that removed its container deletes the file. A second interrupt
abandons the container instead; the next task run on the same host, work
directory and container engine removes it, and any container a killed run left,
but never one of a run that is still alive. --render-only removes none.

Exit status: 0 succeeded (or rendered), 2 the task failed, 3 interrupted, 1 the
command could not run the task.

Flags:

- `--artifact STRINGARRAY` — supply one output artifact of an upstream task as TASK/NAME=PATH (repeatable)
- `--context STRING` — with --file and no --from-run, give the task the run context of the run this file holds, as orkctl run get RUN -j prints it
- `--credential STRINGARRAY` — supply a declared credential's files as NAME=dir:PATH (repeatable)
- `-f, --file STRING` — run this orkflow document, not stored, instead of the stored definition
- `--from-run STRING` — replay against this run's recorded upstream bytes
- `--identity STRINGARRAY` — supply a declared identity's token as NAME=file:PATH, read again at each refresh (repeatable)
- `-i, --input STRINGARRAY` — run input as key=value (repeatable); with --from-run, overrides the run's input
- `--input-json STRING` — run input as a JSON object; merged under --input values
- `--item INT32` — run this item of a fan-out task (required for one)
- `--keep` — keep the work directory and print its path
- `--need STRINGARRAY` — a failure handler's direct need and how it ended, TASK=succeeded|failed|skipped|canceled (repeatable); with --from-run it overrides the recorded outcome, without it every direct need must be named
- `--omit-credential STRINGARRAY` — run without this declared credential (repeatable)
- `--omit-identity STRINGARRAY` — run without this declared identity (repeatable)
- `--omit-secret STRINGARRAY` — run without this declared secret (repeatable)
- `-o, --output STRINGARRAY` — supply an upstream task's values.json as TASK=JSON-object (repeatable); wins over --outputs-file
- `--outputs-file STRING` — a JSON object keyed by task id whose values are the supplied values.json objects
- `--render-only` — stop once the input tree is sealed; start no container
- `--secret STRINGARRAY` — supply a declared secret as NAME=file:PATH or NAME=env:VAR (repeatable)
- `--shared STRING` — seed a pinned task's /orkstack/shared from this directory
- `-t, --task STRING` — the task to run (required)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl trigger`

Create and inspect inbound run starters

A trigger lets an external caller start a run over plain HTTP:
POST /v1/triggers/<id> with the trigger's bearer token.

It is the mirror image of a webhook. A webhook is outbound and
deployment-wide unless scoped; a trigger is inbound and bound to one
orkflow in one namespace. The orkflow a trigger starts comes from the
stored trigger and never from the request, so a token cannot be
redirected.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl trigger create`

Create a trigger that starts one orkflow

create binds a new trigger to one orkflow in this namespace and prints
its bearer token once.

--version pins the trigger to that version forever; omitting it follows
the orkflow's current pointer, resolved at each invoke.

The token is shown here and never again: a listing cannot disclose it,
because only a salted digest of it is stored. Rotating a token is
delete then create.

--name gives the trigger a handle, unique in the namespace, by which an
automation document addresses it (docs/AUTOMATION.md).

When the orkflow asks for an identity, create needs --consent=DIGEST: the
digest of what it asks for, which a create without it hands out.

Flags:

- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…)
- `--description STRING` — operator label for this trigger
- `--name STRING` — handle an automation document addresses this trigger by (a name, unique in the namespace)
- `--orkflow STRING` — orkflow this trigger starts (required)
- `--version STRING` — orkflow version to pin (default: the current one at invoke time)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl trigger delete`

Remove a trigger

delete removes a trigger of the namespace this command acts in. A
trigger of another namespace is not found here.

Its token authenticates nothing afterwards: a later invoke of that id
is 404 on every replica.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl trigger list`

List the triggers of this namespace

list shows the triggers of the namespace this command acts in, narrowed by
--filter: --filter orkflow_name=NAME lists one orkflow's triggers.

A listing never contains a bearer token: the plaintext exists only in
the output of `trigger create`.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD             OPERATORS       VALUES
  id                = != =a,b       text
  name              = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  orkflow_name      = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  orkflow_version   = != =a,b ~ ^   text
  description       = != =a,b ~ ^   text
  created_at        >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl trigger update`

Rename, re-pin or relabel a trigger in place, keeping its token

update changes a trigger's name, pinned version and description in place.
Its id, URL, orkflow and bearer token never change: an update never
re-issues a token, so the caller holding it keeps working.

Only the flags given change anything: --name "" makes the trigger
unnamed, --follow-current clears the pin, --description "" clears the
label. A trigger's orkflow cannot change: that is delete then create.

Naming an unnamed trigger is how a hand-made one is brought under an
automation document (orkctl automation export) without re-issuing its token.

A new version pin makes you the trigger's binder: the principal its
runs are recorded against. --rebind makes you the binder without
changing anything else. A save that binds needs --consent when the
orkflow asks for an identity (--consent alone shows it and asks); a
consent changes no binder.

Flags:

- `--consent STRING` — consent to what the Orkflow asks for, by the digest you were shown (c1:…); with no value, show it and ask
- `--description STRING` — new operator label ("" clears it)
- `--follow-current` — clear the pin: follow the orkflow's current pointer at each invoke
- `--name STRING` — new handle ("" makes the trigger unnamed)
- `--rebind` — make yourself the trigger's binder, changing nothing else
- `--version STRING` — orkflow version to pin

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl version`

Print the orkctl version

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook`

Create and inspect run-event callbacks

A webhook receives a signed POST when a run or one of its tasks changes
state.

The run's lifecycle, what omitting --event means:
  RUN_STARTED, RUN_SUCCEEDED, RUN_FAILED, RUN_CANCELED, RUN_RESUMED
Run events opt-in by name:
  RUN_QUEUED, RUN_PAUSED, RUN_UNPAUSED, RUN_RESULTS_KEPT
Task events, opt-in by name:
  TASK_QUEUED, TASK_SCHEDULED, TASK_STARTED, TASK_AWAITING, TASK_RESOLVED,
  TASK_SLEEPING, TASK_SUCCEEDED, TASK_FAILED

Task events are best-effort hints with a short retry budget: a
subscriber that must not miss one reconciles with GetRun.

A subscription is deployment-wide unless it names a scope: a namespace
(-n), an orkflow (--orkflow) and a task (--task), each an exact match. An
orkflow is the run's own namespace's: another namespace's shared orkflow of
that name is never one.

What each delivery did is recorded; `deliveries` lists the records, `delivery`
shows one, `redeliver` sends one again by hand.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook create`

Create a webhook: a callback URL for run events

Create a webhook that calls a URL. Repeat --event to select transitions;
omitting it subscribes to a run's start, its endings and RUN_RESUMED. Every
other event is opt-in; task events are best-effort hints: reconcile with
GetRun if one must not be missed.

Scope defaults to every namespace; only an explicit -n narrows it.
ORK_NAMESPACE and the saved default do not apply here. --orkflow (the
run's own namespace's, never another's shared one) and --task narrow
further; each is an exact match, empty means every, and
--task needs at least one TASK_* event.

--name gives the subscription a handle, unique in its namespace scope,
by which an automation document addresses it; it needs an explicit -n.

A run whose data is encrypted is sent to this URL, in plaintext, only with
--acknowledge-plaintext-runs: without it no delivery is made of such a
run. The acknowledgment is for this URL and scope.

The signing secret is printed once, here. Deliveries carry it as
an HMAC-SHA256 of the request body in the X-Ork-Signature header.

Flags:

- `--acknowledge-plaintext-runs` — send runs whose data is encrypted to this URL, in plaintext (without it none is sent)
- `--event STRINGARRAY` — event to subscribe to (repeatable): RUN_QUEUED | RUN_STARTED | TASK_QUEUED | TASK_SCHEDULED | TASK_STARTED | TASK_AWAITING | TASK_RESOLVED | TASK_SLEEPING | TASK_SUCCEEDED | TASK_FAILED | RUN_PAUSED | RUN_UNPAUSED | RUN_SUCCEEDED | RUN_FAILED | RUN_CANCELED | RUN_RESUMED | RUN_RESULTS_KEPT
- `--name STRING` — handle an automation document addresses this subscription by (needs -n)
- `--orkflow STRING` — narrow to runs of this orkflow of the run's own namespace (exact name; empty means every orkflow)
- `--secret STRING` — signing secret to use instead of a generated one
- `-t, --task STRING` — narrow task events to this task (exact id; needs a TASK_* --event)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook delete`

Delete a webhook

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook deliveries`

List what each webhook delivery did, newest first

List delivery records: one immutable record per settled delivery — every
attempt, its status and error, the signature sent and the SHA-256 of the
exact body bytes (the body itself is not stored). Records are read from the
shared store, so any replica answers. Nothing is queued: a record is a log.

Every namespace is listed unless a namespace filter narrows it; -n is refused
here, and ORK_NAMESPACE and the namespace saved by 'orkctl namespace use' are
ignored. Every filter is decided from a record's key, so a body is read only
for a record that is listed.

The window is created_at: --filter 'created_at<T' ends it (default now) and
--filter 'created_at>=T' starts it, both RFC 3339 instants with a zone. With
no start, one run_id= filter starts the window at that run's start; otherwise
it is the seven days before its end. A window with more keys than the engine
will scan for one page is refused — narrow it.

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD        OPERATORS       VALUES
  created_at   >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
  namespace    = != =a,b ~ ^   a namespace (names joined by '.', as team_a.prod; each a-z, 0-9, _ and starting with a letter; at most 200 bytes) or empty
  run_id       = != =a,b       text
  webhook_id   = != =a,b       text
  event        = != =a,b       RUN_QUEUED RUN_STARTED RUN_SUCCEEDED RUN_FAILED RUN_CANCELED TASK_QUEUED TASK_SCHEDULED TASK_STARTED TASK_AWAITING TASK_RESOLVED TASK_SLEEPING TASK_SUCCEEDED TASK_FAILED RUN_PAUSED RUN_UNPAUSED RUN_RESUMED RUN_RESULTS_KEPT
  delivered    =               true false
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)
- `--limit INT32` — records per page (0 = server default, 50; at most 200)
- `--page-token STRING` — page token from a previous listing with the same filters

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook delivery`

Show one delivery record: every attempt, the signature and the body digest

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook list`

List webhooks

list shows the deployment's webhook subscriptions, narrowed by --filter
(--filter namespace= keeps the deployment-wide ones).

Filters (--filter FIELD OP VALUE, repeatable; every filter must hold):
  FIELD          OPERATORS       VALUES
  id             = != =a,b       text
  name           = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  url            = != =a,b ~ ^   text
  namespace      = != =a,b ~ ^   a namespace (names joined by '.', as team_a.prod; each a-z, 0-9, _ and starting with a letter; at most 200 bytes) or empty
  orkflow_name   = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  task_id        = != =a,b ~ ^   a name (a-z, 0-9, _; starts with a letter; no dot; at most 200 bytes) or empty
  created_at     >= <            RFC 3339 instant with a zone (2026-10-09T00:00:00Z)
Operators: = equals, != not equals, =a,b in, ~ contains, ^ prefix, >= at or after, < before.
A label is labels.KEY. \ escapes the next character; a comma inside a value is \,.

Flags:

- `-F, --filter STRINGARRAY` — keep only rows where FIELD OP VALUE holds (repeatable; every filter must hold; --filter help lists the fields)

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook redeliver`

POST one delivery again, once, now — and record it as a new delivery

Redeliver POSTs the delivery's event to its subscription once, now,
synchronously, signed with the subscription's CURRENT secret and embedding
the run as it reads today; the transition's own fields and timestamp are the
original's, and X-Ork-Redelivery-Of names the delivery it repeats.
Nothing is queued and nothing retries: you are the retry policy.

The outcome is recorded as a new delivery. The command exits 1 when the
receiver did not accept it (after printing it, --json included).

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl webhook update`

Rename, re-point or re-scope a webhook in place, keeping its secret

update changes a subscription's name, URL, events and scope in place. Its
id and signing secret never change, so a receiver keeps verifying and the
subscription's delivery history stays continuous.

Only the flags given change anything: --event replaces the event list,
--clear-events empties it (the run's lifecycle), an explicit -n sets the
namespace scope and --deployment-wide clears it, --orkflow "" and
--task "" clear those, --name "" makes the subscription unnamed. A
name needs a namespace scope. Rotating a secret is delete then create.

--acknowledge-plaintext-runs (or =false to withdraw it) says whether runs
whose data is encrypted are sent to the subscription in plaintext. It is
given for one URL and one scope: moving a subscription that has it to
another URL or scope must say it again, or the update is refused.

Flags:

- `--acknowledge-plaintext-runs` — send runs whose data is encrypted, in plaintext (=false withdraws it)
- `--clear-events` — empty the event list: the run's lifecycle
- `--deployment-wide` — clear the namespace scope
- `--event STRINGARRAY` — replace the event list (repeatable): RUN_QUEUED | RUN_STARTED | TASK_QUEUED | TASK_SCHEDULED | TASK_STARTED | TASK_AWAITING | TASK_RESOLVED | TASK_SLEEPING | TASK_SUCCEEDED | TASK_FAILED | RUN_PAUSED | RUN_UNPAUSED | RUN_SUCCEEDED | RUN_FAILED | RUN_CANCELED | RUN_RESUMED | RUN_RESULTS_KEPT
- `--name STRING` — new handle ("" makes the subscription unnamed; needs a namespace scope)
- `--orkflow STRING` — narrow to runs of this orkflow of the run's own namespace ("" clears it)
- `-t, --task STRING` — narrow task events to this task ("" clears it)
- `--url STRING` — new callback URL

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

## `orkctl whoami`

Show who the engine verified this caller as, and what it may do

whoami asks the engine which principal it verified this caller as, how, and
what that principal holds: each binding that matched it, with only the subject
that matched, and its permissions by scope. It needs no permission, and an
engine in asserted mode verifies nobody.

Inherited flags:

- `--break-glass-reason STRING` — why a break-glass key is used, sent with each request (required with --service-account break-glass; env ORK_BREAK_GLASS_REASON)
- `--ca-file STRING` — PEM roots to trust for an https server, in place of the system's (env ORK_CA_FILE)
- `--client-cert STRING` — a PEM client certificate to present to an https server (with --client-key)
- `--client-key STRING` — the PEM private key of --client-cert
- `-j, --json` — emit machine-readable JSON instead of human tables
- `-n, --namespace STRING` — namespace to act in (env ORK_NAMESPACE, then the one saved by 'orkctl namespace use'; default "default")
- `--server STRING` (default `http://localhost:8080`) — OrkStack engine base URL (env ORK_SERVER, then the config file's server)
- `--service-account STRING` — sign each request as this service account (with --service-account-key; env ORK_SERVICE_ACCOUNT)
- `--service-account-key STRING` — the PEM private key --service-account signs with (env ORK_SERVICE_ACCOUNT_KEY)
- `--timeout DURATION` (default `30s`) — timeout for each API request (0 disables it)
- `--token-file STRING` — a file holding the bearer token to present, read at every request (env ORK_TOKEN_FILE)

