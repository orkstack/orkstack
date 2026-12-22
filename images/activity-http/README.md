# activity-http

Performs one HTTP request and reports the response as data. A reference
implementation of the OCI Activity Contract: `curl` makes the request, `trurl`
handles URL parsing and origin checks, `jq` writes the result, and there is no
OrkStack SDK.

"No SDK" means no library that knows about OrkStack, not no packages: this
image installs `curl`, `trurl` and `jq` to do its work and links against
nothing that schedules it, reports progress or hands back results — exactly
what a third-party image built on `curl` would do.

```yaml
- id: notify
  uses: http
  with:
    op: post
    url: https://example.test/hooks/deploy
    body:
      status: ok
```

## Configuration

Read from `/orkstack/input/config.json`. Every key is optional except `url`.

| Key | Type | Meaning |
|---|---|---|
| `op` | string | `get` (default), `post`, `put`, `patch`, `delete`, `head` |
| `url` | string | **Required.** An absolute `http://` or `https://` URL: at most 8192 bytes, with no whitespace or control characters |
| `headers` | object | Request headers, one per header name. Values must be non-blank strings with no CR, LF or NUL; names must be HTTP tokens; `Host`, `Content-Length`, `Transfer-Encoding` and `Connection` are refused |
| `body` | string, mapping or list | A string is sent verbatim; a mapping or a list is sent as compact JSON, with `Content-Type: application/json` unless `headers` or `secret_headers` sets one |
| `timeout_seconds` | number | The whole request or redirect chain's limit in seconds; must be greater than 0 |
| `capture_body_as` | string | Save the response body as this output artifact, and the final response headers as `<name>.headers`. Values then hold only `status`, `duration_ms` and `size_bytes` |
| `bearer_token_secret` | string | Name of a `secrets:` entry; sends `Authorization: Bearer <bytes>` |
| `secret_headers` | object | Header name → name of a `secrets:` entry; sends `Name: <bytes>` |
| `fail_on_error` | boolean | A final status outside 200–299 fails the task; cannot be set with `expect_status` |
| `expect_status` | array | Distinct final status codes from 100 to 599 that count as success; cannot be set with `fail_on_error` |
| `query` | object | Query parameters appended to `url`, `@uri`-encoded in key order; a list repeats the key |
| `follow_redirects` | boolean | Follow redirects up to 10 hops, same origin for a task that writes headers, sends another method or has a body |
| `ca_file` | string | A PEM bundle in the workspace that replaces the trust store for this task |
| `credential_origins` | array | Origins a task that writes headers of its own may target |

`op` is the portable spelling of the HTTP method; the two are the same thing.

## Authentication

Headers can be written four ways:

- plain `headers`, whose values are in the Orkflow definition, the start
  payload and the run's history; `Authorization`, `Proxy-Authorization` and
  `Cookie` are accepted there but a literal credential in a definition is
  visible to everyone who can read it;
- `bearer_token_secret`, naming a `secrets:` entry whose bytes are sent as
  `Authorization: Bearer <bytes>`;
- `secret_headers`, mapping each header name to a `secrets:` entry whose bytes
  are sent as `Name: <bytes>`;
- `headers` with a value rendered from an input or another task, which is still
  a plain header once rendered.

Secret entries are regular files at `/orkstack/input/secrets/<name>`, mounted
by the task's `secrets:`. A secret name matches `^[A-Za-z0-9._-]{1,128}$` and
is not `.` or `..`. Every `with:` key and secret file is checked before any
request: a missing, empty or blank (spaces and tabs only) secret is refused; a
secret over 8 KiB is refused and never truncated; NUL, CR or LF inside is
refused; one trailing LF or CRLF is dropped, and two trailing line endings are
refused. A secret file's bytes never enter a shell variable or any argument.

All request headers — plain, secret and the bearer's — are written into one
file under `/tmp`, the container's tmpfs: `/tmp/activity-http/headers`, mode
0600 created under `umask 077`. `curl` reads it with `--header @<file>`, so no
header value is on curl's argument list. The file is removed on exit, and the
tmpfs goes away with the container on SIGKILL. Outputs keep `umask 022`.

Header names are RFC 9110 tokens and compared case-insensitively. A name set
by two of `headers`, `secret_headers` and `bearer_token_secret`'s implied
`Authorization` is refused, naming both keys. The established JSON
`Content-Type: application/json` default is added as a fixed curl argument only
when neither map sets a content type.

`credential_origins` pins where a task that writes headers of its own (plain
`headers`, `secret_headers` or `bearer_token_secret`) may send them. Every
entry and `url` are reduced by trurl to the tuple scheme, puny-coded host
(lower-cased), port and zone id, with default ports filled in; `url` must match
one entry exactly. An entry trurl rejects, or one carrying a path other than
`/`, a query, a fragment or userinfo, is refused. With `credential_origins`,
`bearer_token_secret` or `secret_headers`, a `url` carrying userinfo is
refused.

Task identity tokens are not sent as a bearer by this image today; only mounted
secret files are.

## Failing on a status

By default any received response is success, whatever its status: the code is
in `status`. With `fail_on_error: true`, a final status outside 200–299 exits 1;
with `expect_status: [404, 410]`, the final status must be one of the listed
codes. The two keys are mutually exclusive.

A rejected final status writes no `values.json` and no captured artifacts. It
prints one fixed, parseable line on stderr and nothing else:

```text
activity-http: status=503 expected=2xx method=GET url=https://h:443/…
```

For `expect_status`, `expected=` is the comma-separated list, such as
`expected=404,410`. The URL is redacted to its origin — scheme, host and port,
then `/…`; its path, query, fragment and userinfo are never printed. An
unparseable URL prints `<unparseable url>`.

The exit status is 1, so this is an ordinary `ActivityFailed`: `retry:` applies
to a rejected 4xx as well as a 5xx, because exit codes carry no retry category.
Bound the retry attempts or list the status in `expect_status`. `Retry-After`
is not honoured; retry spacing belongs to Temporal. Because no values are
written, a failure handler cannot branch on the rejected status. When you need
the body of a non-2xx response, use `capture_body_as` without `fail_on_error`
and read the artifact.

## Query

`query` is an object of parameter name → value, appended to `url` in the key
order of `config.json`. Both names and values are encoded with jq's `@uri`
(percent-encoding UTF-8, spaces as `%20`; for example `é` is `%C3%A9`). A string
is sent as written before encoding, a boolean as `true` or `false`, and a number
only when its jq `tostring` is a decimal integer matching `^-?[0-9]+$`: `1e2`
is rendered `1E+2` and refused. A non-empty list repeats the key once per
element, in order.

An empty key, `null`, an object or a nested or empty list is refused. A `url`
with a `?` gets `&` before the appended parameters; one with a `#` fragment is
refused when `query` is set. Existing query parameters are left as written.

## Redirects

`follow_redirects: true` follows redirects up to 10 hops. There are two paths,
chosen by what the task sends:

- **A GET or HEAD with no body and no header of its own** uses curl's own
  `--follow --max-redirs 10`, with `--proto-redir =http,https` (`=https` when
  `url` is `https`). No method can change there, and nothing of the task's own
  crosses origins.
- **Any other task** — it writes any header of its own (plain `headers`,
  `secret_headers` or `bearer_token_secret`), sends a method other than GET or
  HEAD, or has a body — uses a hop loop. Each hop is one supervised `curl
  --globoff --url`, with the task's headers from the header file. A redirect
  target is normalised by trurl from curl's own resolved URL; any parse error,
  empty result, or change of origin (scheme, puny-coded host, port or IPv6 zone
  id) fails the attempt, for every task in the loop. A cross-origin redirect
  message names only the redacted target origin. All task headers stay on every
  same-origin hop.

The method rules in the loop:

- `303` becomes `GET` with the body dropped; `HEAD` stays `HEAD`.
- `301` and `302` are followed for `GET` or `HEAD`. Any other method, or a
  `GET` with a body, fails with: `a 301/302 on <method> is not followed: curl
  would resend it as GET without its body; use 307/308 or follow_redirects:
  false`.
- Every other 3xx with a `Location` (`300`, `304`, `305`, `306`, `307`, `308`)
  keeps the method and body, as curl does.

This is why a bodyless GET or HEAD is the only task curl's own `--follow` may
handle: under `--follow`, curl turns a request with a body into a bound-less
GET on 301/302/303, a bodyless non-GET/HEAD changes method only on 303, and
307/308 keep both (PATCH and DELETE alike).

Both paths agree on the response:

- Every 3xx carrying a `Location` is followed (including `300`, `304`, `305` and
  `306`); a final `301`, `302`, `303`, `307` or `308` with no usable `Location`
  fails `redirect <code> without a usable Location`.
- Another 3xx with no `Location`, such as a `304` to a conditional GET or a
  `300`, is an ordinary response, judged only by `fail_on_error` or
  `expect_status`.
- More than 10 hops fails, naming the hop number and the redacted origin; curl
  exit 47 is reported by the same hop-limit message.
- `timeout_seconds` bounds the whole chain. In the hop loop the deadline comes
  from `/proc/uptime`, each hop's remaining time is computed with fractions, and
  when nothing remains the script fails `redirect chain exceeded timeout_seconds`
  before starting a hop; `--max-time` is never passed as 0 or less.
- `duration_ms` in the hop loop is the sum of the hops' `time_total`; curl's
  own time already includes the redirects it follows.

A `Location` with userinfo is the server's own string, never the task's
credential. On the curl `--follow` path curl may send an `Authorization: Basic`
derived from that URL; in the hop loop curl's resolved redirect URL has its
userinfo stripped, so the loop sends no Basic credential from it.

Only the final response's header block is reported: it starts at the last line
matching `^HTTP/` and ends at the first blank line after it. Interim `1xx`
blocks, earlier hops and trailers are dropped; trailers are not reported.

## Trust

`ca_file` names a PEM bundle in the workspace. A relative path resolves under
`/orkstack/input`; a `..` component is refused, and the path must stay inside
`/orkstack` as in the `git` image. The bundle **replaces** curl's trust store:
curl receives `--cacert <file> --capath /var/empty`, so only the given CAs are
trusted. When `ca_file` is set, `CURL_CA_BUNDLE`, `SSL_CERT_FILE` and
`SSL_CERT_DIR` from the task's environment are unset; the explicit flags win
anyway. There is no insecure or skip-verification key.

Every curl call begins with `--disable`, so a `.curlrc` reached through
`CURL_HOME` or `HOME` can add neither `insecure` nor `location-trusted` nor any
other option. Every call carries `--proto =http,https`, `--globoff` and `--url`,
so the URL is always data: `url` must start `http://` or `https://`, a URL with
`-` cannot become an option, and `[]` or `{}` are sent literally by curl.

Header names `Host`, `Content-Length`, `Transfer-Encoding` and `Connection` are
refused, as are invalid HTTP token names and header values containing CR, LF or
NUL. A task that writes headers of its own and sets `SSLKEYLOGFILE` is refused:
that file would let its TLS traffic be decrypted.

Proxy variables from the task's `env:` (`HTTPS_PROXY`, `http_proxy`,
`ALL_PROXY`, and curl's others) remain honoured. A plain-http proxy, or any
proxy for an `http://` URL, sees the request headers, including credentials.

## Masking and echoes

The image itself prints no secret: not the header file's bytes, not their
lengths or values, and never a header value or secret. Its messages print
only a request URL's origin — scheme, host, port and `/…`, such as
`https://h:443/…` — never its path, query, fragment or userinfo; an
unparseable URL prints `<unparseable url>`. Task logs, hop lines and failure
lines therefore leave a capability in a URL path or query out of the task's
output, while the origin still names the endpoint.
The Orker's log masker (`SECURITY_MODEL.md`, "Masking and its
limits"; OCI Activity Contract §3.6 and §9.4) is the backstop for what an
endpoint echoes into stdout or stderr. A secret shorter than 8 bytes is neither
masked nor checked in values; the task's log says so.

An endpoint that echoes one of the task's own secrets into `values.json` fails
the attempt `VALUES_CONTAIN_SECRET`, which is not retried, while
`orker.values.refuse_secrets` is on (the default). The remedies are `op: head`
(if only headers matter), `capture_body_as`, or not putting the endpoint's
echo in values. With `capture_body_as`, the echoed secret sits in the body or
`.headers` artifact instead: run readers and downstream tasks can read it,
which contract §9.4 allows because a task may hand on its own secret by
artifact. Values stay free of it because with `capture_body_as` they hold only
`status`, `duration_ms` and `size_bytes`.

Credentials a server mints — an OAuth `access_token` in a response body, a
token in a response header such as `X-Subject-Token`, or a presigned
`Location` that was not followed — are not declared secrets. Without
`capture_body_as` they land in `values.json` and therefore in history and the
archive; everyone who can read the run can see them. With `capture_body_as`,
both the response body and the final header block go to artifacts, never to
values: neither is scanned, and neither is copied into history.

## Templated URLs

A `url` rendered from run input or from another task decides where a secret is
sent. `credential_origins` pins the allowed destinations for a task that writes
headers of its own; use it whenever a URL is not a constant you control.

## Body and JSON

Write a JSON body as a YAML mapping (or list) under `body:`. Each string leaf
is a template the Orker renders before this image runs, and the image
serializes the result, so a quote, a backslash or a newline in a value stays
inside its string: escaping is correct by construction. JSON built by splicing
a value into a string (`body: '{"message": "{{ .inputs.message }}"}'`) is not —
a quote in the value breaks the document. A string `body` is sent byte for
byte, with no newline added.

`json` in `values.json` is decided by parsing, not truthiness. It is present
only when `capture_body_as` is not set, the body is at most 1 MiB, and it is
exactly one valid JSON value. The value is whatever the body was — `false`,
`null` and `0` included. A JSON-lines (NDJSON) body or any multi-document body
has no `json`. The parsed reading has two jq behaviours to know: invalid UTF-8
inside a JSON string becomes U+FFFD, and a duplicated object key keeps its last
value. The body artifact always keeps the exact response bytes.

## Response body limit

The response body is written to the attempt's scratch spool as it arrives and
is capped at `limits.artifactMaxBytes` from `/orkstack/input/task.json` — the
Orker's per-artifact limit (5 GiB by default, set by
`engine.limits.artifact_max_bytes`). A body exactly at the limit is accepted.
One byte over, including on a chunked or close-delimited response with no
`Content-Length`, stops the transfer when seen, writes no values or artifacts,
and exits 1 with one fixed line:

```text
activity-http: response body exceeds 4096 bytes (limits.artifactMaxBytes) method=GET url=https://h:443/…
```

When the server declares a larger `Content-Length`, curl refuses the response
before its body and the same line adds `as declared by Content-Length` before
`method=`. If the scratch spool itself cannot be opened, read or written —
including its writer end and overflow marker — the task exits 1, writes no
values or artifacts, and prints one redacted line naming the spool step:

```text
activity-http: response spool failed: copying the response body into the spool failed method=GET url=https://h:443/…
```

The URL is redacted to its origin as in "Failing on a status". The cap applies
whether or not `capture_body_as` is set; `op: head` has no response body.
`timeout_seconds` bounds the request independently. Lower
`engine.limits.artifact_max_bytes` to tighten the cap for every task.

## Output

Without `capture_body_as`, `/orkstack/output/values.json` holds:

```json
{
  "status": 200,
  "headers": {"content-type": "application/json", "content-length": "18"},
  "duration_ms": 42.318,
  "size_bytes": 18,
  "json": {"ok": true}
}
```

| Key | Presence | Meaning |
|---|---|---|
| `status` | always | Final HTTP status code |
| `headers` | without `capture_body_as` | Final response headers. A repeated header keeps its last value; `Set-Cookie` and `Set-Cookie2` (any case) are omitted |
| `duration_ms` | always | Wall-clock time of the request, in milliseconds, summed across redirect hops |
| `size_bytes` | always | Final response body size in bytes |
| `json` | conditional | The parsed body, present only when `capture_body_as` is unset, the body is ≤ 1 MiB and is one valid JSON value. Absence means "not JSON, multiple values, too large, or captured" — never "empty" |

Response headers are read from the final response block only. A header line
matches `^([^:]+):[ \t]*(.*)$`, so `Name:value` without a space and empty-valued
headers are kept; the regex runs only on lines after the status line, so a
colon in the reason phrase is never a header. Repeated names keep their last
value. A header seen only on an earlier redirect hop or on an interim `1xx`
response is not reported, and neither are trailers.

When `capture_body_as` is set, `values.json` keeps only `status`, `duration_ms`
and `size_bytes`, and two artifacts are written:

- `<name>`: the raw response body;
- `<name>.headers`: the final response header block, one `Name: value` line per
  header, including `Set-Cookie`, with the values exactly as received.

`<name>` must be a plain file name: no `/`, no `..`, not `.` or `..`, and the
`.headers` suffix must fit within the 128-byte artifact name limit. It is
refused with `op: head`, which would only write an empty body file. Both
artifacts are written to `/orkstack/output/artifacts/` in mode 0644; neither is
scanned or copied into history.

## Validation at run time

The image's interface label describes key types, but it cannot express ranges,
mutual exclusion or element types. Those checks therefore run at run time
before any request, exit 1 (an `ActivityFailed`, retried under `retry:`), write
no values or artifacts, and name the `with:` key without echoing its value.
`orkctl task run` shows these refusals before you submit a run. An unknown `op`
exits 2. A refused `with:` key is checked before the request: a bad URL,
header shape or name, reserved header, collision, userinfo guard, invalid
secret file, invalid query value, bad status list, non-positive timeout or bad
artifact name never reaches curl.

## Interface

The image declares its `with:` contract in
[`interface.ork.yaml`](interface.ork.yaml), packed into its
`org.orkstack.activity.interface` label (`docs/ACTIVITY_IMAGES.md`,
"Declaring the interface"), so `orkctl orkflow validate` and `orkctl orkflow create` check a
task's `with:` before anything runs: a missing required key or an unknown
`op` is an error, an undeclared key a warning. Thirteen shared keys, six ops
that read nothing beyond them, `get` when `op` is absent, and every
`values.json` key of Output — `json` included, although it is present only for
one JSON body of at most 1 MiB without `capture_body_as`.

The same document draws the image's icon and describes the image, each op
and each key, packed into its `org.orkstack.activity.icon` and
`org.orkstack.activity.docs` labels, which the API returns for clients to
show.

`orkctl activity inspect http` renders it all as a table.

## Cancellation

curl runs in the background under a TERM trap (the contract's §10.1 rule 2a),
so cancellation interrupts an in-flight request — or a hop in a redirect chain
— within the grace period rather than being escalated to SIGKILL. The script
exits 1 after forwarding the signal rather than 143.

## Environment

The image sets no variable and honours the task's `env:`. curl reads its own
variables (`HTTPS_PROXY`, `NO_PROXY`, …) like anywhere else; `ca_file` unsets
`CURL_CA_BUNDLE`, `SSL_CERT_FILE` and `SSL_CERT_DIR`, and `SSLKEYLOGFILE` is
refused when the task writes headers of its own. A `.curlrc` in
`CURL_HOME` or `HOME` is ignored because every curl call starts with
`--disable`.

## Building

```bash
make -C images image-http
```
