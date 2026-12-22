# Deploying OrkStack

How to run OrkStack as a replicated deployment, and how to roll a new release
out without breaking runs that are already executing.

The short version, twice.

**Topology.** Every `ork` replica is interchangeable: nothing durable lives in
a process, so any replica answers for any run — including one it never started
and one whose replica has since died. Add replicas for API and workflow
capacity, add Orker pools for task execution. Neither holds state (§0).

**Releases.** `ork` and `orker` of one release share a **Worker Deployment
Version**. A run is **pinned** to the version that started it and finishes
there, whatever you deploy next. That guarantee costs you two rules — make each
version **Current** when you want it to serve (the first one especially: until
then it serves nothing), and do not stop the old workers until their version
reports `Drained`. `orkctl release` (§3) does both, and refuses what would
break them.

The topology and rollout claims below are held by integration tests against
the built binaries (`cmd/orkctl/tworeplica_read_integration_test.go`,
`internal/engine/versioning_*_integration_test.go`).

---

## 0. Topology — what you run, and where state lives

```
                         one address (LB / ingress / DNS RR)
                                        │
           ┌────────────────┬───────────┴────┬────────────────┐
       ork replica 1    ork replica 2       …            ork replica N
       ORK_HTTP_ADDR    ORK_HTTP_ADDR                  ORK_HTTP_ADDR
       :8081            :8082                          :808N
           └────────────────┴───────────┬────┴────────────────┘
                                        │   one Temporal namespace
                              ┌─────────┴─────────┐
                              │     Temporal      │  ork-tasks           run workflows + idempotency claim executions
                              │                   │  ork-engine-events   projection
                              └─────────┬─────────┘  ORK_ORKER_QUEUE…    task activities, one queue per pool
           ┌────────────────┬───────────┴────┬────────────────┐
     Orker pool 1      Orker pool 2         …           Orker pool M
           └────────────────┴───────────┬────┴────────────────┘
                                        │
                              one S3-compatible bucket
                    definitions · artifacts · finished runs
```

Two independent dials. **Replicas** carry the API, the web UI and the run
workflows; **Orker pools** carry task execution. Neither holds state, so both
scale by adding processes and both survive losing one.

### Nothing durable lives in a process

| state | where it lives | code |
|---|---|---|
| orkflow definitions | the bucket | `artifacts.S3OrkflowStore`, opened at boot by `openOrkflowStore` (`cmd/ork/main.go`). It keeps no cache, so a create on one replica is visible to every other |
| live runs — status, task state, event stream | Temporal history | `engine.TemporalRunReader` (`internal/engine/reader.go`), handed to the API as `Binding.Reader` by `engine.NamespaceRouter` (`internal/engine/router.go`) |
| finished runs, past retention | the bucket — **once `ORK_ARTIFACT_BACKEND=s3`** | `engine.NewRunArchiver` over `artifacts.NewRunArchive`, written by the terminal `PublishEvent`. The default backend is `local`: a directory on each host, so replicated it is one archive per replica (§1) |
| idempotency keys | Temporal and the bucket | `engine.ClaimHeadWorkflow` (`internal/engine/claim.go`), one per-token claim execution at a unique workflow id, plus the claim-head and protocol activation records under `metadata/idempotency/` (`docs/STORAGE.md`), held for `ORK_IDEMPOTENCY_TTL` |
| artifacts | the bucket — **once `ORK_ARTIFACT_BACKEND=s3`** | `pkg/artifacts`; events and payloads carry refs, never bytes. Same default, same consequence: on `local` an Orker writes to its own disk and no other host can read the bytes back |
| the in-process `RunStore` / `EventBus` | one process, and only that one | **write side only**: the candidate run a submission creates, the stream of a run whose start failed, and the archive + webhook write path. Behind a wired reader they are never read (`internal/api/service.go`, `LookupRun`). Its live feed hands each subscriber a run's events in sequence order without a gap, though publishes land in any order: an event waits until every number before it has arrived, a number the run never published is served as a `STREAM_GAP` event once the run's terminal event arrives, and a number still missing after a minute ends the stream `unavailable`, naming it (`internal/engine/bus.go`) |

So a replica owns nothing. Kill one and you lose its in-flight HTTP
connections and nothing else: its runs keep executing on another replica's
workers, and a client that reconnects anywhere reads the same run
(`TestIntegration_SecondReplicaServesARunItNeverStarted`,
`cmd/orkctl/tworeplica_read_integration_test.go`).

**One variable decides whether two of those rows are true.**
`ORK_ARTIFACT_BACKEND` defaults to `local` — a directory per process
(`pkg/artifacts/config.go`) — which is right for `make run-ork` on a laptop
and wrong for every topology in this document. A replicated deployment sets
`s3` and the `ORK_S3_*` values **on both binaries** (§1). Orkflow definitions
are the one piece of state that needs no decision: the engine's store is S3
whatever the backend says (`openOrkflowStore`, `cmd/ork/main.go`), so `ork`
needs `ORK_S3_*` either way.

### Running N `ork` replicas

- **Identical configuration on every replica.** Same `ORK_TEMPORAL_ADDRESS`,
  `ORK_TEMPORAL_NAMESPACE`, `ORK_ORKER_QUEUE`, `ORK_DEPLOYMENT_NAME`,
  `ORK_BUILD_ID`, and the same bucket — `ORK_ARTIFACT_BACKEND=s3` with one set
  of `ORK_S3_*`. A replica differing in any of those is a different deployment
  wearing the same address.
- **`ORK_HTTP_ADDR` is the one variable that must differ** when replicas share
  a host. On separate hosts it does not have to.
- **One time zone database.** A stats series' day and hour boundaries are
  drawn from the engine's zone database (`docs/STATS.md`, "A series"): the copy
  linked into the release binaries, or the host's own zoneinfo, which Go reads
  first when it has one. Replicas of one image agree; replicas on hosts whose
  zone databases differ can draw a zone's boundaries differently wherever the
  two versions disagree about its rules.
- **No sticky sessions, no leader.** `GetRun`, `ListRuns`, `StreamEvents` and
  `/ws/runs/{id}` are answered from Temporal, so any replica serves any run —
  inside the namespace the request names. A run id addresses a run within a
  namespace, not across the deployment: every one of those four carries the
  namespace (`/ws/runs/{id}?namespace=…`), an absent one is `default`, and a
  run of another namespace is `NotFound`.
- **Reconnects resume rather than replay.** `StreamEvents.from_sequence`
  (`orkctl run watch --from-sequence`) and `/ws/runs/{id}?from_sequence=N`
  continue after an event number, and the number is the producer's — the
  workflow assigns it — so resuming against a *different* replica yields the
  same stream with nothing repeated and nothing skipped. A stream that ends
  `unavailable` is resumed that way by `orkctl run watch` and the UI's run
  page, each up to six times in a row without an event. `orkctl run watch`
  resumes too when a reset of its connection to the engine reaches it as
  `canceled`, when the connection to the engine ends partway through a stream
  (a FIN, as when a replica dies or a load balancer closes it, which reaches it
  as `internal` or `unknown`), and when a stream ends cleanly while `GetRun` says
  the run is still going. A replica told to stop ends its streams with
  `unavailable` (`StreamEvents` and `StreamTaskLogs`, once a run's terminal event
  or a log's `last` chunk has not gone out), so every `orkctl` resumes; the run
  page's socket simply drops and reconnects. Any other
  error the engine itself reports ends the watch: it arrives in the stream's end
  message whatever its code, which a connection's end never does. So does an
  HTTP stream ended cleanly partway through a message, or reset, on a connection
  that stays up (`cmd/orkctl/root.go`, `connectionEnded`). The engine itself restarts a history read the
  cluster says changed under it (`CurrentBranchChanged`, which can answer a
  long poll of a run that has just completed), up to three times in a row
  without a new event, so that answer reaches a client only when it persists
  (`internal/engine/reader.go`, `historyBranchChanged`).
- **Task logs are the same claim, over the bucket.** `StreamTaskLogs` and
  `/ws/runs/{id}/tasks/{task}/logs` read the chunks an Orker wrote and the
  task's state from the cluster, so any replica follows any task — one whose
  Orker has already exited, and one whose run finished before the reader
  connected. They resume the same way, on `from_seq` instead of
  `from_sequence`, over a sequence the single Orker executing that attempt
  assigned (§1, "Live task logs").
- **Readiness.** With `ORK_ADMIN_ADDR` set, `/healthz` answers 200 once the
  process is up and `/readyz` 200 once it serves (§7) — the process's own
  claim. The authoritative probe is a cheap unary call that touches the
  bucket, `orkctl --server … orkflow list` (`OrkflowService.ListOrkflows`);
  `scripts/stack.sh` gates on exactly that.
- **Every replica serves the UI, on its own origin.** The engine serves the
  web UI at `/` on `ORK_HTTP_ADDR`, beside the Connect API and the WebSocket
  bridge, so the browser makes its Connect calls and opens its run and
  task-log sockets on the address the page came from, whichever replica
  answers them. There is nothing to configure ("The web UI", below).
- **`ORK_WS_ALLOWED_ORIGINS` is for a page on another origin.** Unset, the
  engine admits a socket only from its own origin — the `Origin` header's
  host equal to the request's `Host` — which is all the UI it serves needs.
  Set it, on every replica since any of them may take the socket, when a
  browser page served from another origin opens the sockets, or when a proxy
  in front rewrites `Host`. A refused upgrade is a 403: the run page never
  goes live and its event log stays empty, while a page refresh still works
  because that reads through Connect rather than the socket. The engine logs
  `websocket upgrade refused` with the origin, the host and this variable's
  value.
- **Every replica is also a worker host.** It polls `ork-tasks` (run workflows
  and idempotency claim executions) and `ork-engine-events` (projection). Adding a
  replica therefore adds workflow capacity as well as API capacity, and it is
  why a run outlives the replica that started it: the next workflow task goes
  to another replica's poller.

### The web UI

Every `ork` replica serves the web UI at `/` on its API listener
(`ORK_HTTP_ADDR`), beside the Connect API (`/orkstack.v1.*`), the plain-HTTP
routes (`/v1/`) and the WebSocket bridge (`/ws/`). There is no UI process and
no UI image: one process and one origin, so the browser calls the API and
opens its sockets where the page came from, nothing proxies, nothing needs
CORS, and the bridge's same-origin default admits the UI with no
`ORK_WS_ALLOWED_ORIGINS` (`internal/webui`; `internal/api/server.go`,
`NewMux`).

- **What it serves.** The UI is a static single-page app: SvelteKit built
  with `adapter-static`, compiled into the `ork` binary. A file of the build
  is served as it is. Any other path is a route of the app and gets
  `index.html`, the page every route boots from — unless it names a file (its
  last segment has an extension) or lies under `/_app/`, which are 404, so a
  missing asset is never answered with a page a browser would keep as the
  asset. A dot file is never served, and only `GET` and `HEAD` are answered
  (405 otherwise).
- **It never takes a path of the API.** A path whose first segment is `v1`,
  `ws`, `healthz`, `readyz`, `metrics` or `debug`, or begins `orkstack.`,
  belongs to the API or to the admin listener: one that no route took is a
  404 from the UI, never the app's page, so a mistyped API call, or a probe
  aimed at this port instead of `ORK_ADMIN_ADDR`, fails plainly. The engine
  refuses to mount an API route outside those paths (`webui.Reserved`). Any
  other extension-less path is the app's page with a `200`, so a load
  balancer's health check belongs on `/readyz` of `ORK_ADMIN_ADDR`, never on
  this port.
- **Caching.** A file under `/_app/immutable/` is named by its content hash
  and sent `Cache-Control: public, max-age=31536000, immutable`. Everything
  else — `index.html`, `/_app/version.json`, the example gallery — is sent
  `Cache-Control: no-cache` with a strong `ETag`, so a browser revalidates it
  on every use (a `304` when it is unchanged) and picks up a new release at
  its next page load. An open tab also reads `/_app/version.json` every hour
  and whenever it regains focus; it reloads only as a rollout's failed
  navigation does (below). An error from the UI (a `404`, a `405`) is sent
  `Cache-Control: no-store`, so no cache keeps the 404 of an asset asked for
  during a rollout. Content types come from a fixed table, never the host's
  MIME database.
- **Compression.** The build holds a Brotli (`.br`) and a gzip (`.gz`) twin
  of each HTML, JavaScript, CSS, JSON and SVG file, and the engine sends one
  when the request's `Accept-Encoding` names it (`Content-Encoding`,
  `Vary: Accept-Encoding`), so nothing in front needs to compress the UI. The
  example gallery's YAML files and the fonts are sent as they are.
- **Headers.** Every UI response carries `X-Content-Type-Options: nosniff`.
  The page carries a strict `Content-Security-Policy`: the policy the UI's
  build writes into the page (`ui/vite.config.ts`, the `sveltekit` plugin's
  `csp`), which names the SHA-256 hash of each inline script the page runs,
  opened with `frame-ancestors 'none'`. It allows scripts, styles, fonts, images and
  connections (the Connect calls and the sockets) from the page's own origin,
  inline styles, `data:` images, and `eval`, for the YAML editor
  (SECURITY_MODEL.md says why); it allows no other inline script, no plugin
  and no `<base>`. The page also carries
  `X-Frame-Options: DENY` and `Referrer-Policy: same-origin`: the UI holds the
  operator's destructive controls, so no other origin may frame it. Every
  other UI response carries `default-src 'none'; frame-ancestors 'none'`
  ([SECURITY_MODEL.md](SECURITY_MODEL.md), "Transport, listeners and
  configuration"). Nothing in front needs to add a policy, and a proxy that
  sets its own `Content-Security-Policy` beside the engine's narrows the page
  to what both allow.
- **The names it answers to.** The listener answers a request only under a
  `Host` it knows, and refuses any other `403` before a route sees it: the
  UI, the API and the sockets alike (`internal/hostpolicy`). That is what
  stops a web page from reaching the engine by DNS rebinding through a public
  name. With `ORK_ALLOWED_HOSTS` unset it admits exactly, on any port, in any
  case:
  - an IP address, v4 or v6: `127.0.0.1:8080`, `[::1]:8080`, a pod or node
    address such as a NodePort's;
  - `localhost` and every name under it (`app.localhost`);
  - a name with no dot, written without a trailing dot: a compose service
    (`ork`), a Kubernetes Service from its own namespace, a host's short
    name. Such a name resolves only on the local network, never through
    public DNS. A dotless name a browser reads as an IPv4 address
    (`2130706433`, `0x7f000001`) is not admitted: a browser sends that
    address dotted, so only another client sends the number;
  - the host `ORK_HTTP_ADDR` names, when it names one (`ork.internal:8080`
    admits `ork.internal`);
  - a request with no `Host`, which no browser sends.

  That covers the quickstart (`localhost:8080`, and `ork:8080` from its
  `orkctl` service), the Kubernetes bases (a NodePort or a port-forward on an
  address), `orkctl`, `curl` and trigger callers reaching the engine by
  address or `localhost`, the development stack's Vite proxy (which
  keeps the browser's `localhost:5173`), and a proxy that rewrites `Host` to
  the address or dotless service name it dials (nginx's
  `proxy_pass http://ork:8080` default). **Any `Host` with a dot needs the
  setting**: a Kubernetes name such as `ork.orkstack` or
  `ork.orkstack.svc.cluster.local`, an FQDN, what a proxy that keeps the
  browser's `Host` forwards, and the name `orkctl`, `curl` or a trigger
  caller dials. List each in `ORK_ALLOWED_HOSTS`: a name,
  `*.example.com` for every name under `example.com` (list the narrowest you
  can: every name under it is admitted. A pattern over a top-level name,
  `*.com`, is refused at boot, but one over a suffix anyone may register
  under, such as `*.co.uk` or `*.github.io`, is not, and admits every name
  a page's author registers there), or `*` for any `Host`, which turns the
  check off. A refusal answers with the `Host` and the setting — a Connect client
  reads it as `permission_denied` — under the headers every other error
  carries, and is logged as `request refused: Host not allowed`, at most
  once every 10 seconds, with how many refusals since went unlogged. The
  admin listener applies the same rule under its own setting
  (§ "The API listener's bounds", last paragraph).

**Settings.** `ORK_UI_ENABLED` (`engine.ui.enabled`, default `true`) set to
`false` leaves the listener the API alone, and `/` is a 404. `ORK_UI_DIR`
(`engine.ui.dir`) serves the UI build in that directory instead of the one
compiled in — `ui/build`, which `cd ui && bun run build` writes. The engine
opens it so that a link leading out of it is never followed, and refuses at
boot a directory with no `index.html`, and the setting itself while
`ORK_UI_ENABLED=false` (§1). The boot logs where the UI comes from:
`web UI source=embedded`, `directory`, `placeholder` or `off`.

**A binary built without the UI** — `go build ./cmd/ork`, or `make build`
before `make ui` has written the UI's build into `internal/webui/dist/` —
serves a placeholder page at `/` saying how to build the UI or point
`ORK_UI_DIR` at a build; the API on the same port is unaffected. The release
binaries and the `ork` image carry the UI — the release build refuses to make
an `ork` without it — and so does the quickstart's source build
(`deploy/source/Dockerfile`).

**Behind a reverse proxy or an ingress.** One address serves the UI and the
API, so route the whole host to `ork`, not only the API's paths:

- forward WebSocket upgrades on `/ws/` (the `Upgrade` and `Connection`
  headers);
- keep the `Host` header the browser sent, or set `ORK_WS_ALLOWED_ORIGINS`
  to the page's origin: the bridge compares the socket's `Origin` with the
  `Host` it receives, so a proxy that rewrites `Host` makes the UI's own
  sockets look cross-origin and refused;
- list the name the browser uses in `ORK_ALLOWED_HOSTS` when the proxy keeps
  it (`ORK_ALLOWED_HOSTS=orkstack.example.com`), on every replica: a name
  with a dot is refused `403` otherwise ("The names it answers to", above);
- terminate TLS at the proxy as for any other service. The page derives its
  socket's address from its own, so an `https` page opens `wss` to the same
  host, and the engine behind the proxy stays plain HTTP;
- serve it at the root of a host. The page names its assets by absolute
  paths (`/_app/…`), so a proxy that mounts `ork` under a sub-path breaks it.

A gateway that authenticates callers covers the UI with the same rule: the
browser's calls reach the engine through it like any other caller's, and
carry the `Ork-Principal` it asserts (§5, "Attributing control-plane
writes").

**During a rollout.** Replicas of two releases behind one address each serve
their own release's UI. A page loaded from one release may ask a replica of
the other for one of its content-hashed assets, which that replica does not
have: a 404. When that happens on a navigation, SvelteKit reads
`/_app/version.json` and, when it names another build, reloads the page; a
page whose first load meets the miss does not start until it is loaded again,
and until every replica runs one release a reload can meet the same miss.
Session affinity at the load balancer while two releases are behind one
address avoids it, and nothing is lost either way: the UI keeps no run state
of its own, so a reload only redraws what the API already holds. A request
field that the other release removed is refused, naming it; a field it never
knew is ignored.

### The API listener's bounds

The API listener (`ORK_HTTP_ADDR`) bounds what a client may make it wait for
or hold, and never how long an answer takes (`internal/api/server.go`,
`NewServerWith` and `NewMux`):

| Bound | Value | What happens past it |
|---|---|---|
| Request line and headers, time to send | 10 s, fixed, over HTTP/1.1. Go's HTTP/2 server applies no header timeout: over h2c, a first request whose headers never end opens no stream, so the idle bound closes its connection; on a connection that already carries a stream, nothing bounds an unfinished header block until that stream ends | the connection is closed (over h2c, `GOAWAY` at the bound and the connection a second later) |
| Request line and headers, size | 64 KiB, fixed | `431 Request Header Fields Too Large` |
| A keep-alive connection with no request in flight | `ORK_HTTP_IDLE_TIMEOUT`, 15 min | the connection is closed |
| One Connect request message, as sent and decompressed | `ORK_REQUEST_MAX_BYTES`: unset, 1 MiB + 4 KiB × `engine.orkflow_max_tasks`, 17,432,576 bytes at the default 4,000 | `resource_exhausted` (HTTP `429` on the Connect protocol) |
| One Connect request's body, in all | twice the read cap | the engine stops reading, answers `resource_exhausted`, and closes the connection (HTTP/1.1) or resets the stream (h2c) |
| How long a request's body takes to arrive, or a client takes to read an answer | none | — |
| A plain-HTTP route's body (`/v1/…`) | the route's own: 1 MiB for webhooks and trigger invoke, a run's `values_max_bytes` for an await's completion, 4 KiB for its rejection | the route's own refusal |

- **Streams are never cut.** There is no whole-request read deadline and no
  write deadline: either would end a run's event stream, a task's live log or
  a WebSocket mid-way, since each stays open as long as its run or task does.
  A connection with a stream in flight is never idle. The price is the last
  row of the table: a client that sends a body slowly, or reads an answer
  slowly, holds its connection as long as it keeps going. Bound that at the
  proxy or gateway in front, which sees the client (nginx's
  `client_body_timeout` and `send_timeout`, Envoy's stream idle timeout), and
  bound how many connections one client may open there too.
- **A refused request is answered, not dropped.** The engine reads the rest
  of an oversized Connect body away, without holding it, before it answers,
  so the client gets a `resource_exhausted` error naming the cap
  (`message size N is larger than configured max M`), and the connection
  goes on serving. The cap bounds what the engine holds in memory: a
  gzip-compressed message stops inflating at the cap, and plain bytes past
  it are read and dropped only up to twice the cap. No request carries more
  than one message, so a body past that is never legitimate: the engine
  stops reading it, answers, and closes the connection (HTTP/1.1) or resets
  the stream (h2c), so a body that never ends cannot hold either.
- **The read cap scales with the task ceiling.** It is a bound on a
  request, never on how large an Orkflow may be, so it follows
  `engine.orkflow_max_tasks`: 1 MiB, plus 4 KiB a task. The heaviest task
  measured (a comment, needs, retry, resources, environment and an inline
  script) adds about 920 bytes to a create request, so a create request at the ceiling
  whose tasks average four times that fits, in either encoding: at the
  default 4,000 tasks, 3.8 MB as JSON against a cap of 17.4 MB. The 1 MiB
  holds a run's input at its own 256 KiB bound, and the plan of an
  automation document of a thousand schedules and a thousand triggers
  (0.5 MB) with half again to spare. Raising or lowering the ceiling moves
  the cap with it. `ORK_REQUEST_MAX_BYTES` set under that need is refused at
  boot, naming both settings; set it above the need for an automation
  document of thousands of objects, or for Orkflows whose tasks average more
  than 4 KiB, up to 1 GiB. A ceiling that needs more than 1 GiB (above about
  262,000 tasks) gets what it needs, warned at boot, and may be given up to
  twice that.
  The engine holds one such message in memory per request.
- **Behind a proxy.** 64 KiB of headers is above what nginx (32 KiB) and
  Envoy (60 KiB) forward by default. Set `ORK_HTTP_IDLE_TIMEOUT` above the
  backend keep-alive timeout of a load balancer in front, so the balancer
  always closes an idle connection first: 15 minutes is above the common ones
  (60 s on most, 610 s on Google Cloud's).

The admin listener (`ORK_ADMIN_ADDR`) has the same kinds of bound at its own
sizes: 5 s for the request line and headers, 64 KiB of them, and 2 minutes
idle, with no read or write deadline, so a CPU profile taken over
`/debug/pprof/profile?seconds=N` is never cut (`internal/telemetry/admin.go`).
It answers the same `Host`s the API listener does by default — an address,
`localhost` and the names under it, a dotless name, and the host
`ORK_ADMIN_ADDR` names — and refuses any other `403`, so a page that
rebinds a public name to it cannot read `/metrics` or a profile. A scraper
that dials it by a name with a dot needs that name in
`ORK_ADMIN_ALLOWED_HOSTS` (`telemetry.admin_allowed_hosts`), on both
binaries: a Prometheus static target such as `host.docker.internal`, as the
observability profile's is (`deploy/observability/README.md`), or a
Service name. A scraper that dials pod addresses, as Kubernetes service
discovery does, and a probe of `/healthz` or `/readyz` by address need
nothing. The setting is the admin listener's own, so a name the API is
reached by is not answered here, and the other way round.

### Running M Orker pools

- **A pool is a set of Orkers, and `ORK_ORKER_POOL` is how a process joins
  one.** Start Orkers with `ORK_ORKER_POOL=gpu` and they serve the pool a task
  reaches by writing `pool: gpu` (`docs/DSL.md`). Add processes to a pool for
  throughput; add a pool for isolation — a GPU host, a pool with a different
  Orker build or security profile, a pool near some data. `main` is the built-in pool and needs no
  configuration: `make run-ork` + `make run-orker` with nothing set is one
  Orker serving `main`.
- **`ORK_ORKER_QUEUE` is the operator escape hatch underneath it**, naming the
  raw Temporal task queue directly. It exists for the test harnesses, which
  isolate concurrent runs by pinning a queue no other agent polls (AGENTS.md
  §11.1). Prefer `ORK_ORKER_POOL`: a pool is a name the whole system speaks, a
  raw queue is nobody's pool and is reported as `main` with a boot log saying
  so. A raw queue that begins `ork-pool-` claims to be a pool's own,
  so the rest must be a pool name: `ORK_ORKER_QUEUE=ork-pool-build-x` is
  refused at boot, offering `build_x`, and is never reported as `main`.
- **Set both and they must agree, or the process refuses to boot.** The check
  is `task.ResolvePoolBinding`, and both binaries run it:

  | set | channel polled / dispatched to | pool reported |
  |---|---|---|
  | neither | `ork-tasks` | `main` |
  | `ORK_ORKER_POOL=gpu` | `ork-pool-gpu` | `gpu` |
  | `ORK_ORKER_QUEUE=ork-tasks-private` | that queue, verbatim | `main`, with a boot log naming the raw queue |
  | both, agreeing | that queue | that pool |
  | both, disagreeing | **boot fails** | `ORK_ORKER_POOL=gpu resolves to "ork-pool-gpu" but ORK_ORKER_QUEUE="ork-tasks-private"` |

  Refusing is the point. Silently picking a winner is how an Orker ends up
  polling one channel while the engine dispatches to another, which strands
  every run in `RUNNING` with nothing to say why.
- **The engine's default route must match its Orkers.** A task that names no
  `pool:` runs on its namespace's `default_pool`, then on `main`. Setting
  `ORK_ORKER_POOL` (or `ORK_ORKER_QUEUE`) on the engine pins that default
  route to the same channel its Orkers poll, so the variable goes on **both**
  binaries. A task that names a pool of its own goes to that pool's channel
  instead, which is how one step reaches a dedicated pool (`docs/DSL.md`) —
  with one exception that is not an exception: `pool: main` names *this
  deployment's default pool*, not the channel `ork-tasks`, so it follows
  whatever you bound here, exactly as an omitted `pool:` does. `main` is a
  word for the default, never an override of it, so no document can escape an
  operator's isolation by naming it (`task.RouteForPool`,
  `runState.routeForTask`,
  `TestPoolResolver_NamingTheDefaultPoolCannotEscapeTheOperatorsRoute`).
- **One set of Orkers has exactly one name.** With `ORK_ORKER_POOL=gpu` on both
  binaries the deployment's default channel *is* gpu's channel, so `main` and
  `gpu` are two words for the same machines. Everything reports the second:
  `ListPools` returns one pool, named `gpu`, marked default; a task that named
  no pool is scheduled, projected and logged on `gpu`. The collapse happens in
  one function (`task.RouteForPool`) and nowhere else. Reporting both would
  give an operator two pools to size and two to drain when there is one, and
  tell a client a task ran on `main` while gpu's Orkers ran it.
- **A submit into a pool with no live Orkers is refused, at submit.** The
  engine asks Temporal which workers are polling the pool's channel. When the
  answer is none it asks the Orker inventory — the presence channel, and each
  Orker on its own control channel, the read `orkctl orker list` makes — and
  refuses the submission only when no uncordoned Orker of the pool answers
  there either (one waiting out a store outage alone counts as uncordoned; see
  "When object storage goes away"), naming the pool, the tasks and the fix:

  ```
  pool "gpu" (namespace "payments", tasks: settle) has no live Orkers, so nothing
  would pick these tasks up. Start one with ORK_ORKER_POOL=gpu, or submit with
  allow_empty_pool to wait for one
  ```

  The window is 90 seconds of poller freshness, applied to each poller
  separately: a worker that stopped polling more than 90 seconds ago is not
  counted, however busy its neighbours are. The window is wider than a live
  worker's polling cycle on purpose: Temporal stamps a poller when its long
  poll starts, an idle worker's poll lasts up to the cluster's long-poll
  interval (a minute by default, and never past the SDK's 70-second poll
  deadline), so a healthy Orker's record is routinely a little over 60 seconds
  old just before it polls again. Temporal remembers a poller for
  minutes after its worker died, so a pool you scaled from three Orkers to one
  would otherwise report three for as long as the survivor kept the newest
  record fresh. Two workers of one release can also be described twice while a
  version is being promoted, so the count is per worker identity, not per
  record.

  The second question is what keeps a busy pool live. An Orker polls its
  pool's channel only while it has a free task slot, so a pool whose every
  Orker is running `ORK_ORKER_MAX_CONCURRENT` tasks shows no poller there once
  their last polls are 90 seconds old. Its presence and control channels have
  workers and slots of their own, so a busy Orker still answers there. A
  submit reads the inventory only when a pool's channel shows no poller or a
  capability probe (below) needs it, once per submit and once more for each
  composed child it plans; `orkctl pool list` reads it once per call. An Orker
  that does not answer within five seconds says nothing about which pool it
  serves, so it is not counted, and when the pool then reads empty the engine
  logs `a pool reads empty while some live Orkers did not answer when asked`.
  It is not made a "cannot tell": a stopped Orker's presence record stays
  fresh for up to 90 seconds and never answers, so that would tell every
  submit into an empty pool to ask again after any Orker anywhere stopped. A
  busy pool on a cluster too slow to answer a describe in five seconds
  therefore still reads empty.

  An Orker is matched to a pool by the pool it reports. Two raw
  `ORK_ORKER_QUEUE` channels in one Temporal namespace both report the default
  pool, so when the engine's own channel shows no poller, an Orker polling the
  other raw channel keeps the default pool live and the submit waits rather
  than being refused. Give each raw channel its own Temporal namespace, as the
  test harnesses do (AGENTS.md §11.1).

  The residue is bounded and deliberate: inside those 90 seconds a stale record
  can still say "live" just after an Orker stopped. That degrades to the old
  behaviour — a run that waits — never to a false rejection of a healthy
  submit. `SubmitRunRequest.allow_empty_pool` submits anyway; it is off by
  default and taking it logs `WARN submit into empty pool` with the pool and
  the tasks.

  A cluster that cannot be asked is a third answer, and it is kept apart from
  the other two. "No Orkers" is `failed_precondition` — start one, or take the
  override. A probe that got no reply at all (Temporal unreachable, or slower
  than its five-second bound, for the pool's channel or for the inventory)
  measured nothing, and the submission it refuses may be perfectly good, so it
  is `unavailable`: ask again. `allow_empty_pool` does not change that for the
  pool's channel; for the inventory alone it does, because the override would
  accept the pool busy or empty, and the engine logs `whether a pool with no
  poller is busy is unknown`. Reported as
  `invalid_argument` it would send every client off to fix a request with
  nothing wrong with it for as long as the cluster was unwell.
- **A namespace's `allowed_pools` bounds what it may dispatch onto**, and it is
  enforced on the server at both create and submit, so no client can skip it.
  An empty list means no restriction.

  The list is read in the same vocabulary as the dispatch — the collapsed name
  of the bullet above. With `ORK_ORKER_POOL=gpu` on the engine, a task that
  names no pool is dispatched to, stamped as and reported on `gpu`, so a
  namespace whose list holds only `main` is refused there and one whose list
  holds only `gpu` accepts `pool: main`:

  ```
  namespace "payments" does not allow pool "gpu" for task "settle" (allowed: main);
  this deployment dispatches pool "main" onto "gpu"'s Orkers, so allow "gpu" or
  drop the override
  ```

  Every pool a run reports is therefore one its namespace allows. Bind an
  execution channel to a pool's own queue and the namespaces on that
  deployment must allow that pool by name; `main` there names Orkers this
  deployment does not have.
- **"Is anything serving my pools?" has an answer.**
  `NamespaceService.ListPools` (`orkctl pool list`) reports each pool's name
  and its live Orker count. The count is the one described above — the
  Orkers polling now, one per worker — so scaling a pool down shows up in it
  within the window rather than minutes later. Every number is read from the
  cluster, so any replica answers, including one that started nothing. It
  reports each pool from the same channel a submit dispatches it to, so an
  engine using the `ORK_ORKER_QUEUE` escape hatch reports its default pool
  from that raw queue — the Orkers it accepts runs onto are the Orkers it
  says the pool has, except for the busy-pool question above, which matches
  Orkers by the pool they report and so cannot tell two raw channels of one
  Temporal namespace apart.
- **Under versioning, every pool a release dispatches to needs an Orker of that
  release's version.** A pool left on the old build is not "lagging": it is the
  pinned-activity exception (§2) firing, which sends that queue's tasks to
  whatever is current there — including tasks of a run pinned elsewhere. Roll
  every pool together; `orkctl release status` (§3 step 2) names every pool in
  use that a release has no Orker for, and `promote` refuses until it has.
- **A pool can name itself.** `ORK_ORKER_ENV_ALLOWLIST=ORK_BUILD_ID` on the
  Orker lets a task render `{{ env "ORK_BUILD_ID" }}`; the template resolves in
  the Orker process (`internal/orker/render.go`), so the task output names the
  build that executed it — evidence of which build ran a task that is
  independent of what the server records.

### Attested Orkers

An Orker can authenticate with its attestor's own token instead of a
credential OrkStack stores: its pod's projected service-account token, or a
SPIRE JWT-SVID that spiffe-helper writes. The Orker reads it with
`orker.engine.auth.method: token_file`, and the engine accepts it from an
`auth.issuers` entry marked `attests:` ([AUTHENTICATION.md](./AUTHENTICATION.md),
"Attested Orkers").

- **One `jwks_file` per cluster, never merged.** kind, k3s and kubeadm
  clusters sign with the same default issuers and the same `sub` values, so
  two clusters' keys in one file would make a dev cluster's pod the
  production Orker. Each attested cluster sets its own
  `--service-account-issuer`, which the engine refuses to accept when it is a
  cluster's default (`https://kubernetes.default.svc` and its spellings).
- **Keeping a cluster's keys current.** A cluster's discovery document
  usually names a `jwks_uri` on another host than its issuer, which the
  engine refuses, and anonymous callers are usually denied. Either pin
  `jwks_uri` to the API server's `/openid/v1/jwks` with its `ca_file`,
  granting the engine's caller the `system:service-account-issuer-discovery`
  role, or keep a `jwks_file` current with a sync of your own. OrkStack ships
  none; a CronJob in the cluster can write it beside the engines and replace
  it by `rename(2)`, which the engine reads again within a minute of a change:

  ```yaml
  apiVersion: batch/v1
  kind: CronJob
  metadata:
    name: orkstack-cluster-jwks
  spec:
    schedule: "*/5 * * * *"
    jobTemplate:
      spec:
        template:
          spec:
            serviceAccountName: orkstack-jwks-sync
            restartPolicy: OnFailure
            containers:
              - name: sync
                image: registry.k8s.io/kubectl:v1.37.3
                command:
                  - sh
                  - -c
                  - kubectl get --raw /openid/v1/jwks > /out/.cluster-jwks.json && mv /out/.cluster-jwks.json /out/cluster-jwks.json
                volumeMounts:
                  - name: out
                    mountPath: /out
            volumes:
              - name: out
                persistentVolumeClaim:
                  claimName: orkstack-engine-keys
  ```

  Pin the image by its digest. Whoever can write that file decides which
  pods are Orkers: it is a trust anchor, and its directory is kept to the
  sync alone.
- **A SPIRE deployment** serves its keys from its OIDC Discovery Provider
  (`issuer:` its URL, no `jwks_file`), or from spiffe-helper's JWT bundle
  file, or from the SPIRE server's bundle endpoint, both read as a
  `jwks_file` of an `attests: spiffe` entry. The SPIRE server must set
  `jwt_issuer` to that issuer: a JWT-SVID without `iss` is refused.
- **Per-pod SPIFFE IDs.** Give each Orker a SPIFFE ID of its own under the
  entry's `spiffe_id_prefix`. Workloads that share one SPIFFE ID are one Orker
  id and one principal, and nothing can tell them apart.
- **One namespace and one service account per pool,** with pod creation,
  `serviceaccounts/token` and `pods/exec` there kept to the operator. A pod's
  name is chosen by whoever may create pods in its namespace; the binding
  selects on the service account, so a pod of another account is never an
  Orker of that pool.

### Per-pod Orker ids

An attested Kubernetes Orker's id is `<entry>/<namespace>/<pod>/<pod uid>`,
and its principal `service:<entry>:<sub>#<pod uid>`, so every pod is an Orker
of its own, and a token copied from a deleted pod never speaks for the next
pod of that name. Set the Orker's id from the downward API:

```yaml
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
  - name: POD_NAMESPACE
    valueFrom:
      fieldRef:
        fieldPath: metadata.namespace
  - name: POD_UID
    valueFrom:
      fieldRef:
        fieldPath: metadata.uid
  - name: ORK_ORKER_ID
    value: cluster/$(POD_NAMESPACE)/$(POD_NAME)/$(POD_UID)
```

A container restarted in its pod keeps its id; a new pod is a new Orker id,
control channel and principal. An Orker reaps only its own id's attempt
directories and containers, so keep its work root and container runtime
storage on volumes that live as long as the pod (`emptyDir`, as the shipped
bases do). A StatefulSet whose work root or runtime outlives its pods (a
PVC, a `hostPath`, a node's daemon) leaves the old id's directories and
containers behind. Find a pod's Orker with
`orkctl orker list -F orker_id^cluster/orkstack-gpu/orker-0/`.

### Turning Orker attestation on, and off

Attestation is a ladder, and each step that edits configuration is followed
by a rolling restart of the engines. The commands and the record they write
are in [AUTHENTICATION.md](./AUTHENTICATION.md), "The Orker attestation".
Turn it on in this order:

1. Upgrade every engine to a release that has it. An engine from before
   attestation refuses to boot over a record that holds the member, and
   `raise` refuses while one is fresh.
2. Add the attesting issuer (`attests:`), and set `auth.orker_attestation:
   observe` in each engine's configuration. Under `observe` nothing is refused.
3. Add the pool's `auth.orkers` entry with `attested:`. The entry must exist
   first: a token that matches no `attested:` entry is refused at
   authentication.
4. Move the pool's Orkers, one pool at a time, to `token_file` with the
   attestor's token and `orker.engine.auth.attestor`. A moved Orker is a new
   pod and so a new Orker id: drain each old one first (`orkctl orker drain
   <id>`), so its open pins and running tasks finish on it. Each new Orker
   checks itself at boot, and the old credential stays valid until the pool
   is enforced.
5. Run `orkctl admin auth raise --orker-attestation`. It records the pool.
6. Before `enforce`, check the gate:
   `orkctl orker list -F pool=gpu -F attestor!=kubernetes` must list no Orker.
   The `attestor` column reads `kubernetes`, `spiffe`, `none` (the Orker said
   it is not attested) or `unknown` (an Orker from before attestation, or one
   that did not answer). The filter keeps the rows it cannot read, so the gate
   passes only when every poller of the pool answered and is attested.
7. Set `auth.orker_attestation: enforce` in each engine, with `auth.mode:
   enforce`, restart, and run `orkctl admin auth raise --orker-attestation`
   again. An engine that boots in `enforce` logs a warning for each Orker of an
   attested pool that is not attested. Nothing pauses, and an attempt in flight
   finishes on the credential it has.

To stop attesting, roll back in this order:

1. Set `auth.orker_attestation: observe` in each engine, run `orkctl admin
   auth lower --orker-attestation observe`, and restart the engines.
2. Drain each attested Orker (`orkctl orker drain <id>`), and move the pool
   back to its static credential.
3. Set `auth.orker_attestation: off` in each engine, run `orkctl admin auth
   lower --orker-attestation off`, and restart the engines. The command is
   refused until a minute after step 1's lowering, so every running engine
   reads `observe` first. The record's member is then gone.
4. Remove the attesting issuer entries whole: every `auth.orkers` entry that
   names them, and `attests:`, `attested:`, `auth.orker_attestation` and
   `orker.engine.auth.attestor`. Removing only `attests:` is not enough. An
   engine without attestation would then take the issuer for an ordinary one,
   and each per-pod `disabled` entry would stop matching.
5. Roll back the binaries.

---

## 1. Configuration

`ork` and `orker` read one shared YAML schema, in three layers: built-in
defaults, then a config file, then the environment — each layer overriding
only what the layer before it set. Environment stays the top layer on
purpose: it is what a container orchestrator overrides per replica, and it
is the one place a secret can always live even when the file itself is not
trusted with one. Point either binary at a file with `--config PATH` (a
flag) or `ORK_CONFIG_FILE=PATH` (an environment variable; the flag wins);
with neither set, behavior is byte-identical to a deployment that has never
heard of this section — no file, no default path, nothing implied.

The file is YAML, decoded strictly: a second YAML document is refused at
boot, naming its line, even an empty one or one that does not parse, as it is in
`ORK_TELEMETRY_SINKS`, `ORK_ACTIVITY_CATALOG` and `ORK_SOURCE_CATALOG`; an unknown key is refused at boot,
naming its full path, and so is an integer, boolean or duration that is not
one once the space around it is trimmed (the daemons are handed the bare
value: not every reader trims, and a padded one would quietly use the
default) and a value holding a NUL byte, which an environment variable cannot
carry. In `ORK_TELEMETRY_SINKS` and `ORK_ACTIVITY_CATALOG` a `!!merge` tag on a
key or a value, and `<<` written as a value that is not text, are refused at
boot naming the line and the path, where the YAML reader would drop the value. Any scalar leaf may instead be a mapping with `ork:` and `orker:` keys,
to give the two binaries different values from one file — the shape
`telemetry.admin_addr` needs — and a plain scalar still applies to both. Any
string leaf may instead be a mapping with a single `file:` key naming a path,
in place of a literal, to pull a secret from a
file rather than the document itself (one trailing line ending, `\n` or
`\r\n`, trimmed; a relative path resolves against the directory holding the
config file itself, never the process's working directory, so the same
file behaves the same way wherever the binary is launched from);
`storage.s3.secret_key` and `telemetry.otlp.headers.*` are the ones that
matter here, though a named sink's own headers already have their own
`source:` for the same job (§7, "Named sinks"). A key whose documented
default below is a real, non-empty value refuses an explicit empty value
(`""`, `[]`, or `{}`) rather than accepting it, because every reader in this
codebase treats an empty environment variable as unset and would silently
fall back to that default instead — remove the key to get the default
instead of writing an empty value that can never take effect. `--check`
validates the file, prints the effective configuration for the binary you
ran it on as YAML — secret leaves redacted to `***`, and every value
labeled with where it came from: `file`, `env`, or `default` — then exits
0, or 1 naming the first error. `--check` never starts anything. Two other
flags start nothing: `--healthcheck`, which asks a running process whether it
is ready (§5, "Health checks"), and `--version`, which prints the version and
the commit the binary was built from and reads no configuration
(`docker run --rm ghcr.io/orkstack/ork:<version> --version`, and the same for
`orker`; `orkctl version` is the CLI's). A release names its whole commit. A
development build names the revision version control recorded, and a build
with neither, such as a build from a source archive, says `commit: unknown`;
the quickstart's source build is told one (`ORKSTACK_COMMIT`, `quickstart` by
default), so that its Orker can host event sources.

Two subtrees are documents rather than scalars: `activities:` and
`telemetry.sinks:` carry their own nested schema — the same shapes
`ORK_ACTIVITY_CATALOG` and `ORK_TELEMETRY_SINKS` always took — and are
re-serialized to that variable's YAML text underneath, so a reader who
already knows one of those two shapes need not learn a second one for the
file. `OTEL_BSP_*` and `OTEL_BLRP_*` remain environment only: the config
file has no keys for them, on either binary.

Every other setting is an environment variable prefixed `ORK_`, or, for the
telemetry block, the standard `OTEL_*` names — a config file sets the same
variables underneath, so the table below gives both: the file key first,
then the variable it becomes.

| file key | variable | default | set on | effect |
|---|---|---|---|---|
| `temporal.address` | `ORK_TEMPORAL_ADDRESS` | `localhost:7233` | both | Temporal frontend. The default is the SDK's `client.DefaultHostPort` |
| `temporal.namespace` | `ORK_TEMPORAL_NAMESPACE` | `ork-main` | both | hard partition; nothing crosses it. Provisioned at boot |
| `temporal.tls.enabled` | `ORK_TEMPORAL_TLS_ENABLED` | *(empty)* | both | `true` dials Temporal with TLS, verifying the server against the system roots. Empty is off unless one of the five settings below is set, which turns TLS on; `false` beside one of them is refused, so a key is never sent in plaintext ("Temporal over TLS", §5) |
| `temporal.tls.ca_file` | `ORK_TEMPORAL_TLS_CA_FILE` | *(empty)* | both | PEM roots to verify the server against instead of the system's; re-read when it changes. No setting skips verification |
| `temporal.tls.cert_file` | `ORK_TEMPORAL_TLS_CERT_FILE` | *(empty)* | both | PEM client certificate chain, for mutual TLS; set with `key_file`, or the boot is refused. Re-read when it changes |
| `temporal.tls.key_file` | `ORK_TEMPORAL_TLS_KEY_FILE` | *(empty)* | both | the client certificate's private key; it must match the certificate |
| `temporal.tls.server_name` | `ORK_TEMPORAL_TLS_SERVER_NAME` | *(empty)* | both | the name the server's certificate must hold, when it is not `temporal.address`'s host |
| `temporal.api_key_file` | `ORK_TEMPORAL_API_KEY_FILE` | *(empty)* | both | a file holding an API key, sent as a bearer on every call and re-read when it changes; never the key itself |
| `temporal.manage_namespace` | `ORK_TEMPORAL_MANAGE_NAMESPACE` | `true` | both | whether OrkStack creates the Temporal namespace, registers its search attributes and sets its retention. `false` for a cluster another team administers: each binary then only checks what it finds, and refuses to start without the namespace, with a retention too short, or without a required search attribute ("A cluster OrkStack does not administer") |
| `pool.name` | `ORK_ORKER_POOL` | `main` | **both** | the pool an Orker joins, and the pool the engine dispatches a task naming none to. The OrkStack-level setting; prefer it |
| `pool.queue` | `ORK_ORKER_QUEUE` | *(derived from the pool)* | **both** | operator escape hatch: the raw execution channel, for test harnesses that isolate concurrent runs (AGENTS.md §11.1). Set with `ORK_ORKER_POOL` and the two must agree or the process refuses to boot. It does not move the engine's own channels (§2) |
| `activities:` | `ORK_ACTIVITY_CATALOG` | built-in `shell`/`http`/`file`/`json`/`git`/`template` → `ghcr.io/orkstack/activity-*:0.4` | `ork` | the activity catalog: a YAML `activities:` map from catalog name to registry reference, resolved to a digest when the Orkflow is created. `make up` points it at the local registry |
| `sources:` | `ORK_SOURCE_CATALOG` | built-in `nats`/`nats_jetstream`/`sqs` → `ghcr.io/orkstack/source-*:0.4` | `ork` | where an event source's first-party name resolves: a YAML `sources:` map from `nats`, `nats_jetstream` or `sqs` to a registry reference, resolved to a digest when the source is saved; a name it leaves out keeps its built-in image, and it adds no name. `make up` points it at the local registry |
| `engine.registry_auth_file` | `ORK_REGISTRY_AUTH_FILE` | *(empty)* | `ork` | a docker `config.json` used only for manifest GETs during create-time resolution; grants no push and no execution |
| `event_sources.enabled` | `ORK_EVENT_SOURCES_ENABLED` | `true` | `ork` | event sources (docs/EVENT_SOURCES.md); nothing runs until a source is created, and an engine that lacks what they need boots and its list says why. Off, every write of a source is refused `EVENT_SOURCES_DISABLED` and a source reads `DISABLED`. On is not enough for a source to be written. The first prerequisite the deployment lacks gives the reason, in this order: `EVENT_SOURCES_DISABLED`, `EVENT_SOURCES_REQUIRE_VERSIONING` (no `ORK_BUILD_ID`, so not a release), `EVENT_SOURCES_REQUIRE_AUTHENTICATION` (callers not authenticated; `auth.mode: enforce`), and `EVENT_SOURCES_IDENTITY_UNAVAILABLE` (a source declaring identities that this deployment cannot run); see [REASONS.md](REASONS.md#event-sources). A source's instances run on source hosts (`orker.event_sources.max_instances`); `make up` and the quickstart run one |
| `event_sources.allow_asserted` | `ORK_EVENT_SOURCES_ALLOW_ASSERTED` | `false` | `ork` | `true` lets the event-source API answer where callers are not authenticated (`auth.mode` `asserted` or `observe`), so sources can be written, read and evaluated by whoever the gateway lets through. Logged as a warning at every boot. It never lets a source's instance run: none runs until authentication is enforced. Set the same on every replica |
| `event_sources.max_message_bytes` | `ORK_EVENT_SOURCE_MAX_MESSAGE_BYTES` | `1048576` | `ork` | the largest message body a source accepts; a source's own `max_bytes` may only lower it. Above 64 MiB is refused at boot |
| `event_sources.max_input_bytes` | `ORK_EVENT_SOURCE_MAX_INPUT_BYTES` | `16384` | `ork` | the most a source's constants, and the run input a message maps, may be, as JSON. Above 262144 is refused at boot |
| `event_sources.max_rate` | `ORK_EVENT_SOURCE_MAX_RATE` | `100` | `ork` | the most a source's `rate` may be: messages a second, for each instance |
| `event_sources.namespace_rate` | `ORK_EVENT_SOURCE_NAMESPACE_RATE` | `200` | `ork` | the most `rate × instances` may sum to over one namespace's sources, checked when a source is written (`EVENT_SOURCE_LIMIT`, with the sum) |
| `event_sources.max_sources` | `ORK_EVENT_SOURCE_MAX_SOURCES` | `200` | `ork` | the most sources the deployment holds |
| `event_sources.max_per_namespace` | `ORK_EVENT_SOURCE_MAX_PER_NAMESPACE` | `20` | `ork` | the most sources one namespace holds |
| `event_sources.max_instances` | `ORK_EVENT_SOURCE_MAX_INSTANCES` | `4` | `ork` | the most a source's `instances` may be |
| `event_sources.namespace_instances` | `ORK_EVENT_SOURCE_NAMESPACE_INSTANCES` | `20` | `ork` | the most instances one namespace's sources may sum to |
| `event_sources.reconcile` | `ORK_EVENT_SOURCE_RECONCILE` | `1m` | `ork` | how often an engine begins a pass over the sources, at ten sources a second; 15s to 10m. A write or a report whose signal was lost is made good within one pass |
| `event_sources.readmit` | `ORK_EVENT_SOURCE_READMIT` | `5m` | `ork` | how often a running instance is judged again against current policy; 1m to 30m. A source is paused for a revoked grant, audience or writer only after a check this long after it was first seen |
| `event_sources.instance_max_age` | `ORK_EVENT_SOURCE_INSTANCE_MAX_AGE` | `168h` | `ork` | an instance is replaced at this age, beside itself, where a source host has room; one that nothing could replace runs on, and is stopped at four times this age; 2h to 720h. A source keeps the value it was first started with until it is restarted |
| `event_sources.restart_max_interval` | `ORK_EVENT_SOURCE_RESTART_MAX_INTERVAL` | `5m` | `ork` | the longest wait between two starts of a failing instance; 1s to 1h. Kept as the age is |
| `webhooks.allowed_networks` | `ORK_WEBHOOK_ALLOWED_NETWORKS` | *(empty)* | `ork` | comma-separated CIDRs (`10.0.0.0/8,fd00::/8`) of non-public networks a webhook may be delivered to. Empty admits public addresses only: a loopback, link-local (169.254.169.254 among them), private, shared, multicast or reserved address is refused with `WEBHOOK_DESTINATION_BLOCKED`, at registration for a URL whose host is one and at every connection a delivery makes, so a redirect or a name rebound to one is refused too. List the network of an in-cluster or local receiver (`127.0.0.0/8` for a stub on the engine's host). An entry with host bits set (`10.0.0.1/8`), or no length, is refused at boot. An entry that admits a whole address family (`0.0.0.0/0`, `::/0`, `::ffff:0:0/96`) is accepted and warned of at boot, naming the entry, because it turns the check off for that family. Applies to every webhook, whoever registered it |
| `orker.id` | `ORK_ORKER_ID` | `hostname-<hash of the work dir>` | `orker` | this Orker's identity: labels its containers and keys its startup reaper, so two Orkers must never share one — across the whole deployment, not only on one host: it is also the Orker's address for `orkctl orker` (1–200 bytes of UTF-8, no whitespace or control characters; refused at boot otherwise) |
| `orker.image_layout` | `ORK_ORKER_IMAGE_LAYOUT` | `/var/lib/orkstack/images` | `orker` | directory of OCI image layouts an Orker may serve a pinned digest from when a pull fails. An absent directory is not an error — the fallback matters only to an air-gapped or rate-limited Orker |
| `orker.docker.bin` | `ORK_DOCKER_BIN` | `docker` on `PATH` | `orker` | the container CLI; `podman` on `PATH` when `orker.docker.cli` is `podman` |
| `orker.docker.cli` | `ORK_DOCKER_CLI` | `docker` | `orker` | the grammar that CLI speaks: `docker` (the docker CLI, against Docker or against Podman's Docker-compatible socket) or `podman` (the podman CLI); any other value fails every container command, naming the setting. The engine behind the CLI is asked at boot, logged, and verified by the boot probe ([Running on Podman](#running-on-podman)). `orkctl activity test` and `orkctl task run` read it too |
| `orker.docker.pull_timeout` | `ORK_DOCKER_PULL_TIMEOUT` | `5m` | `orker` | how long an image pull may take |
| `orker.docker.bind_probe_timeout` | `ORK_DOCKER_BIND_PROBE_TIMEOUT` | `2m` | `orker` | how long the boot bind probe waits for the daemon at each step that waits on it: identifying the engine (which one, and whether it is rootless), whether the probe's image is local, and each of two attempts to run its container, which the Orker then removes. An attempt that overruns, or that the daemon ends with a deadline error of its own, is tried once more, and a daemon that is still too slow refuses boot as `BIND_PROBE_TIMED_OUT`; a refusal of the bind in the daemon's own words is still `WORKDIR_NOT_BINDABLE`, and any other refusal, or a container that exits non-zero, is `RUNTIME_POSTURE_REFUSED`. The SIGTERM check that follows, in a container of its own, has the same budget, retry and reasons for each of two attempts to start that container, and the budget again for its workload to say it is ready, then up to 125 seconds for cancelling it (its 30-second grace included) and removing it. A daemon that is slow at every step holds boot for up to seven times this (identifying the engine, the image inspect, two attempts at each container and the ready file) plus 230 seconds for removing what it gave up on and the first container, and for that cancellation (17 minutes 50 seconds at the default), plus `orker.docker.pull_timeout` when the probe image has to be pulled; [Health checks](#health-checks) says what that means for a supervisor |
| `orker.metadata_probe` | `ORK_ORKER_METADATA_PROBE` | `off` | `orker` | whether boot asks the host's instance metadata endpoints from a container on the `default` network: `off` runs no extra container, `warn` logs an endpoint that answered, `refuse` refuses boot when one answered or the probe failed, `METADATA_ENDPOINT_REACHABLE`. Set `refuse` on a cloud host ([Keeping tasks away from the host's identity](#keeping-tasks-away-from-the-hosts-identity)) |
| `orker.profiles:` | `ORK_ORKER_PROFILES` | *(empty)* | `orker` | the profiles this Orker offers tasks by name: `probe_image` (optional: by default this release's own `ghcr.io/orkstack/orker:<version>`, resolved to a digest and signature- and build-checked at boot; set it to a mirror's or an air-gapped copy's digest to override; required on an Orker built from source), `audit_interval` (`60s`), `recovery_interval` (`5s`), and each named profile of `kind` `gpu` or `devices`, with one contract (its keys, labelled by `contract:`, `"1"` when absent, and optional `accepts:`) or, for `devices`, up to 8 under `contracts:` with a `default:` ("Changing a profile"). This release implements `devices` ("Running a device Orker") and `gpu` ("Running a GPU Orker") |
| `orker.log.mask_secrets` | `ORK_ORKER_LOG_MASK_SECRETS` | `true` | `orker` | whether a task's secrets are replaced by `***` in its logs, live and stored, and in failure messages; `false` keeps them byte-exact. A secret's `mask: false` does the same for one secret. The same on every Orker of a pool ([SECURITY_MODEL.md](./SECURITY_MODEL.md#masking-and-its-limits)) |
| `orker.values.refuse_secrets` | `ORK_ORKER_VALUES_REFUSE_SECRETS` | `true` | `orker` | whether a `values.json` holding one of the task's own secrets fails the attempt, `VALUES_CONTAIN_SECRET`, before anything is uploaded; independent of `orker.log.mask_secrets`. The same on every Orker of a pool ([OCI_ACTIVITY_CONTRACT.md](./OCI_ACTIVITY_CONTRACT.md#94-secrets)) |
| `orker.refuse_readable_engine_keys` | `ORK_ORKER_REFUSE_READABLE_ENGINE_KEYS` | `false` | `orker` | refuse to start when this Orker can open a file one of the engine's key settings names (`identity.signing.key_files`, `identity.keys_copy_file`, `auth.break_glass_key_file`, an issuer's `jwks_file`); by default each is an error in its log — see "An engine's key files and an Orker on one host" |
| `orker.resources.max_cpu`, `orker.resources.max_memory` | `ORK_ORKER_MAX_CPU`, `ORK_ORKER_MAX_MEMORY` | `8`, `16Gi` | `orker` | caps on what a task may request; a request above the cap is refused, never clamped |
| `orker.resources.max_gpu` | `ORK_ORKER_MAX_GPU` | `1` | `orker` | the most units of this Orker's gpu profile one task may hold, 0 to 64; a request above it is refused, never clamped, and a gpu profile under `0` refuses boot (`ORKER_PROFILE_INVALID`, naming the setting) |
| `orker.cdi.spec_dirs` | `ORK_ORKER_CDI_SPEC_DIRS` | `/etc/cdi`, `/var/run/cdi` | `orker` | the trusted CDI spec directories a gpu profile's audit reads: absolute, clean paths that must hold every directory the container runtime reads specs from; a malformed entry refuses boot, naming the setting |
| `orker.capacity.cpu`, `orker.capacity.memory` | `ORK_ORKER_CAPACITY_CPU`, `ORK_ORKER_CAPACITY_MEMORY` | *(empty)* | `orker` | what this Orker admits tasks within, in the Kubernetes spelling (`"16"`, `"64Gi"`). Unset admits by `max_concurrent` alone, best effort, and the Orker logs `capacity not declared: admission is best effort, bounded only by max_concurrent` at boot. Set, a poll is granted only while the per-task cap fits beside what is reserved; boot refuses a capacity the cap does not fit in. Either may be set alone — see "Declaring an Orker's capacity" below |
| `orker.event_sources.max_instances` | `ORK_ORKER_EVENT_SOURCE_MAX_INSTANCES` | `2` | `orker` | above zero makes this Orker a source host for that many event-source instances, if it is fit to host a service ([ORKER_SERVICE_CONTRACT.md](ORKER_SERVICE_CONTRACT.md)); `0` hosts none. Needs `orker.engine.url`: a value set without it refuses to boot, naming both. Left unset, the default is taken only where it can be hosted: an Orker with no `orker.engine.url`, or whose declared capacity has no room for an instance beside the per-task cap, boots hosting none and logs why. A source host runs the reach probe at boot, and within a declared capacity keeps one instance's request reserved for its poll. An Orker built from source also needs `orker.services.probe_image`, an image of its own commit, by digest |
| `orker.event_sources.max_request.cpu`, `orker.event_sources.max_request.memory` | `ORK_ORKER_EVENT_SOURCE_MAX_REQUEST_CPU`, `ORK_ORKER_EVENT_SOURCE_MAX_REQUEST_MEMORY` | `500m`, `256Mi` | `orker` | the most one instance may ask for on this pool, and what an idle source host keeps reserved for the instance it waits for. A pool-wide setting |
| `orker.event_sources.spool_bytes` | `ORK_ORKER_EVENT_SOURCE_SPOOL_BYTES` | `67108864` | `orker` | the most one instance's answer filesystem may hold, sized for twice its lanes' bodies. A pool-wide setting |
| `orker.event_sources.confirm_wait_max` | `ORK_ORKER_EVENT_SOURCE_CONFIRM_WAIT_MAX` | `15m` | `orker` | how long an instance's first confirmation may wait on a judgment before the Orker gives its task back |
| `orker.event_sources.parse_bytes` | `ORK_ORKER_EVENT_SOURCE_PARSE_BYTES` | `67108864` | `orker` | the most bytes of message bodies all lanes of all instances of this Orker read and judge at once. Lanes are served in the order they asked; no instance holds more than half while another's lane waits, and a body larger than all of it is read alone |
| `orker.event_sources.log_bytes_per_hour` | `ORK_ORKER_EVENT_SOURCE_LOG_BYTES_PER_HOUR` | `4194304` | `orker` | an instance's log budget per stream after the first megabyte of an attempt |
| `orker.services.allow_metadata_reach` | `ORK_ORKER_SERVICES_ALLOW_METADATA_REACH` | `false` | `orker` | `true` lets this Orker host services although a container on a service network can reach an instance-metadata endpoint; logged at every boot |
| `orker.services.allow_open_cluster` | `ORK_ORKER_SERVICES_ALLOW_OPEN_CLUSTER` | `false` | `orker` | `true` lets this Orker host services although the cluster serves a container on a service network that presents no credential, in plaintext or over TLS without a client certificate: any tenant's long-lived container could then act as any worker of the deployment. It never accepts a reachable membership port. Logged at every boot; for a trial deployment only |
| `orker.services.allow_container_reach` | `ORK_ORKER_SERVICES_ALLOW_CONTAINER_REACH` | `false` | `orker` | `true` lets this Orker host services although a container on a service network can reach a container on another service's network or the runtime's default one; logged at every boot. For a host with one tenant |
| `orker.services.probe_addresses` | `ORK_ORKER_SERVICES_PROBE_ADDRESSES` | *(empty)* | `orker` | a list of `host:port` no service on this host may reach, added to the reach probe: a node agent's port, an internal registry. A port is 1 to 65535, written without a sign or a leading zero, or the Orker does not start |
| `orker.services.probe_image` | `ORK_ORKER_SERVICES_PROBE_IMAGE` | *(derived)* | `orker` | the image the reach probe runs (`orker probe reach`): unset is this release's own `ghcr.io/orkstack/orker:<version>`, signature- and build-checked; set, a copy of the orker image of this build, by digest; required on an Orker built from source |
| `orker.resources.default_cpu`, `orker.resources.default_memory` | `ORK_ORKER_DEFAULT_CPU`, `ORK_ORKER_DEFAULT_MEMORY` | `1`, `1Gi` | `orker` | what a task that requests nothing gets |
| `orker.resources.pids_limit` | `ORK_ORKER_PIDS_LIMIT` | `512` | `orker` | pids limit applied to every container |
| `orker.resources.tmpfs_bytes` | `ORK_ORKER_TMPFS_BYTES` | `64 MiB` | `orker` | size of the container's `/tmp` tmpfs. `/orkstack/tmp` is a separate bind mount, which this does not size |
| `orker.resources.force_user` | `ORK_ORKER_FORCE_USER` | `false` | `orker` | `true` runs every container as the Orker's own user, as if each task had set `run_as_orker_user: true` — the readability escape hatch for hosts where the image's own USER leaves output unreadable. An Orker whose boot probe finds that user does not land as the Orker (a rootless or user-namespaced daemon) refuses to start with it set, as `RUN_AS_ORKER_UNAVAILABLE` |
| `orker.secret_schemes` | `ORK_ORKER_SECRET_SCHEMES` | `env,file` | `orker` | comma-separated secret sources this Orker resolves for a task's `secrets:` |
| `orker.secret_allow` | `ORK_ORKER_SECRET_ALLOW` | *(empty)* | `orker` | comma-separated `scheme:pattern` floor of the `secrets:` sources this Orker resolves, e.g. `env:SANDBOX_*,file:/etc/orkstack/secrets/*`; `*` is the one wildcard and does not cross `/`. Empty resolves every source of an allowed scheme except the Orker's own, and logs a warning at boot. No entry admits the Orker's own sources: its `ORK_*` and `OTEL_*` settings, its process files, its work root, its configuration and credential files (§5, "Secrets on a shared pool"). With `orker.workdir` unset the work root is the temp directory, so a `file:/tmp/…` source is refused and an entry under `/tmp` stops the Orker at boot: give tasks' secret files a directory of their own. A namespace's `allowed_secrets` can only narrow this, never widen it. Refused at boot if an entry is malformed, names a scheme not in `orker.secret_schemes`, or can match only the Orker's own sources |
| `orker.namespaces` | `ORK_ORKER_NAMESPACES` | *(empty)* | `orker` | comma-separated namespaces this Orker serves, e.g. `payments,billing`. A task of another namespace fails `NAMESPACE_NOT_SERVED` before the Orker reads or writes anything of it; an instance of an event source of one is handed back with the same reason, before it is confirmed, and tried again on the pool's source hosts with the back-off; and a commit or memo of another namespace is never read or written. Empty serves every namespace, and logs so at boot. Every Orker of a pool sets the same list. A guard, not a boundary: give each trust zone a deployment of its own (§5, "Trust zones: a deployment per zone"). Refused at boot if a name breaks the namespace rule |
| `orker.registry_auth_file` | `ORK_ORKER_REGISTRY_AUTH_FILE` | *(empty)* | `orker` | a docker `config.json` used only for the manifest and blob GETs that verify a cosign signature when a namespace sets `require_signed_by` (§5, "Image supply-chain policy"); grants no push, never reaches a container. Empty verifies anonymously, which public registries allow |
| `orker.env_allowlist` | `ORK_ORKER_ENV_ALLOWLIST` | *(empty)* | `orker` | comma-separated names `{{ env "NAME" }}` may read in a task's `with:` — resolved on the Orker, so the value is the pool's |
| `orker.workdir` | `ORK_ORKER_WORKDIR` | temp dir | `orker` | root under which each task attempt gets its own working directory. **It must be bind-mountable by the docker daemon**, since every task's `/orkstack` workspace is bind-mounted from it, and its path must be a plain one: a mount is a comma-separated option list, so an Orker whose work root holds a comma or a control character refuses to start (`WORKDIR_NOT_BINDABLE`, naming `ORK_ORKER_WORKDIR`). The default is `os.TempDir()` — `/var/folders/...` on macOS — which a Docker daemon running in a virtual machine (colima, Lima, Rancher) does not share, so a container task fails with `bind source path does not exist` on a path that plainly exists. `make up` sets it to `.data/work`, under `$HOME`, which every one of those VMs shares; it also probes the daemon at startup and warns if the path is unreachable. It also holds two process-scoped scratch directories that boot empties: `ork-spool/`, where an upload whose source cannot be re-read is staged, and `ork-stage/`, the staging cache — attempts staging the same input digest at the same time (the items of a fan-out over one upstream) share one verified download, hard-linked into each attempt's read-only input tree and deleted when the last of them ends. Where the root cannot hard-link, each attempt downloads its own copy, as before |
| `orker.log.flush_bytes` | `ORK_ORKER_LOG_FLUSH_BYTES` | `64 KiB` | `orker` | live task logs: buffered bytes that trip a flush, at most 1 MiB, the most one log chunk holds (a larger value is held to it). Bigger batches a chatty task harder and costs less per object |
| `orker.log.flush_interval` | `ORK_ORKER_LOG_FLUSH_INTERVAL` | `500ms` | `orker` | live task logs: the longest a line waits before it is stored. This is the floor on how late a follower can see a slow task's output |
| `orker.log.max_bytes` | `ORK_ORKER_LOG_MAX_BYTES` | `16 MiB` | `orker` | live task logs: the cap on ONE task attempt. Past it the Orker stores a truncation notice and nothing more |
| `orker.heartbeat_interval` | `ORK_ORKER_HEARTBEAT_INTERVAL` | `5s` | `orker` | how often a running task's heartbeat goes to Temporal, and so the longest a **cancellation** waits before the Orker acts on it: Temporal delivers cancellation only in a heartbeat's response, so a failing run's still-running siblings keep burning resources for up to this long. It does not bound how long a **Temporal frontend outage** a container survives: that is the 30 s heartbeat timeout, whatever the tick, after which the Orker stops the container and the attempt fails `ORKER_HEARTBEAT_LOST`; an open pin rides out 24 s. Must be between `1s` and `10s` (a third of the 30 s heartbeat timeout); anything else is refused at boot rather than clamped. Lower it towards `2s` for faster cancels |
| `orker.usage_source` | `ORK_ORKER_USAGE_SOURCE` | `auto` | `orker` | where the Orker reads a running task's CPU and memory: `auto` reads the container's cgroup and, where this Orker cannot see it and the container is still running, the container engine's own stats API; `cgroup` reads only cgroups; `engine` reads only the engine's stats API and refuses to boot when that route is unavailable. Engine stats supports only the Docker CLI driving the Docker engine (not Podman), reached over the CLI's own `docker system dial-stdio`. Each attempt records the method it used and never mixes methods; under `auto`, each attempt moved to engine stats increments `ork.orker.task.usage.engine_fallback`. Anything else is refused at boot |
| `orker.usage_sample_interval` | `ORK_ORKER_USAGE_SAMPLE_INTERVAL` | `5s` | `orker` | how often the Orker reads a running task's CPU and memory from its container's cgroup (or, where `orker.usage_source` selects engine stats, from the engine), after a first 100 ms, 500 ms and 1 s; the run page's live figures and each attempt record's measured usage come from it. `0s` measures nothing (every attempt says `DISABLED`). Otherwise from `1s` to `1h`; anything else is refused at boot. Measuring never changes a task's outcome or duration; where the Orker cannot see a container's cgroup (a remote engine, an Orker in a container without the host's `/proc` or, on cgroup v2, without the host's cgroup namespace, rootless on cgroup v1) the attempt says why, or under `auto` falls back to the engine's stats where the route is proven |
| `orker.usage_engine_cgroup` | `ORK_ORKER_USAGE_ENGINE_CGROUP` | *(empty)* | `orker` | where the Orker reads its tasks' cgroups when its engine runs in PID and cgroup namespaces of its own, as a Kubernetes sidecar does: the engine's container cgroup parent (Docker's `docker/`), mounted read-only at this path. The Orker then finds a container's cgroup there by its id, not through `/proc`, and reads it only on a cgroup v2 mount. Empty reads the host's own `/proc` and `/sys/fs/cgroup`. A clean absolute path; anything else is refused at boot. `deploy/kubernetes/orker-privileged` sets it (see "Orkers on Kubernetes") |
| `orker.usage_log_interval` | `ORK_ORKER_USAGE_LOG_INTERVAL` | `30s` | `orker` | how often a running task's CPU and memory are logged as an `ork.record=usage` record, beside one summary when the attempt ends, at most 240 per attempt. The records go to the run's own telemetry sink whenever it exports logs, whether or not the run exports its task logs, and carry numbers and ids only. A reading is logged only when one is taken, so an interval below `orker.usage_sample_interval` logs at the sample interval. `0s` logs only each attempt's summary. Otherwise from `1s` to `1h`; anything else is refused at boot |
| `orker.stop.grace` | `ORK_ORKER_STOP_GRACE` | `24h` | `orker` | how long a stopping Orker lets its running tasks and the pins it opened before its first stop signal finish before it hands back what remains; it takes no new task or pin meanwhile, and an Orker with nothing in flight exits at once. From `0s` to `744h` (31 days, written in hours); anything else is refused at boot. The platform's stop timeout must be at least this plus about 12 minutes ("Stop timeouts") |
| `orker.max_concurrent` | `ORK_ORKER_MAX_CONCURRENT` | `16` | `orker` | how many tasks this Orker runs at once — the size of its task worker's activity slots, and the **Max concurrent** Admin → Activities reports. A whole number, 1 or more; anything else is refused at boot. The default fits a 16-CPU, 64 GiB host running default-sized tasks; size it to the host — see "Sizing an Orker's task ceiling" below |
| `orker.store_check.enabled` | `ORK_ORKER_STORE_CHECK_ENABLED` | `true` | `orker` | whether this Orker checks object storage and cordons itself while the checks keep failing, so tasks wait without using attempts. `false` turns it off, and then an outage fails attempts as they arrive — see §5, "When object storage goes away" |
| `orker.store_check.interval` | `ORK_ORKER_STORE_CHECK_INTERVAL` | `15s` | `orker` | how often the store is checked: one conditional write the store refuses and one read of one small object, per Orker, per check. `1s` to `1h`; anything else is refused at boot |
| `orker.store_check.timeout` | `ORK_ORKER_STORE_CHECK_TIMEOUT` | `5s` | `orker` | how long one check may take before it counts as failed. Above zero and at most the interval; anything else is refused at boot |
| `orker.store_check.failures` | `ORK_ORKER_STORE_CHECK_FAILURES` | `3` | `orker` | how many failed checks in a row cordon this Orker. 1 or more; anything else is refused at boot. A shorter blip cordons nothing |
| `orker.store_check.recoveries` | `ORK_ORKER_STORE_CHECK_RECOVERIES` | `2` | `orker` | how many good checks in a row end the cordon. 1 or more; anything else is refused at boot |
| `orker.store_scope_recheck` | `ORK_ORKER_STORE_SCOPE_RECHECK` | `1h` | `orker` | how often this Orker runs the storage scope check, which tests that its own storage credential reaches none of the control plane's objects; it runs at boot too, and a minute after a round that could not tell. `1s` to `168h`; anything else is refused at boot. The check never cordons the Orker — see §5, "An Orker's own storage credential" |
| `orker.pins.max_concurrent` | `ORK_ORKER_MAX_PINS` | `1` | `orker` | how many task pins (`docs/DSL.md`, "Pins") this Orker hosts at once. `0` hosts none and starts no extra pollers; above zero makes this Orker a pin host. Pool-wide — see below |
| `deployment.name` | `ORK_DEPLOYMENT_NAME` | `orkstack` | **both** | the Worker Deployment both binaries join |
| `deployment.build_id` | `ORK_BUILD_ID` | *(empty)* | **both** | this release's identity. **Empty means versioning is off** |
| `process.allow_debug` | `ORK_PROCESS_ALLOW_DEBUG` | `false` | **both** | on Linux, both binaries make themselves undumpable at start: no core dump, `/proc` entries owned by root, no trace by another process of the same user. `true` leaves the process as it was, for a debugger or a dump, and is logged at warning at every boot. Off Linux it does nothing ([The processes themselves](#the-processes-themselves)) |
| `engine.http_addr` | `ORK_HTTP_ADDR` | `:8080` | `ork` | Connect API, WebSocket bridge, plain-HTTP routes and the web UI at `/` (§ "The web UI"). Port `0` takes a free port; the boot log's `api listener ready` line names the address bound (`addr=`) |
| `engine.ws_allowed_origins` | `ORK_WS_ALLOWED_ORIGINS` | *(empty)* | `ork` | comma-separated browser origins allowed onto `/ws/runs/{id}` and `/ws/runs/{id}/tasks/{task}/logs` (space around an entry and empty entries are ignored). Empty admits the engine's own origin only, which is all the UI it serves needs; list a page served from another origin, or the browser's origin behind a proxy that rewrites `Host` |
| `engine.http_idle_timeout` | `ORK_HTTP_IDLE_TIMEOUT` | `15m` | `ork` | how long a keep-alive connection to the API listener may sit with no request in flight before the engine closes it; at least `1s`, refused at boot otherwise. Set it above the backend keep-alive timeout of a load balancer in front, so the balancer always closes first. A stream in flight is never idle (§ "The API listener's bounds") |
| `engine.tls.cert_file` | `ORK_TLS_CERT_FILE` | *(empty)* | `ork` | a PEM server certificate chain; with `engine.tls.key_file`, the API listener serves HTTP/1.1 and HTTP/2 over TLS and no plaintext on that port ("The API listener's TLS") |
| `engine.tls.key_file` | `ORK_TLS_KEY_FILE` | *(empty)* | `ork` | the private key of `engine.tls.cert_file`; set both or neither |
| `engine.tls.client_ca_file` | `ORK_TLS_CLIENT_CA_FILE` | *(empty)* | `ork` | PEM roots a client certificate must chain to: the listener then requests one, does not require one, and fails the handshake of one that does not verify. Needs `engine.tls.cert_file` |
| `engine.request_max_bytes` | `ORK_REQUEST_MAX_BYTES` | *(derived)* | `ork` | the largest Connect request message the API reads, in bytes, both as sent and once decompressed. Unset derives 1 MiB + 4 KiB × `engine.orkflow_max_tasks` (17,432,576 at the default 4000), so it rises and falls with the task ceiling and an apply at that ceiling always fits. A value under that derivation is refused at boot naming both settings, and so is one over 1 GiB (over twice the derivation, when that is more than 1 GiB, which the boot warns of). A larger request is refused `resource_exhausted`. Raise it for an automation document of thousands of objects, or for Orkflows whose tasks average more than 4 KiB (§ "The API listener's bounds") |
| `engine.allowed_hosts` | `ORK_ALLOWED_HOSTS` | *(empty)* | `ork` | comma-separated names the API listener answers to in a request's `Host` header, besides the ones it always admits: an IP address, `localhost` and every name under it, a name without a dot, and the host `ORK_HTTP_ADDR` names. An entry is a name (`orkstack.example.com`), `*.suffix` for every name under a suffix of two labels or more, or `*` for any `Host`; space around an entry and empty entries are ignored, and an entry with a scheme, a port or a path, or a pattern over a top-level name (`*.com`), is refused at boot. Any other `Host` is refused `403`, which stops DNS rebinding through a public name. List every name with a dot the engine is reached by: a Kubernetes `svc.namespace` name or FQDN, a proxy that keeps the browser's `Host`, the name `orkctl` or a caller dials (§ "The web UI") |
| `engine.ui.enabled` | `ORK_UI_ENABLED` | `true` | `ork` | serve the web UI at `/` on the API listener, beside the Connect API and the WebSocket bridge; `false` leaves the listener the API alone (§ "The web UI") |
| `engine.ui.dir` | `ORK_UI_DIR` | *(empty: the build compiled into `ork`)* | `ork` | serve the UI build in this directory (`ui/build`, written by `cd ui && bun run build`) instead of the one compiled into `ork`; refused at boot if it holds no `index.html`, or if `ORK_UI_ENABLED=false` |
| `engine.idempotency_ttl` | `ORK_IDEMPOTENCY_TTL` | `24h` | `ork` | how long an idempotency key's claim execution stays bound; the cluster keeps a finished run at least this long plus five minutes (§5, "Ops notes", idempotency keys). Set it the same on every engine. The TTL timer is anchored to the claim's `AttachedAt` (`Attach` time), with the fixed `claimGrace` of five minutes before the internal deadline; there is no fence margin |
| `engine.each_max_items` | `ORK_EACH_MAX_ITEMS` | `1000` | `ork` | the most items one Orkflow's fan-outs (`each:`) may declare in total — the sum of their `max_items`, where an item is one array element, one line, or one `batch:` of lines ([DSL.md](DSL.md#fan-out-over-an-artifacts-lines-over_artifact)). Default 1000. Lowers it, or raises it up to the built-in 10,000; above 1,000 it needs `engine.continuation.enabled` (refused at boot otherwise, naming both keys). Checked at validate and create, and again at submit, so lowering it refuses new runs of an Orkflow created under the old value. A submit that needs more than 1,000 items is refused while an `ork` process of a build that new runs start on (any process, on an unversioned fleet) runs a release older than the one that raised the maximum; a draining older build does not block it (§5, "Engine capabilities and the fleet check"). Before rolling back below that release, lower it to 1,000 and wait for such runs (§4) |
| `engine.orkflow_max_tasks` | `ORK_ORKFLOW_MAX_TASKS` | `4000` | `ork` | the most tasks one Orkflow may declare (`docs/DSL.md`, "How many tasks an Orkflow may declare"). A fan-out counts once whatever its `max_items`, and a composed task counts once whatever its child declares. A whole number, 1 or more; anything else is refused at boot. Checked at validate, create and plan, and again at submit, so lowering it refuses new runs of an Orkflow created above the new value. A deployment lowers or raises it. The default is the largest size the task soak measured (its per-generation history, snapshot, in-flight, workflow-code, read-latency and run-page thresholds, with plain tasks and small outputs); above it a deployment runs unmeasured, and the boot warns naming the measured size. The task soak runs in the nightly and pre-release proofs, not in every merge proof (docs/PROOFS.md). Independently, a stage of more than X plain tasks that start together may stop `RUN_HISTORY_LIMIT` in its first history, explicitly, and the boot warns when this is above X. X is a size to stay within, not a promise: at or below it a flat stage of plain tasks cannot reach that limit before it carries on, and other limits still apply. X is 4,389 at the defaults and moves with `engine.history.max_events`, `engine.continuation.events`, `engine.continuation.bytes`, `engine.continuation.restore_timeout` and `engine.run_max_in_flight`; §5, "Task ceiling and the flat-stage bound", gives its closed form. With `engine.continuation.enabled` off a run has one history: an unset key defaults to the smaller of 4,000 and `engine.history.max_events / 50` (1,024 at the default limit; the boot logs the effective value), and an explicit value above that quotient is refused at boot, naming the three keys |
| `engine.history.max_events` | `ORK_HISTORY_MAX_EVENTS` | `51200` | `ork` | the cluster's per-execution history event limit. A run stops `RUN_HISTORY_LIMIT` before reaching it, counting what its own failure path still needs, instead of being terminated by the cluster with no reason. **Set it to the cluster's real limit if an operator changed it:** a value above the real limit defeats the guard, and one below stops runs early. Even at the default, a run that would finish just under the limit with much work still pending now stops `RUN_HISTORY_LIMIT`, because its failure path's reserve is kept back: 16 events per running task, 8 per pending task, 24 per open await, 12 per open pin, 48 per failure handler, plus 96 — about 8,100 for a 1,000-task flat stage with every task running. At least 100; anything else is refused at boot. Read at submit, so a change applies to new runs |
| `engine.history.max_bytes` | `ORK_HISTORY_MAX_BYTES` | `50 MiB` | `ork` | the same, for history size. Before each dispatch the run also counts that dispatch's own command (a task's input, up to `engine.limits.values_max_bytes`, and its run context, up to 512 B), so it never records one its failure path could not follow. The reserve assumes completion results of ≤ 8 KiB each; a run whose failure path lands many larger results at once can still reach the cluster's size limit and be terminated by the cluster; this is the guard's one known gap, and such a run is still reported `RUN_HISTORY_LIMIT` (the reader maps the cluster's history-limit termination, "Workflow history count/size exceeds limit.", to it), never `RUN_TERMINATED`. At least 64 KiB; anything else is refused at boot. Read at submit, so a change applies to new runs. Both limits are carried once per run tree, on the top-level run's plan (about 0.4 KB), so a run whose plan is already within that much of its 256 KiB bound is refused at submit (`FAILED_PRECONDITION`, naming the size) |
| `engine.continuation.enabled` | `ORK_CONTINUATION_ENABLED` | `true` | `ork` | runs carry on into a fresh history once theirs has grown past the budget below, at their next moment with nothing running, so a large or long-lived run is bounded per history rather than stopped `RUN_HISTORY_LIMIT` (see §5, "A run that pauses new tasks", and §2, "Runs that span several executions"). On by default since the release after the one that first carried runs on (§4, "Rolling back"). The three keys below are validated only when this is true, so a deployment that lowers `engine.history.max_events` below 32,768 or `engine.history.max_bytes` below 40 MiB must lower `engine.continuation.events` or `.bytes` with it, or turn this off: it is refused at boot otherwise, naming the keys. Read at submit, so a change applies to new runs |
| `engine.continuation.events` | `ORK_CONTINUATION_EVENTS` | `8192` | `ork` | history growth (events) after which a run carries on at its next moment with nothing running. A run with no such moment pauses new tasks once its history plus what its failure path still needs reaches 60% of the limit, and carries on once what was running finishes. At least 50, at most a quarter of `engine.history.max_events`; anything else is refused at boot when continuation is enabled. Read at submit, so a change applies to new runs |
| `engine.continuation.bytes` | `ORK_CONTINUATION_BYTES` | `8 MiB` | `ork` | the same, for history bytes; also the most a run copies into any one of its histories (the one bounded copy AGENTS.md §2.2 allows into history): the saved state it carries forward, plus its definition when that is passed by reference (`engine.definition_by_reference`, below), which may take at most a quarter of it, compressed. A run whose saved state is larger carries on in its current history instead, and may stop `RUN_HISTORY_LIMIT` naming the size. At least 16 KiB, at most a fifth of `engine.history.max_bytes`; anything else is refused at boot when continuation is enabled |
| `engine.continuation.restore_timeout` | `ORK_CONTINUATION_RESTORE_TIMEOUT` | `1h` | `ork` | how long a run that carried on waits for object storage to return its saved state before it fails `RUN_STATE_UNAVAILABLE`, explicitly. Each read is retried with a backoff doubling from 1 s to at most 1 minute, and a retry that would start past the timeout is not made, so the run stops at its last read inside the window — up to one backoff early (31 s into a 1m timeout, within the last minute of the default hour). 1m to 8h, and its worst-case history — about `128 + 3 per 8 s` events at the default bytes (1,478 at 1h, 10,928 at 8h)— must fit in a quarter of `engine.history.max_events`; anything else is refused at boot when continuation is enabled, naming this key, `engine.continuation.bytes` and `engine.history.max_events`. Each await still open when a run carries on adds one more event to that restore (its deadline timer, recreated), which the run's history guard counts like any other |
| `engine.resume.confirm_timeout` | `ORK_RESUME_CONFIRM_TIMEOUT` | `30s` | `ork` | how long a confirmed resume waits for its run to carry on before it answers `RESUME_UNCONFIRMED` (`not_carried_on`). It also bounds how late the cluster may still apply the resume: this plus 30 s, a deadline the cluster itself enforces. A resume whose answer was lost is settled 60 s after that deadline, so keep the engine replicas' clocks within 30 s of each other, and let nothing between an engine and the cluster drop a request's deadline ("A proxy between the engines and the cluster", below). 1s to 10m, refused at boot otherwise. Read at each request |
| `engine.resume.visibility_lag_floor` | `ORK_RESUME_VISIBILITY_LAG_FLOOR` | `15s` | `ork` | how long after the last ending below a run the cluster's index of runs is trusted to show every run still open there; until then a resume of a run that started child runs is refused `STILL_STOPPING` (`children_unconfirmed`). Raise it where the cluster's index is slower. 1s to 10m, refused at boot otherwise. Read at each request |
| `engine.resume.child_wait_hint` | `ORK_RESUME_CHILD_WAIT_HINT` | `24h` | `ork` | how long a run below a run being resumed may have been open before the `STILL_STOPPING` (`child_runs_open`, `child_running`) refusal leads with ending it rather than waiting for it. 1m to 30 days, refused at boot otherwise. Read at each request |
| `engine.resume.max_seq_gap` | `ORK_RESUME_MAX_SEQ_GAP` | `4096` | `ork` | how far a run's stored events may go on above its ending before a resume is refused `STATE_UNREADABLE` (`events_above_terminal`) and asks to accept the gap (`--accept-sequence-gap`). 1 to 1,000,000, refused at boot otherwise. Read at each request |
| `engine.resume.confirm_per_run` | `ORK_RESUME_CONFIRM_PER_RUN` | `6` | `ork` | how many confirms of one run's resume each engine replica serves a minute; one past it is refused `RESUME_CHECK_UNAVAILABLE` (`throttled`). Previews are not counted. 1 to 600, refused at boot otherwise. Read at each request |
| `engine.definition_by_reference` | `ORK_DEFINITION_BY_REFERENCE` | `true` | `ork` | a top-level run whose planned definition is over the 256 KiB a run's start may carry travels by reference instead: the start carries a stub naming it, and the run copies the definition into its own history in bounded chunks, sharing the copy bound below (`engine.continuation.bytes`), of which it may take at most a quarter, compressed (2 MiB at the default); a larger one is refused at submit and at create, "split it into composed Orkflows" (`docs/DSL.md`, "How many tasks an Orkflow may declare"). Needs `engine.continuation.enabled`: an explicit `true` without it is refused at boot, naming both keys, and when neither the configuration file nor the environment sets this key it is on only where the built-in default is on and continuation is (the boot logs the effective value). A submit that needs it is refused while an `ork` process of a build that new runs start on (any process, on an unversioned fleet) runs an older release (§5, "Engine capabilities and the fleet check"). On by default from the release after the one that first had it; turn it off and wait for its runs before rolling back below that release (§4, R3) |
| `engine.snapshot_overlays` | `ORK_SNAPSHOT_OVERLAYS` | `true` | `ork` | a run that declares more than 256 rows — its tasks plus every fan-out's `max_items` — writes, for each event before its last, only the rows that changed since its last full snapshot (a snapshot overlay, `docs/STORAGE.md`), and a full snapshot at least every 64 events and whenever more than 256 rows changed; its last event's snapshot is always full. Decided per run, so a small child of a large parent keeps full snapshots. Read at submit, so a change applies to new runs. While any `ork` process polling `ork-engine-events` runs an older release (a draining build's included), or a process of a build that new runs start on does, new runs write full snapshots instead, and the engine logs why at most once a minute (§5, "Snapshot overlays"). On by default from the release after the one that first had it; turn it off and wait for its runs before rolling back below the release that has it (§4) |
| `engine.run_max_in_flight` | `ORK_RUN_MAX_IN_FLIGHT` | `500` | `ork` | the most activities, child runs and pins one run keeps pending at once; more wait `PENDING`, exactly as on a saturated pool, and dispatch resumes as running work finishes. An open pin's needs are exempt, below an absolute stop at 1,900. 16 to 1,800; anything else is refused at boot. Without it, a run above the cluster's 2,000 pending activities would stall. Read at submit, so a change applies to new runs. Raising it is allowed, but it lowers the flat-stage bound X (`engine.orkflow_max_tasks`, §5): above about 700, X is below the 4,000-task default and the boot warns |
| `engine.pin_creation_timeout` | `ORK_PIN_CREATION_TIMEOUT` | `5m` | `ork` | how long a pin waits for some pin host of its pool to have a free slot (`ORK_ORKER_MAX_PINS`) before the task whose readiness asked for it fails `PIN_UNAVAILABLE`. A duration of whole seconds, `1s` to `24h`; anything else is refused at boot, naming the key. Read at submit and carried by the run, so a change applies to new runs only: a run already accepted keeps the wait it started with, and so does a child run of it. A pool whose pin hosts are all cordoned fails a pin after about five minutes whatever this says (§5, "Removing an Orker safely: cordon and drain") |
| `engine.interruptions.lost` | `ORK_INTERRUPTIONS_LOST` | `3` | `ork` | how many times a task (or fan-out item) runs again, without spending its own attempts, after its Orker stopped answering; past it, a loss spends an own attempt. From 0 to 10; anything else is refused at boot. Pinned in each run's plan when it is submitted, so a change moves only new runs. A task's `retry.max_interruptions` lowers it, and `0` opts the task out |
| `engine.interruptions.lost_run_cap` | `ORK_INTERRUPTIONS_LOST_RUN_CAP` | `20` | `ork` | how many lost-Orker events one run survives across all its tasks before a loss spends an own attempt. From 1 to 200; pinned per run |
| `engine.interruptions.handed_back` | `ORK_INTERRUPTIONS_HANDED_BACK` | `10` | `ork` | how many times a task runs again after a stopping Orker handed it back. From 1 to 50; pinned per run |
| `engine.interruptions.never_started` | `ORK_INTERRUPTIONS_NEVER_STARTED` | `20` | `ork` | how many times a task runs again with no wait after a stopping Orker returned it before it started; past it, with a doubling back-off (`engine.interruptions.never_started_backoff`). It never fails the task. From 1 to 100; pinned per run |
| `engine.interruptions.never_started_faults` | `ORK_INTERRUPTIONS_NEVER_STARTED_FAULTS` | `5` | `ork` | how many consecutive attempts that never started because of a fault (object storage refusing the attempt's record, a drifted Orker profile, a profile contract the Orker does not serve or defines differently) a task survives before they spend its own attempts; past the first, each waits at least 45 s ("Interruption budgets", §5). From 1 to 20; pinned per run |
| `engine.interruptions.never_started_backoff` | `ORK_INTERRUPTIONS_NEVER_STARTED_BACKOFF` | `2s` | `ork` | the first wait of the never-started back-off, doubling each time up to 60 s. From `1s` to `30s`; pinned per run |
| `engine.pool_metrics.pools` | `ORK_POOL_METRICS_POOLS` | (empty) | `ork` | the pools, beside the default pool, whose backlog each replica reads for the `ork.pool.*` gauges ("A pool's backlog, as metrics"). Valid pool names, at most 64; anything else is refused at boot. A pool that answers to the default channel is the default pool and is read once |
| `engine.pool_metrics.interval` | `ORK_POOL_METRICS_INTERVAL` | `15s` | `ork` | how often each replica reads each of those pools, one cluster request per pool each time. From `5s` to `5m`; anything else is refused at boot |
| `engine.run_timeout_handler_grace` | `ORK_RUN_TIMEOUT_HANDLER_GRACE` | `10m` | `ork` | how long after a run's deadline (an Orkflow's `timeout:`, `docs/DSL.md` "Run timeout") its failure handlers may still run; at that hard end a handler still running is stopped and one not yet started never starts. A duration of whole seconds, `0s` to `24h`; `0s` starts no failure handler once the run timed out; anything else is refused at boot, naming the key. Read at submit and carried by the run, so a change applies to new runs only, and a child run carries the value its parent's submit read |
| `engine.run_pause_timeout` | `ORK_RUN_PAUSE_TIMEOUT` | `168h` | `ork` | how long a run's pause lasts when its request names no timeout; at its end a paused run that is not failing fails `RUN_PAUSE_TIMEOUT`. A duration of whole seconds, from `1m` to `engine.run_pause_timeout_max`; anything else is refused at boot, naming the key. Read at submit and carried by the run, so a change applies to new runs only, and a child run carries the value its parent's submit read. No surface can pause a run yet |
| `engine.run_pause_timeout_max` | `ORK_RUN_PAUSE_TIMEOUT_MAX` | `744h` | `ork` | the longest a run's pause may last, whatever its request asks. A duration of whole seconds, from `1m` to `744h`; a deployment may lower it, never raise it, and boot refuses a default above it: lowering it below `168h` needs `engine.run_pause_timeout` set too, at most the new maximum. Read at submit and carried by the run, as `engine.run_pause_timeout` is |
| `engine.concurrency.max_entries` | `ORK_CONCURRENCY_MAX_ENTRIES` | `500` | `ork` | how many runs and tasks one key's gate holds or queues; a new arrival past it is refused. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.max_tombstones` | `ORK_CONCURRENCY_MAX_TOMBSTONES` | `1000` | `ork` | how many released slots one gate fences against late acquires; above it the oldest is dropped and the gate checks new holders. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.max_labels` | `ORK_CONCURRENCY_MAX_LABELS` | `32` | `ork` | how many distinct limit templates one gate labels its metrics with; the rest are `_other`. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.acquire_timeout` | `ORK_CONCURRENCY_ACQUIRE_TIMEOUT` | `2m` | `ork` | how long a run keeps asking its gate before it ends unavailable. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.clock_grace` | `ORK_CONCURRENCY_CLOCK_GRACE` | `1m` | `ork` | how far an acquire's clock may trail the gate's before it is fenced as stale. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.tombstone_margin` | `ORK_CONCURRENCY_TOMBSTONE_MARGIN` | `1m` | `ork` | how much longer than an acquire can live a released slot stays fenced. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.verify_min_age` | `ORK_CONCURRENCY_VERIFY_MIN_AGE` | `10s` | `ork` | how old a holder is before a full key checks whether it still runs. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.verify_debounce` | `ORK_CONCURRENCY_VERIFY_DEBOUNCE` | `5s` | `ork` | the shortest time between two checks of one gate. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.verify_await` | `ORK_CONCURRENCY_VERIFY_AWAIT` | `10s` | `ork` | how long an acquire on a full key waits for that check. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.verify_parallel` | `ORK_CONCURRENCY_VERIFY_PARALLEL` | `16` | `ork` | how many runs one check describes at once. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.verify_batch` | `ORK_CONCURRENCY_VERIFY_BATCH` | `64` | `ork` | how many runs one check call describes. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.supersede_batch` | `ORK_CONCURRENCY_SUPERSEDE_BATCH` | `50` | `ork` | how many runs a key's gate tells at once that `cancel_oldest` or `replace` superseded them; the rest are told as those are done. Decided when a key's gate starts and kept by it until it closes. |
| `engine.concurrency.verify_timeout` | `ORK_CONCURRENCY_VERIFY_TIMEOUT` | `30s` | `ork` | how long one check call may take. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.task_ack_grace` | `ORK_CONCURRENCY_TASK_ACK_GRACE` | `2m` | `ork` | how long an entry whose run has not recorded it yet is left alone. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.task_confirm_batch` | `ORK_CONCURRENCY_TASK_CONFIRM_BATCH` | `8` | `ork` | how many such entries one check releases. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.stalled_after` | `ORK_CONCURRENCY_STALLED_AFTER` | `10m` | `ork` | how long a holder's run may fail its workflow tasks before it is reported stalled. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.holder_sweep_interval` | `ORK_CONCURRENCY_HOLDER_SWEEP_INTERVAL` | `10m` | `ork` | how often a gate with holders checks them all. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.grant_backoff_min` | `ORK_CONCURRENCY_GRANT_BACKOFF_MIN` | `1s` | `ork` | the first wait before a gate resends a grant it could not deliver. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.grant_backoff_max` | `ORK_CONCURRENCY_GRANT_BACKOFF_MAX` | `30s` | `ork` | the longest such wait. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.rebuild_page_timeout` | `ORK_CONCURRENCY_REBUILD_PAGE_TIMEOUT` | `30s` | `ork` | how long one page of a gate's rebuild listing may take. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.rebuild_settle` | `ORK_CONCURRENCY_REBUILD_SETTLE` | `30s` | `ork` | how long a gate that restarted uncleanly grants nothing after its rebuild. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.rebuild_backoff_min` | `ORK_CONCURRENCY_REBUILD_BACKOFF_MIN` | `1s` | `ork` | the first wait before a failed rebuild is tried again. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.rebuild_backoff_max` | `ORK_CONCURRENCY_REBUILD_BACKOFF_MAX` | `5m` | `ork` | the longest such wait. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.rebuild_timeout` | `ORK_CONCURRENCY_REBUILD_TIMEOUT` | `10m` | `ork` | how long a rebuild keeps failing before the gate is reported failing. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.freeze_timeout` | `ORK_CONCURRENCY_FREEZE_TIMEOUT` | `1m` | `ork` | how long a reset may hold a gate frozen. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.freeze_margin` | `ORK_CONCURRENCY_FREEZE_MARGIN` | `20s` | `ork` | how long before such a freeze ends a reset no longer takes effect; below `freeze_timeout`. Allow for the engines' clocks differing from the cluster's. Read at boot |
| `engine.concurrency.reset_audit_window` | `ORK_CONCURRENCY_RESET_AUDIT_WINDOW` | `24h` | `ork` | how long a reset's request may act or be asked about, counted from when it was issued; an older one is refused. Above `freeze_timeout` and ten minutes. The cluster keeps a finished execution at least this long plus five minutes (§5, "Ops notes", idempotency keys). Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.reset_incomplete_after` | `ORK_CONCURRENCY_RESET_INCOMPLETE_AFTER` | `15m` | `ork` | how long a reset may run before `ork.concurrency.resets_incomplete` counts it. Read at boot; every replica keeps the one census schedule's settings, updating it only when they change |
| `engine.concurrency.record_timeout` | `ORK_CONCURRENCY_RECORD_TIMEOUT` | `10s` | `ork` | how long one try at writing a reset's audit record may take; it is tried again for `rebuild_timeout`. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.drain_margin` | `ORK_CONCURRENCY_DRAIN_MARGIN` | `5s` | `ork` | how much longer than `verify_await` a gate waits for its handlers before it carries on or closes. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.gate_continue_events` | `ORK_CONCURRENCY_GATE_CONTINUE_EVENTS` | `2000` | `ork` | how many history events a gate records before it carries its state on. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.gate_continue_updates` | `ORK_CONCURRENCY_GATE_CONTINUE_UPDATES` | `500` | `ork` | how many acquires a gate answers before it carries its state on. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.gate_linger` | `ORK_CONCURRENCY_GATE_LINGER` | `5m` | `ork` | how long an empty gate waits before it closes. Decided when a key's gate starts and kept by it until it closes, so a busy key keeps the settings it started with. |
| `engine.concurrency.census_interval` | `ORK_CONCURRENCY_CENSUS_INTERVAL` | `1m` | `ork` | how often the concurrency census reads every gate. Read at boot; every replica keeps the one census schedule's settings, updating it only when they differ. |
| `engine.concurrency.census_timeout` | `ORK_CONCURRENCY_CENSUS_TIMEOUT` | `5m` | `ork` | how long one census pass may take. Read at boot; every replica keeps the one census schedule's settings, updating it only when they differ. |
| `engine.concurrency.census_max_gates` | `ORK_CONCURRENCY_CENSUS_MAX_GATES` | `2000` | `ork` | how many gates one census pass reads; the rest are reported truncated. Read at boot; every replica keeps the one census schedule's settings, updating it only when they differ. |
| `engine.concurrency.census_parallel` | `ORK_CONCURRENCY_CENSUS_PARALLEL` | `8` | `ork` | how many gates one census pass reads at once. Read at boot; every replica keeps the one census schedule's settings, updating it only when they differ. |
| `engine.concurrency.max_active_keys_per_namespace` | `ORK_CONCURRENCY_MAX_ACTIVE_KEYS_PER_NAMESPACE` | `1000` | `ork` | how many keys one namespace may hold or queue at once; a run that would open one more is refused `CONCURRENCY_KEYS_EXHAUSTED`. Checked at submit, best-effort |
| `engine.concurrency.max_queued_runs_per_namespace` | `ORK_CONCURRENCY_MAX_QUEUED_RUNS_PER_NAMESPACE` | `1000` | `ork` | how many runs one namespace may have waiting in line; a run that would queue past it is refused `CONCURRENCY_QUEUE_FULL`. Counted at submit by each replica, best-effort |
| `engine.concurrency.max_limits_per_orkflow` | `ORK_CONCURRENCY_MAX_LIMITS_PER_ORKFLOW` | `32` | `ork` | how many concurrency limits one Orkflow may declare; more are refused at validate, create and plan |
| `engine.concurrency.max_run_slot_entries` | `ORK_CONCURRENCY_MAX_RUN_SLOT_ENTRIES` | `64` | `ork` | how many slots one run's limits may hold or wait for at once; an Orkflow whose limits could take more is refused at validate, create and plan. At most `engine.concurrency.max_entries` |
| `engine.concurrency.per_slot_bytes` | `ORK_CONCURRENCY_PER_SLOT_BYTES` | `2 KiB` | `ork` | how much history one slot's record costs a run, which its history reserve counts. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.default_queue_timeout` | `ORK_CONCURRENCY_DEFAULT_QUEUE_TIMEOUT` | `2h` | `ork` | how long a run waits in line when its limit names no `queue_timeout`. Within `min_queue_timeout` and `max_queue_timeout`. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.min_queue_timeout` | `ORK_CONCURRENCY_MIN_QUEUE_TIMEOUT` | `10s` | `ork` | the shortest `queue_timeout` a limit may declare; shorter is refused at validate |
| `engine.concurrency.max_queue_timeout` | `ORK_CONCURRENCY_MAX_QUEUE_TIMEOUT` | `168h` | `ork` | the longest `queue_timeout` a limit may declare; longer is refused at validate |
| `engine.concurrency.acquire_backoff_min` | `ORK_CONCURRENCY_ACQUIRE_BACKOFF_MIN` | `200ms` | `ork` | the first wait before a run asks a busy gate again. Below `acquire_timeout`. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.acquire_backoff_max` | `ORK_CONCURRENCY_ACQUIRE_BACKOFF_MAX` | `10s` | `ork` | the longest such wait. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.requeue_interval` | `ORK_CONCURRENCY_REQUEUE_INTERVAL` | `1m` | `ork` | how often a waiting run asks its gate again to keep its place. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.requeue_backoff_factor` | `ORK_CONCURRENCY_REQUEUE_BACKOFF_FACTOR` | `2` | `ork` | how much that interval grows each time, up to `requeue_interval_max`. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.requeue_interval_max` | `ORK_CONCURRENCY_REQUEUE_INTERVAL_MAX` | `15m` | `ork` | the longest interval between two such asks. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.retry_after` | `ORK_CONCURRENCY_RETRY_AFTER` | `1m` | `ork` | the `Retry-After` a trigger answers with when it is refused `MAX_RUNNING_REACHED` while runs wait in line |
| `engine.concurrency.fire_unavailable_retry` | `ORK_CONCURRENCY_FIRE_UNAVAILABLE_RETRY` | `5m` | `ork` | how long a schedule's fire asks again while its concurrency limit cannot be checked, before it completes `FIRE_CONCURRENCY_UNAVAILABLE` without a run; pinned per fire |
| `engine.concurrency.event_holders_shown` | `ORK_CONCURRENCY_EVENT_HOLDERS_SHOWN` | `5` | `ork` | how many holders a `RUN_QUEUED` event names. At most `api_holders_shown`. Read at boot and pinned into each run's plan at submit, so a change applies to new runs only |
| `engine.concurrency.api_holders_shown` | `ORK_CONCURRENCY_API_HOLDERS_SHOWN` | `10` | `ork` | how many holders `GetRun` names for a waiting run, and for how many of a run's composed tasks it asks where a waiting child run stands |
| `engine.runs.force_cancel_grace` | `ORK_FORCE_CANCEL_GRACE` | `1m` | `ork` | how long a run a force cancel asked to cancel is given before it is ended for making no progress, and the least a request may ask; never less than the run's longest task cancellation grace plus 30 s. At least `30s`. Pinned into each force cancel |
| `engine.runs.max_force_cancel_grace` | `ORK_MAX_FORCE_CANCEL_GRACE` | `10m` | `ork` | the longest grace a force cancel may ask. At least `force_cancel_grace` |
| `engine.runs.force_cancel_ceiling` | `ORK_FORCE_CANCEL_CEILING` | `30m` | `ork` | how long a run that keeps making progress is waited for before it is ended anyway, its record saying so; looked at as each grace ends. At least `max_force_cancel_grace`, at most `24h` and 500 times `force_cancel_grace`. Pinned into each force cancel |
| `engine.runs.force_cancel_record_timeout` | `ORK_FORCE_CANCEL_RECORD_TIMEOUT` | `10s` | `ork` | how long one try of a force cancel's step may take. Between `1s` and `1m` |
| `engine.runs.force_cancel_scan_events` | `ORK_FORCE_CANCEL_SCAN_EVENTS` | `2000` | `ork` | how many of a run's newest history events a force cancel reads to see whether it made progress; more than that since is progress. Between 1 and 20000 |
| `engine.runs.force_cancel_page_size` | `ORK_FORCE_CANCEL_PAGE_SIZE` | `250` | `ork` | how many of them it reads at a time. Between 1 and 1000 |
| `engine.runs.force_cancel_execution_timeout` | `ORK_FORCE_CANCEL_EXECUTION_TIMEOUT` | *(derived from the settings above)* | `ork` | how long a force cancel may take in all: unless set, long enough that a force cancel always ends by itself: its graces and its ceiling, as long again (at least 10 minutes) for what an ended run still needs, and every step with all its tries failing, about 3h5m at the defaults. An explicit value below that is refused at boot, and raised for a run whose tasks need a longer grace |
| `engine.runs.force_cancel_attach_progress_slack` | `ORK_FORCE_CANCEL_ATTACH_PROGRESS_SLACK` | `1m` | `ork` | how long past its grace and ceiling another request's force cancel of the same run is still joined rather than superseded |
| `engine.runs.force_cancel_cascade_max` | `ORK_FORCE_CANCEL_CASCADE_MAX` | `200` | `ork` | how many runs one cascade force-cancels, at most 300; the rest are left to their parents' cancel, and said |
| `engine.runs.force_cancel_cascade_scan` | `ORK_FORCE_CANCEL_CASCADE_SCAN` | `1000` | `ork` | how many open runs one search below a run reads |
| `engine.runs.force_cancel_cascade_walk_scan` | `ORK_FORCE_CANCEL_CASCADE_WALK_SCAN` | `2000` | `ork` | how many closed runs that search reads, only to look below them |
| `engine.runs.force_cancel_cascade_batch` | `ORK_FORCE_CANCEL_CASCADE_BATCH` | `50` | `ork` | how many runs one of its queries names, at most 100 |
| `engine.runs.force_cancel_cascade_starts_per_task` | `ORK_FORCE_CANCEL_CASCADE_STARTS_PER_TASK` | `25` | `ork` | how many force cancels a cascade starts at once, at most 100 |
| `engine.runs.force_cancel_cascade_poll` | `ORK_FORCE_CANCEL_CASCADE_POLL` | `10s` | `ork` | how often a cascade looks at a run it waits for, 1s to 1m |
| `engine.runs.force_cancel_cascade_list_timeout` | `ORK_FORCE_CANCEL_CASCADE_LIST_TIMEOUT` | `30s` | `ork` | how long one search may take, 1s to 1m |
| `engine.runs.force_cancel_cascade_settle_slack` | `ORK_FORCE_CANCEL_CASCADE_SETTLE_SLACK` | `30s` | `ork` | how long past `max_force_cancel_grace` runs left to their parents' cancel are waited for, at most 10m |
| `engine.runs.bulk_cancel_default_max` | `ORK_BULK_CANCEL_DEFAULT_MAX` | `100` | `ork` | how many runs a bulk cancel preview (`orkctl run cancel -F`) lists when it names no `--max`. At most `bulk_cancel_max` |
| `engine.runs.bulk_cancel_max` | `ORK_BULK_CANCEL_MAX` | `500` | `ork` | the most runs one bulk cancel may list or act on; more is refused `BULK_CANCEL_TOO_MANY` |
| `engine.runs.bulk_cancel_scan_factor` | `ORK_BULK_CANCEL_SCAN_FACTOR` | `4` | `ork` | a preview reads at most this many times its `max_runs` open runs, child runs included, and then says it was cut short |
| `engine.runs.bulk_cancel_parallel` | `ORK_BULK_CANCEL_PARALLEL` | `8` | `ork` | how many runs a bulk cancel confirm asks to cancel at once |
| `engine.runs.bulk_cancel_list_timeout` | `ORK_BULK_CANCEL_LIST_TIMEOUT` | `20s` | `ork` | how long a bulk cancel's listing may take; past it the preview says it was cut short |
| `engine.runs.bulk_cancel_timeout` | `ORK_BULK_CANCEL_TIMEOUT` | `1m` | `ork` | how long a bulk cancel confirm asks runs to cancel; a run it has not reached by then is reported `not_reached` |
| `engine.compose_max_depth` | `ORK_COMPOSE_MAX_DEPTH` | `4` | `ork` | how many levels of child runs one run may start (a run is level 0). Lowers the built-in ceiling of 4, never raises it; checked at validate and create, and again at submit, so lowering it refuses new runs of an Orkflow created under the old value |
| `engine.cache_max_ttl` | `ORK_CACHE_MAX_TTL` | `168h` | `ork` | the oldest memoized result a cached task (`cache:`) may reuse, measured from when it was committed; caps every task's `ttl_seconds`, and bounds a task that sets none. At least 1s. Read at submit, so a change applies to new runs |
| `engine.limits.values_max_bytes` | `ORK_VALUES_MAX_BYTES` | `256 KiB` | `ork` | contract limit: the largest `values.json` an activity may write. Resolved at submit and pinned into the run's plan, so every attempt of a run enforces the same number |
| `engine.limits.artifact_max_count` | `ORK_ARTIFACT_MAX_COUNT` | `256` | `ork` | contract limit: output artifacts per attempt |
| `engine.limits.artifact_max_bytes` | `ORK_ARTIFACT_MAX_BYTES` | `5 GiB` | `ork` | contract limit: bytes per output artifact |
| `engine.limits.log_max_bytes` | `ORK_LOG_MAX_BYTES` | `16 MiB` | `ork` | contract limit: durable `stdout.log`/`stderr.log` per stream per attempt. Distinct from `ORK_ORKER_LOG_MAX_BYTES`, which bounds the Orker's *live* stream |
| `engine.limits.commit_max_bytes` | `ORK_COMMIT_MAX_BYTES` | `4 MiB` | `ork` | contract limit: the serialized `ActivityCommit`. The Orker bounds the projected commit against this *before* uploading a byte |
| `engine.limits.transfer_budget_seconds` | `ORK_TRANSFER_BUDGET_SECONDS` | *(derived)* | `ork` | data-transfer slack inside `StartToCloseTimeout`. Unset derives `max(300, artifact_max_count × artifact_max_bytes ÷ floor throughput)`. An operator who knows their storage sets it directly |
| `engine.limits.floor_throughput_bytes_per_sec` | `ORK_FLOOR_THROUGHPUT_BYTES_PER_SEC` | `10 MiB/s` | `ork` | the denominator of that derivation. Only read when `ORK_TRANSFER_BUDGET_SECONDS` is unset |
| `storage.backend` | `ORK_ARTIFACT_BACKEND` | `local` | **both** | where artifacts, the run archive and task logs live. **A replicated deployment must set `s3`** — `local` is a directory on the host, so each replica and each Orker would keep its own (§0) |
| `engine.cleanup.enabled` | `ORK_CLEANUP_ENABLED` | `false` | `ork` | enables active per-namespace run retention: retires each finished run at its own namespace's run retention and reclaims its run-scoped logs and completion commits. Default-off because it deletes durable data; when off, every run is kept for the deployment maximum plus `ORK_CLEANUP_RETENTION_BUFFER` regardless of any namespace's own value |
| `engine.cleanup.interval` | `ORK_CLEANUP_INTERVAL` | `1h` | `ork` | interval between cleanup scans; the first scan runs when the worker starts. Also the archive sweep's interval, and how long a run has been closed before the sweep looks at it, with cleanup on or off ("The archive sweep", below) |
| `engine.cleanup.retention_buffer` | `ORK_CLEANUP_RETENTION_BUFFER` | `24h` | `ork` | the enforcement margin: how far past the deployment maximum run retention the underlying (never user-facing) backstop TTL sits, so it can never be what actually retires a run. The maximum plus this margin is also how long a run with no archive survives an object-storage outage ("The archive sweep", below) |
| `engine.cleanup.batch_size` | `ORK_CLEANUP_BATCH_SIZE` | `100` | `ork` | maximum eligible runs checked in one cleanup iteration; a full iteration starts the next one at once (a backlog drains without waiting for the interval). Also the archive sweep's listing page size |
| `engine.cleanup.artifact_gc` | `ORK_CLEANUP_ARTIFACT_GC` | `dry_run` | `ork` | the artifact GC, which runs only with cleanup: `off` (retirement releases a run's markers, as before), `dry_run` (decides and reports, deletes nothing; retirement keeps a run's markers and run-objects list for the GC) or `delete`; any other value refuses the boot (`docs/STORAGE.md`, "Reclaiming space") |
| `engine.cleanup.artifact_gc_grace` | `ORK_CLEANUP_ARTIFACT_GC_GRACE` | `1h` | `ork` | how long a retirement stands, on the store's clock, before the GC counts it, and the margin over its low-water mark; at least `10m`, else the boot is refused |
| `engine.cleanup.artifact_gc_batch` | `ORK_CLEANUP_ARTIFACT_GC_BATCH` | `1000` | `ork` | how many objects one GC pass examines |
| `storage.dir` | `ORK_ARTIFACT_DIR` | `./.data/artifacts` | both | filesystem root for the `local` backend; ignored under `s3` |
| `storage.s3.endpoint` | `ORK_S3_ENDPOINT` | `http://localhost:9000` | both | S3-compatible endpoint. `ork` reads orkflow definitions from S3 whatever `ORK_ARTIFACT_BACKEND` says, so this one is never optional for the engine |
| `storage.s3.region` | `ORK_S3_REGION` | `us-east-1` | both | — |
| `storage.s3.bucket` | `ORK_S3_BUCKET` | `orkstack-artifacts` | both | one bucket holds definitions, artifacts, archived runs and task logs |
| `storage.s3.access_key` | `ORK_S3_ACCESS_KEY` | *(empty)* | both | set with `storage.s3.secret_key`; with neither set, the default credential chain signs, such as an instance or pod role ("The object store's credentials"). Half a key stops the boot |
| `storage.s3.secret_key` | `ORK_S3_SECRET_KEY` | *(empty)* | both | as above |
| `storage.s3.session_token` | `ORK_S3_SESSION_TOKEN` | *(empty)* | both | for a temporary key; set with both keys, never alone |
| `storage.s3.path_style` | `ORK_S3_PATH_STYLE` | `true` | both | path-style addressing; the dev store needs it, AWS S3 does not |
| `engine.stats_cache_ttl` | `ORK_STATS_CACHE_TTL` | `5s` | `ork` | how long one `GetStats`, `GetFailureBreakdown`, `GetFlakeIndex` or `GetCacheStats` answer is reused; `0` switches the cache off (`docs/STATS.md`) |
| `engine.usage_cache_ttl` | `ORK_USAGE_CACHE_TTL` | `5m` | `ork` | how long one usage measurement (`orkctl stats usage`, the dashboard Usage section, and an enforced budget's admission check) is reused; `0` switches the cache off, which makes every submit into an enforced namespace measure (`docs/STATS.md`, "Usage") |
| `telemetry.log_format` | `ORK_LOG_FORMAT` | `text` | both | process log encoding: `text` or `json` |
| `telemetry.log_level` | `ORK_LOG_LEVEL` | `info` | both | minimum process log level: `debug`, `info`, `warn`, `error` |
| `telemetry.admin_addr` | `ORK_ADMIN_ADDR` | *(empty = no listener)* | both | serves `/healthz`, `/readyz`, `/metrics` (only with the `prometheus` metrics exporter) and `/debug/pprof/` (only with `ORK_PPROF_ENABLED`). Never the API port — see §7. Port `0` takes a free port; the boot log's `admin listener ready` line names the address bound (`addr=`) |
| `telemetry.admin_allowed_hosts` | `ORK_ADMIN_ALLOWED_HOSTS` | *(empty)* | both | comma-separated names the admin listener answers to in a request's `Host` header, besides the ones every OrkStack listener admits: an IP address, `localhost` and every name under it, a name without a dot, and the host `ORK_ADMIN_ADDR` names. The grammar is `engine.allowed_hosts`'s, and an entry it refuses stops the boot of either binary. Any other `Host` is refused `403`, so a page that rebinds a public name to the listener cannot read `/metrics` or a profile. List the name a scraper dials when it has a dot: a Prometheus static target such as `host.docker.internal`, or a Service name (§ "The API listener's bounds") |
| `telemetry.pprof_enabled` | `ORK_PPROF_ENABLED` | `false` | both | mounts `net/http/pprof` on the admin listener. Off by default: an Orker's heap holds resolved secret bytes |
| `telemetry.high_cardinality` | `ORK_TELEMETRY_HIGH_CARDINALITY` | `false` | both | adds `ork.run_id`/`ork.task_id`/`ork.orkflow.name`/`ork.orkflow.version` labels to `ork_*` metrics — see §7, "High-cardinality labels" |
| `telemetry.orkflow_label` | `ORK_TELEMETRY_ORKFLOW_LABEL` | `true` | ork | puts `ork.orkflow.name` on `ork.runs`, `ork.tasks`, `ork.run.duration` and `ork.runs.refused`; never on a task duration or an Orker's metric (§7, "The Orkflow label") |
| `telemetry.trust_inbound_trace` | `ORK_TELEMETRY_TRUST_INBOUND_TRACE` | `false` | ork | whether an API request joins the trace its caller sends (`traceparent`, `tracestate`), with the caller's sampling decision and baggage. Off, a request starts a trace of its own, linked to the caller's; see §7, "Traces" |
| `telemetry.object_labels` | `ORK_TELEMETRY_OBJECT_LABELS` | `false` | ork | puts a schedule's name (`ork.schedule`) on the schedule metrics and a webhook's id (`ork.webhook.id`) on the webhook metrics; each name is a series of its own, bounded by `telemetry.metric_cardinality_limit` |
| `telemetry.metric_cardinality_limit` | `ORK_TELEMETRY_METRIC_CARDINALITY_LIMIT` | `2000` | both | the most series one instrument keeps; past it new series fold into one marked `otel.metric.overflow="true"` (§7, "The Orkflow label") |
| `telemetry.census_requests_per_minute` | `ORK_TELEMETRY_CENSUS_REQUESTS_PER_MINUTE` | `60` | ork | each engine replica's budget of census requests (§7, "Censuses") |
| `orker.task_log_export` | `ORK_ORKER_TASK_LOG_EXPORT` | `false` | `orker` | exports every task stdout/stderr line as an OTel log record. Requires `OTEL_LOGS_EXPORTER=otlp` — see §7, "Task logs" |
| `telemetry.service_name` | `OTEL_SERVICE_NAME` | `ork` / `orker` | both | `service.name` on every signal — the standard OpenTelemetry variable, not `ORK_`-prefixed, honored verbatim (§7) |
| `telemetry.resource_attributes` | `OTEL_RESOURCE_ATTRIBUTES` | *(empty)* | both | standard resource attributes; overrides OrkStack's own attributes value-for-value, except the process identity (`service.instance.id`, `ork.component`, `ork.deployment`, `ork.orker_id`), which it never overrides (§7, "Process identity") |
| `telemetry.exporters.metrics` | `OTEL_METRICS_EXPORTER` | `none` | both | comma list of `prometheus`, `otlp`, `none`. `prometheus` requires `ORK_ADMIN_ADDR` |
| `telemetry.exporters.traces` | `OTEL_TRACES_EXPORTER` | `none` | both | `otlp` or `none`. `otlp` wires the Orkflow's spans end to end — see §7, "Traces" |
| `telemetry.sampler.name` | `OTEL_TRACES_SAMPLER` | *(SDK default: `parentbased_always_on`)* | both | standard OpenTelemetry sampler selector, honored verbatim by the SDK — see §7, "Traces" |
| `telemetry.sampler.arg` | `OTEL_TRACES_SAMPLER_ARG` | *(SDK default)* | both | the chosen sampler's argument, e.g. a ratio for `traceidratio` — see §7, "Traces" |
| — | `OTEL_PROPAGATORS` | *(not read)* | both | a trace travels as W3C trace context whatever this says: between OrkStack's own processes with baggage, and from a caller as §7, "Traces", states |
| `telemetry.exporters.logs` | `OTEL_LOGS_EXPORTER` | `none` | both | `otlp` or `none`. Also forwards the process's own log lines, including the Temporal SDK's |
| `telemetry.otlp.{endpoint,protocol,headers,timeout,certificate}`, `telemetry.otlp.{traces,metrics,logs}.{endpoint,headers}` | `OTEL_EXPORTER_OTLP_ENDPOINT`, `_PROTOCOL`, `_HEADERS`, `_TIMEOUT`, `_CERTIFICATE`, and the per-signal `OTEL_EXPORTER_OTLP_{LOGS,METRICS,TRACES}_*` | *(SDK defaults)* | both | standard OTLP exporter configuration, honored verbatim by the SDK — recipes in §7. Only `http/protobuf` is supported for `_PROTOCOL` |
| `telemetry.batch.metric_export_interval` | `OTEL_METRIC_EXPORT_INTERVAL` | *(SDK default)* | both | the metric export interval |
| environment only | `OTEL_BSP_*`, `OTEL_BLRP_*` | *(SDK defaults)* | both | batch/backpressure bounds on the span and log processors; a record that cannot be queued is dropped, never waited for. **Environment only** — no config file key exists for these |
| `telemetry.sinks:` | `ORK_TELEMETRY_SINKS` | *(empty)* | both | YAML table of named OTLP destinations a namespace may select by name, in place of the deployment's single `OTEL_*` environment — see §7, "Named sinks" |
| `providers:` | `ORK_PROVIDERS` | *(empty)* | both | YAML table of the deployment's credential and secret providers, by name; set identically on `ork` and `orker`; holds no secret; an unknown type or key refuses boot — see [PROVIDERS.md](./PROVIDERS.md) |
| `orker.engine.url` | `ORK_ORKER_ENGINE_URL` | *(empty)* | `orker` | the engine's API this Orker reaches as itself, `https` or a loopback `http`; empty, it reaches none and supports no identity — see [AUTHENTICATION.md](./AUTHENTICATION.md) |
| `orker.engine.ca_file` | `ORK_ORKER_ENGINE_CA_FILE` | *(empty)* | `orker` | PEM roots the engine's certificate is verified against, in place of the system's |
| `orker.engine.auth.method` | `ORK_ORKER_ENGINE_AUTH_METHOD` | *(empty)* | `orker` | `token_file`, `service_account` or `mtls`: how the Orker authenticates; required with `orker.engine.url` |
| `orker.engine.auth.service_account` | `ORK_ORKER_ENGINE_AUTH_SERVICE_ACCOUNT` | *(empty)* | `orker` | the service account the Orker signs each request as, with `orker.engine.auth.key_file` its PEM private key (`service_account`); `orker.engine.url` is then the deployment's public URL |
| `orker.engine.auth.attestor` | `ORK_ORKER_ENGINE_AUTH_ATTESTOR` | *(empty)* | `orker` | `kubernetes` or `spiffe` when `orker.engine.auth.token_file` holds that attestor's own token (a projected service-account token, a SPIRE JWT-SVID): the Orker refuses to start when the engine names another attestor for it, or refuses it at its pool, and warns of a token that lives longer than 10 minutes. Only with the `token_file` method. A setting every Orker of a pool shares — see [AUTHENTICATION.md](./AUTHENTICATION.md), "Attested Orkers" |
| `orker.engine.auth.token_file` | `ORK_ORKER_ENGINE_AUTH_TOKEN_FILE` | *(empty)* | `orker` | a file holding the Orker's token, read at every request (`token_file`) |
| `orker.engine.auth.cert_file`, `orker.engine.auth.key_file` | `ORK_ORKER_ENGINE_AUTH_CERT_FILE`, `ORK_ORKER_ENGINE_AUTH_KEY_FILE` | *(empty)* | `orker` | the Orker's PEM client certificate and key (`mtls`); `key_file` alone is the service account's private key (`service_account`) |
| `orker.identity.dir` | `ORK_ORKER_IDENTITY_DIR` | `auto` | `orker` | where identity token and credential files are made. `auto` takes the first of `$XDG_RUNTIME_DIR/orkstack` and `/dev/shm/orkstack-<uid>` that is memory-backed, the Orker's own at `0700` and readable from a container, else the work root, logged at warning; `memory` takes the same and never the work root: an Orker that finds none serves no task identity (`DescribeOrker` says "no memory-backed identity storage", so a submit refuses a run that holds one on a pool of such Orkers) and hosts no service; `workroot` is always the work root; an absolute path must exist, and one that is not memory-backed is used and warned of at every boot. At each use the directory is held to the boot's checks again (the Orker's own, `0700`, no link, and for `auto` memory-backed), so nothing another user put where it was is ever written to. A directory `auto` chose that the host removed, such as a sweep of `/dev/shm`, is made again at its next use, under those checks bar the container probe, and logged at warning; where its parent is gone too (a logout that removed `$XDG_RUNTIME_DIR` itself) or is no longer memory-backed, the attempt fails `WORKDIR_FAILED` until the Orker restarts, and nothing moves to disk. An explicit path is never made. `DescribeOrker` reports `memory` or `disk`, or nothing when `memory` found none — see [TASK_IDENTITY.md](./TASK_IDENTITY.md) |
| `orker.secrets.dir` | `ORK_ORKER_SECRETS_DIR` | `memory` | `orker` | where an attempt's secrets are written, never on disk and never in identity storage's directory: `<root>/<orker-id>/<attempt>/secrets`, the attempt's directory at `0700`. `memory` takes the first of `$XDG_RUNTIME_DIR/orkstack-secrets` and `/dev/shm/orkstack-secrets-<uid>` that is memory-backed, the Orker's own at `0700` and readable from a container; an Orker that finds neither still starts, logs it at warning and says "no memory-backed secrets storage" in `DescribeOrker` (`secretsStorageUnavailableReason` of `orkctl orker get ID -j`), and a task that names a secret fails `SECRETS_STORAGE_UNAVAILABLE` there, not retried, checked only after the commit and memo lookups, so a committed result or a memo hit is never refused for it. A probe that could not run, because the container runtime did not answer, refuses the start rather than reading as none. An absolute path must exist, be tmpfs or ramfs, the Orker's own at `0700` under no ancestor another user could replace it through, and readable from a container, or the Orker refuses to start. Never the work root. At each use the root is held to those checks again, a `memory` root the host cleared is made again, and the boot logs the root it chose (`secrets storage`) and clears what a killed attempt left under its `<orker-id>` |
| `orker.identity.setup_budget` | `ORK_ORKER_IDENTITY_SETUP_BUDGET` | `2m` | `orker` | how long an attempt asks for its first identity tokens before it fails with the last answer's reason; from `orker.identity.retry_min` to `1h` |
| `orker.identity.retry_min` | `ORK_ORKER_IDENTITY_RETRY_MIN` | `5s` | `orker` | the first retry's least delay when a mint could not be asked: the n-th delay is drawn between half of `retry_min` doubled n times and that, capped at a minute (5–10 s, 10–20, 20–40, 30–60); `100ms` to `1m` |
| `orker.identity.max_concurrent` | `ORK_ORKER_IDENTITY_MAX_CONCURRENT` | `8` | `orker` | how many mints this Orker has in flight at once; `1` to `256` |
| `orker.identity.max_clock_skew` | `ORK_ORKER_IDENTITY_MAX_CLOCK_SKEW` | `2m` | `orker` | how far the engine's `issued_at` may be from this Orker's clock; above it the attempt fails `IDENTITY_CLOCK_SKEW` and writes no token, and above 30 s it is logged; three such mints in a row clear the Orker's identity support until the engine's answers' `Date` header agrees with its clock again — a proxy in front of the engine that sets its own `Date` must keep its clock in sync, or the engine be reached directly; `1s` to `1h` |
| `orker.providers.call_timeout` | `ORK_ORKER_PROVIDERS_CALL_TIMEOUT` | `15s` | `orker` | how long one call to a provider may take before it is asked again, within `orker.identity.setup_budget` before the container starts; `1s` to `5m` — see [PROVIDERS.md](./PROVIDERS.md) |
| `orker.providers.max_concurrent` | `ORK_ORKER_PROVIDERS_MAX_CONCURRENT` | `8` | `orker` | how many calls this Orker has in flight to one provider at once; waiting counts against the setup budget; `1` to `256` |
| `orker.log.mask_grace` | `ORK_ORKER_LOG_MASK_GRACE` | `5m` | `orker` | how long a refreshed identity token stays masked in the task's logs after it has expired, since a process may hold and print it until then; `0` to `24h` |
| `auth.mode` | `ORK_AUTH_MODE` | `asserted` | `ork` | `asserted`, `observe` or `enforce`: who a request is from, and whether a permission is required — see [AUTHENTICATION.md](./AUTHENTICATION.md) |
| `auth.public_url` | `ORK_AUTH_PUBLIC_URL` | *(empty)* | `ork` | the URL callers reach the API at, a scheme and host alone: service-account and break-glass assertions name it as their audience, and sign-in redirects to it; `https` when an issuer offers sign-in, except on a loopback host |
| `auth.issuers:` | `ORK_AUTH_ISSUERS` | *(empty)* | `ork` | YAML table of the trusted issuers whose JWTs the engine accepts: in the file, one entry by name under `auth.issuers`; in the environment, the same table under a top-level `issuers:`; an entry marked `attests: kubernetes` or `spiffe` authenticates Orkers by their attestor's token — see [AUTHENTICATION.md](./AUTHENTICATION.md#attested-orkers) |
| `auth.admins` | `ORK_AUTH_ADMINS` | *(empty)* | `ork` | subjects that hold `admin` at the deployment whatever the access document says (`user:…`, `group:…`, `service:…`) |
| `auth.orkers:` | `ORK_AUTH_ORKERS` | *(empty)* | `ork` | entries of a `subject` and a `pool`, optionally `orker_ids: any` or `attested: kubernetes` / `spiffe` (the subject must then be that attestor's, see [AUTHENTICATION.md](./AUTHENTICATION.md)): each subject holds the `orker` role at that pool by configuration, whatever the access document says — see [ACCESS.md](./ACCESS.md) |
| `auth.orker_attestation` | `ORK_AUTH_ORKER_ATTESTATION` | `off` | `ork` | `off`, `observe` or `enforce`: whether a pool an `auth.orkers` entry marks `attested:` refuses its Orker-only permissions (mint, commit, payload key, event-source host) to an Orker that is not attested by that entry's kind (`enforce`), only counts and reports it (`observe`), or neither. `observe` needs `auth.mode` `observe` or `enforce`, and `enforce` needs `auth.mode: enforce`; the engine refuses to start otherwise — see [AUTHENTICATION.md](./AUTHENTICATION.md), "Attested Orkers" |
| `auth.break_glass_key_file` | `ORK_AUTH_BREAK_GLASS_KEY_FILE` | *(empty)* | `ork` | a PEM public key whose request-bound assertions authenticate as `serviceaccount:break-glass`; break-glass is off when unset |
| `auth.signin.key_files` | `ORK_AUTH_SIGNIN_KEY_FILES` | *(empty)* | `ork` | files of exactly 32 random bytes: the first seals the sign-in cookie and records, every one opens; required when an issuer offers sign-in (`login:`) — see [AUTHENTICATION.md](./AUTHENTICATION.md), "Sign-in for the web UI" |
| `auth.signin.max_age` | `ORK_AUTH_SIGNIN_MAX_AGE` | `12h` | `ork` | how long a sign-in lasts from when it was made; never extended |
| `auth.signin.idle_timeout` | `ORK_AUTH_SIGNIN_IDLE_TIMEOUT` | `1h` | `ork` | a sign-in ends when it has not been refreshed for this long |
| `auth.signin.revalidate_interval` | `ORK_AUTH_SIGNIN_REVALIDATE_INTERVAL` | `10m` | `ork` | how often a sign-in is revalidated with its issuer; a request under one past it is refused `SIGNIN_STALE` until the page refreshes it |
| `auth.clock_skew` | `ORK_AUTH_CLOCK_SKEW` | `1m` | `ork` | leeway a token's expiry, not-before and issued-at get against this engine's clock |
| `auth.policy_refresh` | `ORK_AUTH_POLICY_REFRESH` | `10s` | `ork` | how old a replica's copy of the access document may be before it reads it again |
| `auth.policy_stale_limit` | `ORK_AUTH_POLICY_STALE_LIMIT` | `5m` | `ork` | how long a replica decides from a stale copy while the store cannot be read; then it fails closed |
| `identity.issuer` | `ORK_IDENTITY_ISSUER` | *(empty)* | `ork` | the task identity issuer: an `https` URL with no query or fragment, the `iss` of every token and where relying parties fetch its keys; task identity is off when unset — see [TASK_IDENTITY.md](./TASK_IDENTITY.md) |
| `identity.serve_discovery` | `ORK_IDENTITY_SERVE_DISCOVERY` | `true` | `ork` | every engine also serves the issuer's discovery document, key set and SPIFFE bundle, unauthenticated, for relying parties inside the network |
| `identity.signing.key_files` | `ORK_IDENTITY_SIGNING_KEY_FILES` | *(empty)* | `ork` | PEM private keys, in order: the first that qualifies signs; a new key goes first and the old one stays second until it is retired. Required when `auth.mode` is `observe` or `enforce`, also with `identity.issuer` unset: the boot refuses otherwise |
| `identity.signing.algorithm` | `ORK_IDENTITY_SIGNING_ALGORITHM` | `RS256` | `ork` | `RS256` (RSA keys) or `ES256` (P-256 keys); a listed key of the other kind refuses the boot |
| `identity.signing.activation_delay` | `ORK_IDENTITY_SIGNING_ACTIVATION_DELAY` | `24h` | `ork` | how long a key is published before it signs while another key is unretired: longer than any relying party keeps an old key set |
| `identity.signing.verify_published` | `ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED` | `true` | `ork` | before a key signs for the first time, check that the issuer URL serves it; off where an engine cannot reach its own issuer |
| `identity.keys_copy_file` | `ORK_IDENTITY_KEYS_COPY_FILE` | *(empty)* | `ork` | an absolute path where the engine keeps, `0600`, its last good read of the published signing keys, and from which it starts while the store is away; unset, an engine restarted during a store outage signs and verifies nothing until it returns. Keep it where the key files are: whoever can write it can add a key. The boot refuses a path it cannot write beside, or a file there that is a link or that others can write |
| `identity.keys_copy_max_age` | `ORK_IDENTITY_KEYS_COPY_MAX_AGE` | `1h` | `ork` | from `5m` to `24h`: how old an engine's copy of the published keys, in memory or on disk, may be and still sign and verify; also how long after its retirement a rotated key's signatures are still taken. Set it equal on every engine, and raise it before planned work on the object store |
| `identity.subject_format` | `ORK_IDENTITY_SUBJECT_FORMAT` | `ork` | `ork` | `ork` (`ork:namespace:…:task:…`) or `spiffe` (a SPIFFE ID in the trust domain, so a token is a JWT-SVID); `spiffe` needs a trust domain |
| `identity.spiffe.trust_domain` | `ORK_IDENTITY_SPIFFE_TRUST_DOMAIN` | *(empty)* | `ork` | the deployment's own SPIFFE trust domain (lowercase letters, digits, `.`, `-`, `_`); set, every token carries both subject forms and the issuer serves a SPIFFE bundle |
| `identity.attempts.extra` | `ORK_IDENTITY_ATTEMPTS_EXTRA` | `0` | `ork` | from `0` to `identity.attempts.max_extra`: how many attempts past a task's own retries may hold its identity, for a namespace whose identity policy sets none. Pinned in each run when it is submitted |
| `identity.attempts.max_extra` | `ORK_IDENTITY_ATTEMPTS_MAX_EXTRA` | `4` | `ork` | from `0` to `16`: the most a namespace's identity policy may set as its `attempts_extra` |
| `identity.attempts.max` | `ORK_IDENTITY_ATTEMPTS_MAX` | `32` | `ork` | from `1` to `256`: the most attempts of one task, or of one item of a fan-out, that may ever hold an identity; a task whose retries plus `extra` exceed it is refused (`IDENTITY_ATTEMPTS_OVER_LIMIT`) |
| `identity.token.ttl` | `ORK_IDENTITY_TOKEN_TTL` | `1h` | `ork` | the life of a task's token when its identity names none; from `identity.token.min_ttl` to `identity.token.max_ttl` |
| `identity.token.min_ttl` | `ORK_IDENTITY_TOKEN_MIN_TTL` | `10m` | `ork` | the shortest life a token is minted with: an identity that asks for less gets this |
| `identity.token.max_ttl` | `ORK_IDENTITY_TOKEN_MAX_TTL` | `12h` | `ork` | at most `24h`: the longest life a token is minted with: an identity that asks for more gets this |
| `identity.token.instance_max_ttl` | `ORK_IDENTITY_TOKEN_INSTANCE_MAX_TTL` | `2h` | `ork` | the longest life an event source's instance's token is minted with; at least `identity.token.min_ttl`, and with event sources on, `event_sources.readmit` plus 93 s must stay within two thirds of `identity.token.min_ttl` |
| `identity.results.commit_wait` | `ORK_IDENTITY_RESULTS_COMMIT_WAIT` | `15m` | `ork` | 30 s to 1 h: how long an Orker waits for an engine at a commit, for a run whose results the engine records (`docs/TASK_IDENTITY.md`, "Results the engine records"), and nothing else. Submit adds it to such a run's transfer budget, `engine.limits.transfer_budget_seconds` when that is set, so it is pinned per run. It is longer than a rolling restart of the engines: a task with one attempt, the DSL's default, fails when no engine answers for the whole wait though its container succeeded, so give a task that must not be lost that way a `retry:` |
| `identity.issuance.records` | `ORK_IDENTITY_ISSUANCE_RECORDS` | `required` | `ork` | `required`: a mint records what it issued before it answers, and a record it cannot write fails the mint (`IDENTITY_UNAVAILABLE`); `off`: nothing is recorded |
| `identity.admission_cache_bytes` | `ORK_IDENTITY_ADMISSION_CACHE_BYTES` | `134217728` | `ork` | the bytes of admission records a replica's mints keep in memory, the least recently used dropped first: 1 MiB to 4 GiB. A record never changes, so a kept one is never stale |
| `identity.unscoped_orkers` | `ORK_IDENTITY_UNSCOPED_ORKERS` | `refuse` | `ork` | `refuse`: no new run that uses task identity is accepted while a live Orker of a pool it would run on reports an unscoped or unchecked storage credential (`IDENTITY_STORE_UNSCOPED`); `report`: such Orkers are only reported. When task identity is configured/enabled, the dedicated keyed head-scope check for `metadata/idempotency/` still refuses keyed submissions with `IDENTITY_STORE_UNSCOPED` in both modes while a live Orker's report is missing, errored, not reported, ambiguous or unknown (`§5`, "An Orker's own storage credential") |
| `payload_encryption.enabled` | `ORK_PAYLOAD_ENCRYPTION_ENABLED` | `true` | `ork` | payload encryption ([PAYLOAD_ENCRYPTION.md](./PAYLOAD_ENCRYPTION.md)): the engine holds the engines' payload keys and reads and writes encrypted payloads with them. In force only with `ORK_BUILD_ID`, `auth.mode: enforce`, `identity.issuer` and at least one key file; without one the engine boots with it unavailable and says why, beginning with a `PAYLOAD_ENCRYPTION_*` reason ([REASONS.md](./REASONS.md#payload-encryption-unavailable); `orkctl admin info`). Nothing is encrypted until `payload_encryption.allowed_keys` allows a key and a namespace selects it |
| `payload_encryption.engine_key_files` | `ORK_PAYLOAD_ENCRYPTION_ENGINE_KEY_FILES` | *(empty)* | `ork` | absolute paths of files of 32 random bytes each, readable by their owner only (0400 or 0600; a link, such as a mounted secret, is judged by its target), the same on every engine; every key opens what it wrapped, and the first one every engine holds wraps new runs. Each file is read at boot, whether or not encryption is enabled, and one that does not read refuses the boot. Never remove a file while a run wrapped under it is open |
| `payload_encryption.rotate_every` | `ORK_PAYLOAD_ENCRYPTION_ROTATE_EVERY` | `24h` | `ork` | at least `1m`: how long an engine derives new runs' keys from one data key of a namespace before it makes another ([PAYLOAD_ENCRYPTION.md](./PAYLOAD_ENCRYPTION.md)) |
| `payload_encryption.allowed_keys` | `ORK_PAYLOAD_ENCRYPTION_ALLOWED_KEYS` | *(empty)* | `ork` | the payload keys a namespace may select, as a list; each entry is a declared provider, a principal pattern and a key pattern, separated by spaces (`kms arn:aws:iam::123456789012:role/ork-* alias/ork-*`), where `*` is the one wildcard and never crosses `/`. Empty allows none: no namespace may select a key until an entry lists it |

The table above is the reference for what each key *means*; for the full,
always-current set of every key at its exact built-in default, see the
generated `deploy/orkstack.defaults.yaml` (regenerate it with `make
config-defaults` after any Schema change, or read it straight from a
binary with `ork --defaults` / `orker --defaults` — both print the
identical file to stdout and exit, with no config file or environment
needed) — every key present, each at its own default. `deploy/orkstack.example.yaml` stays the worked,
hand-annotated example for a real deployment to start from; the generated
file is the reference, not something to copy and edit by hand.

### Sizing an Orker's task ceiling

`orker.max_concurrent` is how many task containers one Orker runs at once,
pinned members aside (they run in their pin's own slots).
Past it the Orker stops polling: further tasks wait in its pool for this Orker
or another to free a slot, which is the right place for them to wait — a
container the host cannot afford to run is a task that fails `CONTAINER_OOM_KILLED`
when its runtime reports the kill (otherwise `CONTAINER_EXIT_NONZERO`, saying
whether it was killed for memory is unknown) or crawls, not one that runs
sooner.

The default is `16`. Size it from the host and the task defaults: a task that
requests nothing is given `orker.resources.default_cpu` (`1`) and
`orker.resources.default_memory` (`1Gi`), so a host with 16 CPUs and 64 GiB
that runs mostly default-sized tasks is bounded by `min(16 ÷ 1, 64 ÷ 1) = 16`
— the host the default is sized for. A smaller host should lower it, a larger
one raise it explicitly: the ceiling is never derived from the host, because
the Orker cannot know what else shares it. Leave headroom for the Orker itself
and the container daemon, and size by the larger requests where a pool runs
them. (Before 2026-10 the default was the Temporal SDK's own `1000`, which
capped nothing a real host could run; an Orker that relied on it now takes at
most 16 tasks at once, and the rest wait in the pool — set the key to keep
the old behaviour.) A fan-out (`each:`) without `max_parallel` is the case this bounds:
every item is dispatched at once, and only this ceiling decides how many of
them one Orker takes. The value is logged at boot (`max_concurrent`) and
reported by Admin → Activities.

**The ceiling counts tasks, not their size.** Each slot can be taken by a task
of any request up to the per-task caps, `orker.resources.max_cpu` (`8`) and
`orker.resources.max_memory` (`16Gi`), so with the defaults one Orker can
reserve `16 × 8 = 128` cpus. To rule out over-commit by unpinned tasks, size
the ceiling by the caps rather than the defaults:

```
max_concurrent ≤ min(host cpus ÷ max_cpu, host memory ÷ max_memory)
```

A pin's members do not take these slots: they run in the pin's own, beside
the ceiling, so a pin host also needs room for `ORK_ORKER_MAX_PINS` pins'
members running at once, each up to the caps. The bound is pessimistic: a 16-CPU
host with the default 8-cpu cap runs 2 tasks at once, however small they are.
Recover concurrency by lowering the caps to what the pool's tasks really ask
for, and give the rare large task a pool of its own whose Orkers set larger
caps and a smaller ceiling. Set the same caps on every Orker of a pool: a task
above the cap of the Orker that takes it fails `RESOURCE_REQUEST_REFUSED`, so a
pool whose Orkers disagree runs a task or fails it depending on which one
polled first ("Every Orker of a pool has the same settings", below).

### Declaring an Orker's capacity

`orker.capacity.cpu` and `orker.capacity.memory` (`ORK_ORKER_CAPACITY_CPU`,
`ORK_ORKER_CAPACITY_MEMORY`) declare what one Orker admits tasks within, in the
Kubernetes spelling: `"16"` and `"64Gi"`. Either may be set alone; the other
dimension is then not bounded.

**Unset, the default, admission is best effort.** The Orker admits by
`max_concurrent` alone, a count of tasks: nothing holds the sum of their
requests to what the host has, and the Orker never measures the host to find
out, because it cannot know what else shares it. A host that runs out of
memory may kill a container, or the runtime or the Orker itself; a task whose
container is killed fails as any killed workload does, retried under its own
policy. Size `max_concurrent` by the caps (above), or
declare a capacity. Such an Orker says so at boot:
`capacity not declared: admission is best effort, bounded only by max_concurrent`,
with its `max_concurrent` and per-task cap.

An Orker that declares a capacity admits no task that would take its
reservations above it. A Temporal worker reserves a slot before it polls and
cannot see the task until it has taken it, so the Orker holds each poll to the
one bound it knows in advance, the per-task cap (`orker.resources.max_cpu`,
`max_memory`):

- every poll for a task reserves the cap, and is granted only while that fits
  beside everything already reserved;
- once the task is in hand, its reservation is trimmed to the task's own
  resolved request, and an activity that runs no container to nothing. A
  request above this Orker's cap resolves to nothing, so it reserves nothing,
  whether it is refused or, for a result already committed or a memo hit,
  handed back without a container;
- the reservation is freed when the attempt's container is **removed**. A
  container whose removal failed keeps its reservation, and the Orker tries to
  remove it again every 30 seconds, as it does with no capacity declared
  ("What removes a task's container").

`orkctl orker list` shows `CAPACITY` and `RESERVED` for each Orker that declares
one. `RESERVED` counts each outstanding poll at the per-task cap, so an idle
Orker shows its two pollers' share; a container that could not be removed is
logged on every reap that fails, with its id. Boot refuses a capacity that does not read, or that the per-task cap does
not fit in (`ORKER_CAPACITY_INVALID`). `max_concurrent` stays a count ceiling
beside it.

**Event-source instances** hold their reservations for as long as they run,
out of the same capacity. A source host with an instance slot free also keeps
one `orker.event_sources.max_request` reserved for the instance it waits for,
so boot refuses a capacity the per-task cap does not fit in beside that
(`ORKER_CAPACITY_INVALID`). It warns where `max_instances` instances of that
size would leave no room for a task's poll: such an Orker polls for no task
while they run. Give sources a pool of their own, or a capacity that holds the
per-task cap and every instance.

**What it costs.** A poll needs a whole cap free, so an Orker whose capacity
equals its cap runs one task at a time, whatever their size: with the default
8-cpu cap, a 16-cpu Orker holds at most two polls. Keep the cap small relative
to the Orkers that serve a pool, and give the rare large task a pool of its
own. A cache hit or an adopted commit starts no container, but it is admitted
like any task, so under pressure it waits for a cap's worth too; it is priced
as today, reservation × held time.

**Pinned members are counted, not gated.** A pin's members run in the pin's own
slots, which no capacity can gate without breaking the pin's heartbeats or
deadlocking two pins, so a member's request joins the ledger on arrival and may
push it over capacity. While the reservations stand at or over capacity the
Orker grants no poll, so ordinary work yields and the overshoot drains. The
overshoot is bounded by `ORK_ORKER_MAX_PINS` × what one pin runs at once: leave
that much headroom on a pin host. A hard bound for pins is not provided.

**The cap is a pool-wide setting**, as pin hosting is. A submit asks every
uncordoned Orker of a task's pool (counting one that is only waiting out a store
outage) for its cap, on its own channel, and refuses
a task that declares a request above every one of them
(`RESOURCES_UNSATISFIABLE`), before a run id exists. That read costs a submit
whose tasks declare `resources:` one describe per live Orker of the deployment,
together, each bounded at five seconds; a submit that declares none pays
nothing for it. Set the same capacity, cap and default on every Orker of a
pool, with the rest of the settings the next section lists.

**After a crash**, the Orker's restart reaps its previous life's containers.
One it could not remove still holds its host, so a declared capacity starts
with that container's cap reserved, and frees it once a later reap removes it.

**Seeing a pool at its capacity.** A task no Orker has started is `RUNNING`,
waiting in its pool. When every Orker of that pool that takes new tasks
declares a capacity, runs a task and has no room for another within it, the run
page captions the task `Waiting for capacity · every Orker of pool <pool> is
full (reserved 4/4 cpu) · 2m 10s`, and `orkctl run inspect` prints
`<task>: waiting for capacity for 2m10s (scheduled …): every orker of pool
<pool> is full (reserved 4/4 cpu)`. The figures are summed over those Orkers,
for each dimension their capacity bounds. Otherwise — an Orker of the pool with
room but every slot taken, one declaring no capacity, one running nothing (what
it reserves is then its own polls, which take the next task), a pinned member,
a retry waiting out its backoff, an attempt waiting less than two seconds —
the run page says only `Waiting for capacity · 2m 10s` and `orkctl run inspect`
keeps `waiting for an orker`. No room means the
per-task cap no longer fits beside `RESERVED`, so a pool can read full with
less than its capacity reserved: an Orker with a 2-cpu cap and 3 of 4 cpus
reserved takes nothing more.

It is derived on read, never stored as state: `InspectRun` sets
`capacity_wait` on a waiting attempt from the Orker inventory, the rows
`orkctl orker list` shows. The inventory is read only when an attempt has
waited for an Orker for two seconds — one presence read and one describe per
live Orker, the cost of one `orkctl orker list` — and each engine replica
shares one reading among every caller: a read in flight is joined by every
answer that asks meanwhile, and a whole reading, one every live Orker
answered, answers for five seconds from when its read began, the run page's
and `orkctl run inspect -w`'s own poll period. A read ends at two
seconds whether or not the Orkers have answered, so no answer waits longer.
However many pages and watches are open, while its reads are whole a replica
asks the Orkers at most once every five seconds for them, and nothing once no
task waits; a caption is never older than one poll. While any live Orker does
not answer within the bound, no pool is called full, because the one that did
not answer could serve it with room: for the 90 seconds a stopped Orker stays
listed, every waiting task reads `Waiting for an orker`, as it does when the
inventory cannot be read at all, and the replica reads again for each answer,
still one read at a time. A failed read, or one some live Orker did not
answer, is never kept, and the engine warns of a failed one at most once a
minute.

**Capacity metrics.** With metrics on (`OTEL_METRICS_EXPORTER`, "Metrics"
below), an Orker that declares a capacity exports, on the default sink:

| Metric | Labels | What it reads |
|---|---|---|
| `ork.orker.capacity.cpu`, `ork.orker.capacity.memory` | `ork.orker_id` | the capacity, one gauge per dimension it bounds; an unbounded dimension has none |
| `ork.orker.capacity.reserved.cpu`, `ork.orker.capacity.reserved.memory` | `ork.orker_id` | what stands reserved, `RESERVED` in `orkctl orker list` |
| `ork.orker.admission.wait.duration` | `ork.orker_id`, `ork.admission.bound` | seconds a poll for a task waited for room before it was granted; `ork.admission.bound` is `capacity`, or `slots` when every `max_concurrent` slot was taken |
| `ork.orker.admission.refusals` | `ork.orker_id` | attempts refused `RESOURCE_ADMISSION_MISMATCH` |

The gauges read the ledger when the meter collects. Under `prometheus` they
render as `ork_orker_capacity_cpu`, `ork_orker_capacity_reserved_memory_bytes`,
`ork_orker_admission_wait_duration_seconds` and
`ork_orker_admission_refusals_total`. A poll waits whenever the Orker has no
room, whether or not a task is queued — an idle Orker whose capacity holds one
cap waits with its second poller — so the wait measures how long the Orker had
no room to ask for another task, not how long a task waited (`orkctl run
timing` answers that). A wait is recorded when its poll is granted, so a poll
still waiting is not yet in it; `reserved` at or above `capacity` shows that
one. Overshoot by pinned members is `reserved` minus `capacity`. Recording never blocks admission, and an Orker with metrics off
records nothing.

The ledger is held in the process, as a cordon is: never stored, never shared,
gone with the process. It is admission, not placement: Temporal decides which
polling Orker receives a task.

### Every Orker of a pool has the same settings

Temporal hands a task to whichever Orker of its pool polls for it, and
OrkStack never chooses a host, so a run can count only on what every Orker of
the pool offers. Give each Orker of a pool the same:

- per-task caps, `orker.resources.max_cpu` and `max_memory`;
- default request, `orker.resources.default_cpu` and `default_memory`;
- capacity, `orker.capacity.cpu` and `memory`, and `orker.max_concurrent`;
- secret schemes and floor, `ORK_ORKER_SECRET_SCHEMES` and
  `ORK_ORKER_SECRET_ALLOW`;
- `env` allow-list, `orker.env_allowlist`, and the values of the variables it
  names;
- registry credentials, `orker.registry_auth_file`, with which an Orker reads
  a signature when a namespace requires one (`require_signed_by`);
- runtime: `orker.resources.force_user`, and whether a task can run as the
  Orker's own user. Run a pool on runtimes where it can, or on runtimes where
  it cannot, not both (a rootless or user-namespaced daemon cannot;
  [REASONS.md](./REASONS.md), `RUN_AS_ORKER_UNAVAILABLE`);
- pin hosting, `ORK_ORKER_MAX_PINS` ("Pin hosting is a pool-wide setting",
  below);
- the engine it asks for identities, `orker.engine.url` and its
  `orker.engine.auth.*`, and its budget for asking,
  `orker.identity.setup_budget`: an Orker with no engine serves no identity,
  and a run that holds one is refused on its pool at submit,
  `POOL_NO_IDENTITY_SUPPORT` ([TASK_IDENTITY.md](./TASK_IDENTITY.md#which-orkers-serve-it),
  "Which Orkers serve it");
- stop grace, `orker.stop.grace` ("Removing an Orker safely"). Orkers of one
  pool that differ in it break nothing; the same grace makes a scale-in
  predictable;
- log masking, `orker.log.mask_secrets`, and whether a secret may be a task's
  result, `orker.values.refuse_secrets`: Orkers that differ mask the same
  task's logs, or fail the same task `VALUES_CONTAIN_SECRET`, by which of
  them took it;
- the metadata probe, `orker.metadata_probe` ("Keeping tasks away from the
  host's identity", below): Orkers that differ in it start, or refuse to,
  on the same kind of host by which setting each carries;
- the namespaces it serves, `orker.namespaces` ("Trust zones: a deployment
  per zone", §5).

Network modes need no setting: every Orker offers `default` and `none`.

While the settings match, a run never fails because of which Orker took a
task. When they differ, a task that lands on an Orker that will not run it
fails there, explicitly, with its own reason: `RESOURCE_REQUEST_REFUSED`,
`SECRET_SCHEME_FORBIDDEN`, `SECRET_NOT_PERMITTED`,
`RUN_AS_ORKER_UNAVAILABLE` or `NAMESPACE_NOT_SERVED`, none of them retried; `RENDER_FAILED`, not
retried, for an `env` name outside the Orker's allow-list; or
`IMAGE_SIGNATURE_UNAVAILABLE`, retried under the task's policy, for a
signature its registry credentials cannot read. A differing default request
gives a task that declares none different limits on different Orkers, and a
differing capacity or `max_concurrent` fails nothing, only spreads the work
unevenly.

What a task that runs no container here is spared depends on why it runs
none ([OCI_ACTIVITY_CONTRACT.md](./OCI_ACTIVITY_CONTRACT.md#71-the-sequence),
"§7.1"):

- **A result already committed** is never refused for any of these settings
  but one: the commit check comes before everything that refuses for them.
  The exception is `orker.namespaces`, checked before anything is read: an
  Orker never reads, let alone adopts, a commit of a namespace it does not
  serve.
- **A memo hit** is never refused for the caps, the secret schemes and floor,
  or the runtime: those are checked only after the memo step misses. But a
  cached task's image policy is checked before its memo lookup, and its
  `with:` is rendered before it too, because the memo key hashes the rendered
  `config.json`. So a differing `env` allow-list refuses it when its `with:`
  names an `env` variable, and differing registry credentials refuse it when
  the run's image policy requires a signature, even where the memo would hit.

#### Changing a setting with runs in flight

Change a setting in the order a schema migration uses: widen every Orker
before any task needs more, and stop needing it before you narrow them. It
works with an ordinary rolling update, versioned or not.

**To widen** (raise a cap, allow another scheme or source):

1. Roll every Orker of the pool to the wider setting, and let the rollout
   finish (`orkctl orker list -F pool=<pool>` lists the pool's live
   Orkers).
2. Only then create and promote the Orkflow version that needs it
   (`orkctl orkflow create`, `orkctl orkflow promote <name> <version>`).

During the rollout no task asks for more than the old setting allows, so
Orkers that still differ are harmless.

**To narrow** (lower a cap, allow less):

1. Promote the Orkflow versions that no longer need the wider setting.
2. Repoint whatever pins an older version. `orkctl orkflow callers <name>
   --all-versions` lists the schedules, triggers and composing tasks that pin
   one. Move a schedule with `orkctl schedule update <name> --version <v>` (or
   `--follow-current`), a trigger with `orkctl trigger update <id> --version
   <v>` (or `--follow-current`), and a composing task by applying and promoting
   a version of its Orkflow that names the new version. Do not use
   `orkctl run again` on a run from before the promotion until the narrowing is
   done: it resubmits that run's pinned version unless `--version` says
   otherwise.
3. Wait until the runs that may still need the wider setting have finished:
   in every namespace whose runs use the pool,
   `orkctl run list -F 'status=PENDING,RUNNING' -F 'created_at<T'`
   lists none, with `T` the instant of the last repoint in step 2, an RFC 3339
   instant with a zone such as `2026-10-30T12:00:00Z`. A schedule or trigger
   still pinned to an older version can start a run until it is repointed,
   and so can a submit that names that version with `--version`. A parent run
   stays running while its child runs do, so this covers composed tasks too. A
   task that has already committed is adopted, never run again, so only work
   still to run matters.
4. Roll the narrower setting out to every Orker of the pool.

With versioning on, a release is already a generation of settings: change the
setting in a new release and roll it forward ("3. Rolling a release forward",
below): new runs go to the new release's Orkers, and a run already in flight
keeps to its own release's Orkers while they drain.

**What it does not cover:**

- an Orker configured wrong by mistake;
- an Orker that joins late with stale settings, such as one started from an
  old template;
- runs that stay open a long time, such as one waiting on an await: they only
  make step 3 take longer.

Either of the first two fails the run explicitly, with its own reason, as
above.

### Pin hosting is a pool-wide setting

Pin hosting is a property of a **pool**, not of a process: set the same
`ORK_ORKER_MAX_PINS` on every Orker of a pool. The submit-time probe that
refuses a pin with no host to open it on asks every uncordoned Orker of the
pool, each on its own control channel, and accepts the pin when any one of
them hosts pins; a pin accepted that way still opens only on a pin host, so in
a mixed pool it waits for that host's slots alone.

The refusal is `failed_precondition`, the same code as an empty pool, and it
names the pool, the pins, the tasks and the fix:

```
pool "gpu" (namespace "ci", pin "build", tasks: clone, compile, test) has live
Orkers but none of them hosts pins, so the pin could never open. Start one with
ORK_ORKER_POOL=gpu ORK_ORKER_MAX_PINS=1, or submit with allow_empty_pool to wait
for one
```

`allow_empty_pool` downgrades it to a logged warning, as it does for an empty
pool. A pool none of whose Orkers answers the probe is not a refusal —
the submit proceeds and, if no host can open the pin, the triggering task
fails `PIN_UNAVAILABLE` after the pin creation timeout
(`engine.pin_creation_timeout`, five minutes by default; `docs/DSL.md`,
"Pins").
Pinning is opt-in by the author (the document). The operator's setting is on by
default: an Orker hosts one pin at a time unless it sets the key to `0`, so a
pool of Orkers that set nothing can run a document that pins. A pool whose
Orkers all set `0` refuses such a document at submit, as above. A pin host runs
two extra Temporal pollers (session creation and its own per-process session
channel), which `0` leaves out.

### Fan-out, caching and failure handlers need every Orker of a pool on a release that supports them

An Orkflow with a fan-out (`each:`, `docs/DSL.md` "Fan-out") needs Orkers that
understand items: an Orker built before fan-out would run an item without its
`task.json` `each` object, and would stage nothing for a fan-out's direct
dependent — a silently wrong result. So submit asks every uncordoned Orker of
the pool of every fan-out and of every direct dependent of one, each on its
own control channel, whether it supports fan-out, and refuses the run with
`FailedPrecondition` naming the pool, the tasks, and the first Orker (by id)
that does not and its build; `allow_empty_pool` does not override that. Any
Orker of the pool may take an item, so one old Orker refuses the pool: run
every Orker of one pool on one release, or cordon the old ones while they
drain.

Caching (`cache:`, `docs/DSL.md` "Caching") is the same: an Orker built before
caching cannot even decode a cached task's input — the SDK's payload converter
refuses the unknown field — and would fail every attempt for a reason that has
nothing to do with the task. So submit asks every uncordoned Orker of the
pool of every cached task (a cached fan-out's items run on the fan-out's pool)
whether it implements caching, and refuses with `FailedPrecondition` naming
the pool, the tasks, and the first Orker that does not and its build; neither `allow_empty_pool` nor
`no_cache` overrides that (a bypass still sends the cache context). Memos live
under `metadata/memo/` and need no setting of their own.

Failure handlers (`join: any_failed` or `all_done`, `docs/DSL.md` "Joins and
failure handlers") are the same: an Orker built before join policies cannot
decode a failure handler's input — the SDK's payload converter refuses the
unknown field — and would fail the compensation step of a run that is
already failing. So submit asks every uncordoned Orker of the pool of every
failure handler that runs a container whether it reads join policies, and
refuses with `FailedPrecondition` naming the pool, the tasks, and the first
Orker that does not and its build; `allow_empty_pool` does not override that. A
`none_failed` join needs nothing from an Orker.

A secret with `mask: false` (`docs/DSL.md` "Tasks") is the same: an Orker
built before v0.4.0 cannot decode the task's input — it refuses the secret's
`unmasked` as an unknown field — and would fail every attempt. So submit asks
every uncordoned Orker of the pool of every task carrying one whether it
reads it (`DescribeOrkerResult` `secret_masking_supported`, true on every
v0.4.0 Orker whatever `orker.log.mask_secrets` says), and refuses with
`FailedPrecondition` naming the pool, the tasks, and the first Orker that does
not and its build; `allow_empty_pool` does not override that. A masked secret
is never refused: an Orker built before v0.4.0 runs the task as it always
did, without masking its logs, and a submit that already asks the pool a
question logs it once per pool and Orker (`submit: an Orker of this pool predates
secret masking and masks no secret in a task's logs`).

All five probes ask each Orker on its own control channel, never on the
pool's channel, so a pool whose every task slot is taken answers them like an
idle one. They are best-effort: a pool none of whose uncordoned Orkers answers
within the describe timeout is not refused — nothing was measured — and the
engine logs a warning (`submit: no uncordoned Orker of a live pool with …
answered on its own channel, so whether … is unknown`). The probe is a guard
for a mixed rollout, not a substitute for running every Orker of a pool on one
release.

### Fan-out over an artifact's lines

A fan-out over `each.over_artifact` (`docs/DSL.md`, "Fan-out over an artifact's
lines") has no new setting. The Orker that runs the producing task builds
the line index as it commits the artifact, from its workspace file, when it
can; that adds one local read of the file to the producer's attempt and
never fails it (an index it cannot build is logged `each index not built by
its producer` and left out). Otherwise, when the run reaches the fan-out, one
Orker of its pool runs the line indexer: it reads the source once, in ranged reads, and writes
the line index (`docs/STORAGE.md`, "Line indexes"). It runs no container but
holds one activity slot like a task, and on an Orker that declares a capacity
a fixed reservation of 1 CPU and 64 MiB, capped by the pool's per-task cap.
Its reading is bounded by `artifact_max_bytes` and the fan-out's `max_items`;
it logs `each index progress` every 10 seconds and `each index written` when
it ends. The index has 5 attempts, retried on any Orker of the pool, and an
Orker stopped, handed back or lost while it indexes spends one: the
interruption budgets cover a task's attempts, not the index. A rolling restart
of a small pool during one large index can therefore fail the fan-out
`EACH_EXPANSION_FAILED`; drain each Orker first (`orkctl orker drain`), which
lets a running index finish.

An Orker built before this feature cannot index or run a lines item, so submit
asks every uncordoned Orker of the pool whether it supports it
(`DescribeOrkerResult` `each_lines_supported`) and refuses the run with
`FailedPrecondition`, naming the pool, the tasks and the first Orker that does
not and its build; `allow_empty_pool` does not override that. A batched item
reads up to 64 MiB of its source and writes a slice file of up to 64 MiB into
the Orker's work root (`ORK_ORKER_WORKDIR`) for the attempt, so size the disk
for `max_parallel` such items beside the pool's other tasks. To roll back to a
release without the feature, drain first: a run whose lines fan-out is in
flight needs an Orker that supports it ("4. Rolling back").

### Upgrading a pool's Orkers

From v0.4.0 an Orker numbers each task's attempts itself, claiming an ordinal
in the attempt store before the attempt starts anything (`docs/STORAGE.md`,
"Attempt ordinals"). An Orker of an earlier release numbers them as Temporal
does, so while one pool runs both, an older Orker can write an attempt record
over a newer one's, and the task's attempt list shows the wrong outcome for
that attempt. Nothing about the run's result changes: records are a history,
never what decides whether work reruns. Roll every Orker of a pool to the new
release together, or cordon the old ones while they drain (`orkctl orker
drain`).

Three things make a mixed pool visible rather than silent:

- a newer Orker never overwrites a record: records are written create-only,
  and one already there is kept, with a warning (`task attempt record not
  written: an Orker of an earlier release already wrote one under this
  attempt's number`);
- a newer Orker that finds a record with no claim in a task's scope starts its
  ordinals past it and logs `an attempt record of this task was written by an
  Orker of an earlier release`, naming the run, task and attempts; both cases
  count `ork.orker.attempt_record_legacy`, by where the record was met
  (`ork.found`: `claim` or `record`), so any count means the pool runs two
  releases;
- every attempt's record write is counted as `ork.orker.attempt_records`, by
  `ork.pool` and `outcome`: `written`, or `failed` when the store refused it
  or an earlier release's record held its number. A `failed` count is an
  attempt with no record of its own, which `orkctl run attempts` cannot show;
- a submit that already asks a pool's Orkers a question (a fan-out, a cached
  task, a failure handler, a sized task, a pin) also asks every live pool of
  the run whether its Orkers claim ordinals (`DescribeOrkerResult`
  `attempt_ordinals_supported`), and refuses with `FailedPrecondition` naming
  the pool, the tasks, and the first Orker that does not and its build. A
  submit that asks nothing else asks nothing for this either, so it is no
  substitute for rolling a pool whole.

On a versioned deployment (section 2) a Pinned run's tasks wait for its own
release's Orkers even when none of them is polling, so the two numberings meet
only when the run's release never served the pool and its tasks there go to
the current release's Orkers: keep every release you ramp or promote serving
every pool in use, as `orkctl release` already requires.

### Pins on a versioned deployment

Pins work with Worker Deployment Versioning (`ORK_BUILD_ID`, §2), and what
holds a pin in place is **not** the routing versioning uses:

- the pin's session **creation** activity is version-routed like any other
  activity of a pinned run: scheduled on `<pool queue>__internal_session_creation`
  and dispatched to a pin host of the run's own version;
- the pin's **member** activities, its release and the SDK's session
  completion ride the session's own `<uuid>@<hostname>` queue, which the SDK
  polls *unversioned*, so they reach the one process that opened the pin even
  after a newer version becomes Current;
- the run's unpinned tasks keep ordinary version-pinned routing, and a pin
  opened after the switch opens on the new version.

Two consequences for a rollout. A pin is bound to a **process**, not to a
version: §3 step 5's wait for `Drained` is what keeps an open pin's host
alive, and restarting that process — even at the same build id — loses the
pin rather than moving it, because the per-host session queue is minted fresh
on every worker start. And the SDK's doc comment still says
`DeploymentOptions.UseVersioning` "cannot be enabled at the same time as
`EnableSessionWorker`" (`temporalio/sdk-go#1227`); only the deprecated
`UseBuildIDForVersioning` flag is enforced. The combination is therefore not
an upstream-supported configuration, and
`internal/engine/versioning_pin_integration_test.go`
(`TestIntegration_AnOpenPinStaysOnItsHostAcrossAVersionRollout`) — not the
doc comment — is the contract; it runs on every proof.

`orkctl release status` and `release wait` name each open pin and the Orker
holding it, and say how many of a release's runs are paused (`Release.paused_runs`,
where the cluster indexes paused runs): a paused run keeps its release from
draining until its pause ends, up to `engine.run_pause_timeout_max` (31 days
at most), so unpause it or cancel it before a rollout that waits on it. They
say too how many wait for a concurrency slot (`Release.queued_runs`, where the
cluster indexes concurrency limits): a queued run keeps its release from
draining until it starts or its `queue_timeout` passes. Where the
engine resumes runs they also say how many failed runs, child runs among them,
are pinned to the release (`Release.resumable_runs`): stopping a drained release ends their chance to be
resumed, and a drain does not wait for them. The **host**-scoped complement of the version-scoped `Drained` is
`orkctl orker drain` (§5, "Removing an Orker safely"): cordon one Orker so it
opens no new pin, and wait until its open pins have finished.

### The bucket stops being optional at the second replica

`local` is the single-host default, and the one setting that breaks a
replicated deployment quietly: each process keeps its own directory, so a run
archived by replica 1 is invisible to replica 2 and an artifact written by one
Orker cannot be materialized by another. Set the same values on every `ork`
and every `orker`:

```bash
export ORK_ARTIFACT_BACKEND=s3
export ORK_S3_ENDPOINT="https://s3.internal.example"   # or http://localhost:9000
export ORK_S3_BUCKET=orkstack-artifacts
export ORK_S3_REGION=us-east-1
export ORK_S3_ACCESS_KEY=…        # or neither key, to use a role: see below
export ORK_S3_SECRET_KEY=…
export ORK_S3_PATH_STYLE=true     # the dev store needs path style; AWS S3 does not
```

The store must support conditional `PutObject` (`If-None-Match`/`If-Match`,
an `If-Match` on a missing key refused with 404 or 412) and conditional
`DeleteObject` (`If-Match`, a wrong etag refused with 412):
commits, Orkflow pointers and registry documents are arbitrated by it, and
every Orker probes each of these answers at boot and refuses to start with
`COMMIT_STORE_NOT_CONDITIONAL` on a store that gets one wrong; every engine
asks the two Orkflow rollbacks rely on before its API accepts an apply, and
refuses to start naming the answer it got. Put
nothing between OrkStack and the store that resends a request on its own (a
retrying load balancer or proxy): OrkStack takes the store's refusal of a
conditional write's only send as final, and a silent resend of a write that
landed would be refused by that write itself (docs/STORAGE.md). Any
S3-compatible store with that primitive works; the production default is AWS
S3. The local development stack uses **SeaweedFS** (Apache-2.0, pinned by
digest in `deploy/docker-compose.yml`, S3 API on `localhost:9000`), because
MinIO stopped publishing images and Garage cannot do conditional writes. What
lives under which key, who writes it and what removes it is
`docs/STORAGE.md`.

### The object store's credentials

`ork` always signs requests to the object store, and an `orker` does when its
`ORK_ARTIFACT_BACKEND` is `s3`. No key has a default. What signs depends on what
you set:

| You set | What signs |
| --- | --- |
| `ORK_S3_ACCESS_KEY` and `ORK_S3_SECRET_KEY`, and `ORK_S3_SESSION_TOKEN` for a temporary key | that key, whatever else the environment holds |
| none of them | the AWS SDK's default credential chain: `AWS_ACCESS_KEY_ID` and its siblings, the shared credentials and config files, a web identity token, a container's credentials endpoint, then the instance role |
| one key alone, or a session token with no key | nothing: the boot stops, naming both keys |

The boot asks for the credential before it opens a store. With nothing to sign
with it stops and says so, rather than a run failing later. Otherwise it logs
`object store credentials resolved` with the `source` that answered, and never
the credential. An `orker` on the `local` backend signs nothing, so it asks
nothing of the chain, but it still refuses half a key.

The development store's key is set only by what starts the development stack:
`make up`, `make run-ork`, `make run-orker`, the
quickstart's `compose.yaml`, the `kind` overlay, the tests and the proofs. The
store refuses any other.

**To use an instance or pod role:**

1. Leave both keys and the session token unset on every `ork` and `orker`, in
   the environment and in the configuration file.
2. Give the role read, write, list and delete on the bucket. An Orker's own
   role needs less: "An Orker's own storage credential", below.
3. On AWS S3, set `ORK_S3_ENDPOINT=https://s3.<region>.amazonaws.com`,
   `ORK_S3_REGION` and `ORK_S3_PATH_STYLE=false`. The default endpoint is
   `http://localhost:9000`.
4. On Kubernetes, bind the role to the pod's service account, and create the
   `orkstack-s3` Secret with no keys:
   `kubectl create secret generic orkstack-s3`. The bases require that Secret,
   so a forgotten one stops the pod rather than falling through to the node's
   role.
5. Keep tasks away from the role: a container on the `default` network may
   reach the host's instance metadata service, which hands out that role.
   [Keeping tasks away from the host's identity](#keeping-tasks-away-from-the-hosts-identity)
   says how to close it on each platform, and how an Orker checks it at boot.

The SDK refreshes a role's temporary credentials. When it cannot, requests fail
as they do in any object-store outage.

### Keeping tasks away from the host's identity

A container on the `default` network may be able to reach the host's instance
metadata service, which hands out the host's role, and a task must never get
that role ([AGENTS.md](../AGENTS.md) §2.3). OrkStack cannot close the service
from inside a container's network, and adds no host-network setting to a
container to try (AGENTS.md §6). Close it on the host:

| Platform | Endpoint | What closes it |
| --- | --- | --- |
| EC2 | `169.254.169.254`, `fd00:ec2::254` | IMDSv2 required with a hop limit of 1, which a container on a bridge network cannot answer across: `aws ec2 modify-instance-metadata-options --instance-id <id> --http-tokens required --http-put-response-hop-limit 1` |
| ECS, EKS Pod Identity | `169.254.170.2`, `169.254.170.23` | the endpoint answers only with a path or token the Orker holds, under `AWS_*` and the token file those variables name, which no secret floor admits to a task; block the address as well |
| GCE, GKE | `169.254.169.254`, `metadata.google.internal` | no hop limit exists: a firewall rule on the host; on GKE, Workload Identity with the node's own scopes reduced |
| Azure | `169.254.169.254`, `168.63.129.16` | a firewall rule on the host: `169.254.169.254` whole, and `168.63.129.16` on tcp/80 and tcp/32526 only, since it is also the VM's DNS resolver and a rule on all of it takes DNS from every container |
| Any host with Docker | | a rule in the `DOCKER-USER` chain dropping `169.254.0.0/16` from the bridge |
| Rootless Podman | | the user-space network sends a container's packets from a process on the host, so a hop limit does not stop them: an `owner` match rule for the Orker's user |
| Kubernetes | | a role bound to the pod, never the node; a `NetworkPolicy` that excludes `169.254.0.0/16` |
| Any | | `network: none` on a task that needs no network reaches nothing |

**The check at boot.** With `orker.metadata_probe` (`ORK_ORKER_METADATA_PROBE`)
set to `warn` or `refuse`, an Orker runs one more container at boot, built as a
task's is, on the `default` network, after the boot probe's. For each address
above it makes the request a task would make: an HTTP `GET` and, on EC2's two
addresses, the `PUT` that asks for a session token, with the header each
platform asks for. Only an HTTP answer counts, whatever its status: with a hop
limit of 1 the connection can open while the token request is what fails.

| Value | Does |
| --- | --- |
| `off` (default) | nothing: no extra container at boot |
| `warn` | probes; an endpoint that answered is logged at warn, naming the address and the request answered; a probe that failed is logged at error |
| `refuse` | probes; an endpoint that answered refuses boot, `METADATA_ENDPOINT_REACHABLE`, and a probe that failed refuses it too, `METADATA_PROBE_FAILED` |

Each address has one of three outcomes: **answered**, **no answer**, or **probe
failed** (the container did not run, its image was missing, the runtime
refused it, or it ended before it reported every request). A probe that failed
is never read as safe. `orkctl orker get` shows each address's outcome,
`orkctl orker list` names every Orker where an endpoint answered or the probe
failed, the Orkers page shows both, and `DescribeOrker` carries them (`metadata_probes`, and the
addresses that answered in `metadata_reachable`). A message or a log names an
address, the request and the HTTP status, and never what the endpoint sent.

What a clean result means: from this host's `default` network, at boot,
nothing answered within 3 seconds. The check is one sample, not repeated
while the Orker runs, it asks
`metadata.google.internal` only through the container's own DNS, and a
firewall changed afterwards is not seen. It is off by default because it
costs every boot a container and has nothing to find on a laptop; set
`refuse` on every cloud host.

The structural answer is that an Orker host needs no broad role at all: then
the object store's role is the only thing a metadata endpoint could give away.

### Running a device Orker

A device profile passes named host character devices, such as a USB serial
adapter, to the tasks that select it with `devices:`
([DSL.md](./DSL.md#device-profiles), "Device profiles"). An Orkflow names the
profile, never a path: what the profile passes is the Orker operator's
configuration.

```yaml
orker:
  profiles:
    sensor:
      kind: devices
      devices:
        - path: /dev/serial/by-id/usb-FTDI_FT232R-if00-port0
          container_path: /dev/sensor
          permissions: rw
```

- A profile passes 1 to 16 devices. `permissions` is `r`, `w` or `rw`, and is
  always given.
- `path` resolves on the host and must stay under `/dev`. The node it leads to
  must be a character device of a class this Orker passes, by its driver in
  `/proc/devices` and its node name. For `devices` profiles this release has
  one class, `usb-serial`: drivers `ttyUSB` and `ttyACM`, nodes `ttyUSB<n>` and
  `ttyACM<n>`. A `gpu` profile's units have their own classes
  ("Running a GPU Orker"). Any other device refuses the boot
  (`ORKER_PROFILE_INVALID`, `DEVICE_CLASS_REFUSED`).
- `container_path` is a path under `/dev` that is not one of the nodes every
  container has (`/dev/null`, `/dev/tty` and the rest) and not under
  `/dev/shm`, `/dev/pts` or `/dev/mqueue`.
- The Orker runs a probe container (`orker probe view`) to check what a
  container sees, from its probe image, whose `org.orkstack.build` label must
  be the commit the Orker was built from (`orker --version`).
  - **By default**, a release Orker uses its own release image,
    `ghcr.io/orkstack/orker:<version>`. At boot it resolves that tag to a
    digest, verifies the digest's cosign signature against the release key
    the binary carries, pulls it by digest and checks its label. The digest
    is then kept for the process's life, so a tag that moves later cannot
    change the probe.
  - **To override it**, set `probe_image` to the orker image of this build,
    pinned by digest: a mirror's copy, or one on an air-gapped host. It is
    used as given, with its label still checked.
  - **On an Orker built from source** (`make build`, a source archive, the
    quickstart's source build), which has no release image, `probe_image` is
    required, and a profile without it refuses the boot
    (`ORKER_PROFILE_INVALID`).
- A probe image of another build, or one not signed by the release key
  (`PROBE_IMAGE_MISMATCH`), and one that cannot be resolved, pulled or run
  (`PROBE_IMAGE_UNAVAILABLE`), do not refuse the boot. They hold every device
  profile unavailable, cordoning the Orker; the control channel's detail says
  which it was. The probe runs again every `recovery_interval` until three
  good checks in a row clear it. On the default path a failure waits longer
  each time, doubling from `recovery_interval` to at most five minutes, so an
  unreachable registry is not asked in a loop.

**The Orker runs on the container daemon's own host.** Device profiles are
Linux-only: the Orker reads `/proc/devices` and the host's own device numbers.
At boot and every `audit_interval` it starts a probe container with the
profile's devices and compares what the probe sees at each path with its own
view: the same character device and the same group. A difference at boot
refuses it (`ORKER_PROFILE_INVALID`, `HOST_VIEW_MISMATCH`); a difference
later takes the profile out of service until the Orker restarts
(`HOST_VIEW_CHANGED`). `DOCKER_HOST` and `CONTAINER_HOST`, if set, must be a
local unix socket, and neither `DOCKER_CONTEXT` (other than `default`) nor
`CONTAINER_CONNECTION` may choose another daemon. The check proves that the
two views are equal, not that the Orker runs natively: an Orker in a
privileged container that bind-mounts the same paths still passes it, and
that shape is not supported. Docker Desktop passes its Linux VM's devices,
never the Mac's or Windows host's, so it cannot run a device Orker.

Run the Orker as a service of the host, with no mount namespacing of its own,
so that the devices, `/proc/devices` and the daemon's socket it sees are the
host's:

```ini
[Unit]
Description=OrkStack Orker (device host)
After=docker.service
Requires=docker.service

[Service]
User=orker
Group=orker
SupplementaryGroups=docker
EnvironmentFile=/etc/orkstack/orker.env
ExecStart=/usr/local/bin/orker --config /etc/orkstack/orker.yaml
Restart=on-failure
NoNewPrivileges=yes
# The stop grace (24h by default) plus its tail ("Stop timeouts").
TimeoutStopSec=24h15min
KillMode=mixed

[Install]
WantedBy=multi-user.target
```

The unit sets none of `ProtectSystem`, `PrivateDevices`, `PrivateTmp`,
`PrivateMounts`, `ReadOnlyPaths`, `InaccessiblePaths`, `BindPaths`,
`BindReadOnlyPaths`, `TemporaryFileSystem`, `RootDirectory` or `RootImage`:
each gives the Orker a view of the filesystem the daemon does not share.

**A device keeps its group.** The node in the container has the host node's
owner, group and the permissions the profile names, so a task that runs as a
user other than root reads it only if that user is in the node's group. On
most distributions a serial adapter's group is `dialout`.

**Every Orker of the pool serves the profile under a contract the run
pins.** A profile is one or more *profile contracts*, each a label for one
definition of its devices: the short form above is contract `"1"` (or the
label `contract:` gives), and the long form lists up to 8 under `contracts:`
with a `default:` ("Changing a profile"). Submit refuses a task whose pool has
an Orker that does not offer a profile it names (`PROFILE_UNAVAILABLE`), and
`allow_empty_pool` does not change that. Then it pins, per pool and profile:

- for a task whose image declares the contract it needs (`devices:` in its
  interface, [ACTIVITY_IMAGES.md](./ACTIVITY_IMAGES.md#declaring-the-interface)),
  that contract, which every Orker of the pool that answered must own or
  accept, else `PROFILE_UNAVAILABLE` names the Orker and the contract;
- for a task whose image declares none, the labels every such Orker's
  default contract serves (its own label and its `accepts:`), which must meet
  in at least one, else `PROFILE_MISMATCH`.

Two Orkers that define one label differently are refused `PROFILE_MISMATCH`,
naming the label. Each pinned label carries the definition its owners gave,
and every attempt is held to it: an Orker runs the task under a contract that
owns a pinned label with that definition, or under one whose `accepts:` names
a pinned label; else the attempt fails before any container, never started
(`PROFILE_CHANGED`, `PROFILE_CONTRACT_NOT_SERVED`), and the task runs again,
on whichever Orker of the pool takes it, within the run's never-started fault
budget (§5, "Interruption budgets"): five in a row by default, the first at
once and each later one after at least 45 s, so one Orker that serves the
contract nowhere can spend the budget. Past that budget they spend the task's own
attempts, so give a profiled task `retry:`. A profiled submit whose Orkers were read more than 60 s before its
run would be created is refused `Unavailable`; submit again.

**A profile is fixed for the Orker's lifetime.** The Orker checks the
profile's devices again at dispatch, just before it creates the container,
and once more just before it starts it.
A device replaced, or changed in its numbers or group, is drift: the profile
leaves service on that Orker until it restarts, and the attempt that met it
fails `PROFILE_DRIFTED` before any container starts: an interruption, so the task
runs again on another Orker without spending its own attempts, within the
run's never-started budget (§5, "Interruption budgets"). A device that is not there, such as an adapter unplugged, is
not drift: the profile is unavailable (`DEVICE_ABSENT`), cordoning the Orker,
an attempt that meets it fails `PROFILE_NOT_OFFERED`, and once the device is
back as the same node, three good checks `recovery_interval` apart return the
profile to service. Plugged back as another node, it has drifted. A
`PROFILE_NOT_OFFERED` attempt spends one of the task's own, and a task without
`retry:` makes one, so give a profiled task one. To change a profile, change
it as "Changing a profile" says, one Orker at a time: drain the Orker, stop
it, edit its configuration and start it (§ "Removing an Orker safely: cordon
and drain"). A change is read at boot and is never drift; drift is the host
differing from what this running Orker audited.

**`revision` and `contract` are two axes.** `revision` is in no definition:
changing it alters only cache keys, for a host-side change a task's results
depend on. A contract's definition is its devices and their container paths
and permissions, never its label or `revision`; a cached task's key carries
the definition of the contract it ran under, so a structural change misses
the cache and a host-only change keeps it.

**Admin → Pools shows each Orker's profiles.** Every profile it offers, by
name and kind. A `gpu` profile's units show as a bar (bound, free and
unusable), and the pool shows a **gpu reserved** meter. A profile that holds the
Orker's cordon carries its cause, and
the row says why, with the reason's code and how it ends: a drift
(**profile drifted**) only with a restart; an unavailable profile
(**profile unavailable**) by itself after good checks once what was found is
put right. Unless an operator's cordon or a drift also holds the Orker, its
pool stays in service: runs sent there are accepted and wait for the profile
to come back, and the pool's card reads **Profile unavailable** (or
**N profile unavailable** while other Orkers serve it), never **Cordoned**. A cause the
page cannot read (an Orker of a newer release) reads **profile out of
service**: the Orker takes no work from its pool. None is an operator's
cordon, so none offers Uncordon, and one that stands beside an operator's
cordon keeps a stamp of its own.

`orkctl orker list` and `orkctl orker get` say the same in the same words.
`STATE` names every cause that holds the cordon, an operator's first, as in
`cordoned (operator; profile drifted)` or `cordoned (profile unavailable)`.
`PROFILES` lists each profile with its kind and the cause on it, as in
`a100 (gpu; drifted), fpga (devices)`, and, for a profile of more than one
contract or a label other than `1`, its contracts, the default of several
starred, as in `sensor:1*,2 (devices)`, and what the default accepts, as in
`sensor:2 +acc 1 (devices)`.
`orkctl run attempts` names the contract each attempt ran under, as in
`sensor (contract 2, accepting 1)` or `sensor (contract 2, needed by the
image)`. Under the table, each profile cause is
one line with its reason's code and how it ends. `get` gives each profile a
line of its own, with a `gpu` profile's units, and each cause in full.
`--json` carries `profiles` and `profileCordons` as the inventory has them.
A profile's revision, identity digest and a cause's detail stay on the
Orker's own answer to the engine.

### Running a GPU Orker

A `gpu` profile gives tasks exclusive GPU units of this host, through the
Container Device Interface (CDI): a spec file that names devices, which the
container runtime reads. An Orkflow asks for a number of units with
`resources.gpu` and names the profile in `devices:`
([DSL.md](./DSL.md#device-profiles), "Device profiles"), never a device path.
This release is tested on AMD and Intel GPUs.

```yaml
orker:
  profiles:
    amd:
      kind: gpu
      cdi:
        kind: amd.com/gpu
        units:
          - gpu0
```

- `units` names the devices of one CDI kind in the spec. Unit 0 is the first
  name listed. `all` is refused: name each unit. An Orker offers at most one
  `gpu` profile.
- `probe_image` is not set here. A release Orker probes its units with its own
  release image, `ghcr.io/orkstack/orker:<version>`: it resolves the tag to a
  digest, verifies the digest with the release key and checks the image's
  build label at boot ("Running a device Orker"). Set `probe_image` only for a
  mirror, an air-gapped host, or an Orker built from source, where it must name
  that build's orker image, pinned by digest.

**The host lock.** Every gpu Orker of a host takes one lock: an exclusive
`flock` on the directory `/run/orkstack/gpu-orker`, whose path is fixed. The
directory belongs to root, its group is `orkstack-gpu`, and its mode is 0750,
so only root and members of that group can take it. Set it up once, as root:

```bash
sudo groupadd --system orkstack-gpu
sudo usermod -aG orkstack-gpu orker
echo 'd /run/orkstack/gpu-orker 0750 root orkstack-gpu -' | sudo tee /etc/tmpfiles.d/orkstack-gpu.conf
sudo systemd-tmpfiles --create /etc/tmpfiles.d/orkstack-gpu.conf
```

The drop-in recreates the directory at every boot, since `/run` is a tmpfs.
`usermod` takes effect at the user's next login, so restart the Orker's
service after it. The repository's `scripts/gpu-host-setup.sh` prints these
steps for a host, checks what is already in place, and never runs them.

An Orker that finds the lock held by another process does not refuse to
boot. It reports `GPU_HOST_LOCK_HELD`, naming the holder's pid and command,
keeps its pool live, and takes the lock when the holder exits. An Orker that
cannot open the directory refuses to boot (`ORKER_PROFILE_INVALID`).

**Trusted CDI specs.** The Orker reads each directory in
`orker.cdi.spec_dirs`, which defaults to `/etc/cdi` and `/var/run/cdi`, the
directories Docker reads. Each of them, and every directory above it, must be
owned by root and must not be writable by its group or by others. A symlink is
accepted where the link and its chain belong to root, as `/var/run` linking to
`/run` does. Write each spec as root:

```bash
sudo install -o root -g root -m 0644 amd.yaml /etc/cdi/
```

Docker 29.9.2, the version measured for this release, reads a spec written to
an `/etc/cdi` that existed when dockerd started, with no reload. A directory
created after dockerd started needs one `sudo systemctl reload docker`, never
a restart. Specs are described in "CDI trust" in
[SECURITY_MODEL.md](./SECURITY_MODEL.md#cdi-trust).

**Templates.** Each unit is one device of the spec, with its device nodes and
the group a task needs to open them. `path` is the path the container sees.
`hostPath` is the host's node itself: a link, such as one under
`/dev/dri/by-path`, is refused, because the runtime refuses a link when it
starts the container. `additionalGids` takes the render node's group, so a
task that runs as another user can open it. Write `cdiVersion: 0.7.0`, the
lowest version that carries `additionalGids`; Docker refuses a spec that sets
it under that version.

Find the host's render nodes and their drivers with:

```bash
for d in /sys/class/drm/renderD*; do
  echo "$(basename "$d") $(grep -E '^(DRIVER|PCI_SLOT_NAME)=' "$d/device/uevent" | tr '\n' ' ')"
done
```

Each line gives a node (`renderD128`), its driver (`DRIVER=amdgpu` for AMD,
`DRIVER=i915` for Intel) and its PCI address. Use the node of your GPU as
`hostPath`, and take the group for `additionalGids` from it with
`stat -c %g /dev/dri/renderD128`. A render node's number can change after a
hardware change, so check this list again then.

AMD spec, `/etc/cdi/amd.yaml`:

```yaml
cdiVersion: 0.7.0
kind: amd.com/gpu
devices:
  - name: gpu0
    containerEdits:
      deviceNodes:
        - path: /dev/dri/renderD128
          hostPath: /dev/dri/renderD128   # the host's node for this GPU
          type: c
          permissions: rw
        - path: /dev/kfd
          hostPath: /dev/kfd
          type: c
          permissions: rw
      additionalGids:
        - 110                             # the render node's group
```

Intel spec, `/etc/cdi/intel.yaml`:

```yaml
cdiVersion: 0.7.0
kind: intel.com/gpu
devices:
  - name: gpu0
    containerEdits:
      deviceNodes:
        - path: /dev/dri/renderD129
          hostPath: /dev/dri/renderD129   # the host's node for this GPU
          type: c
          permissions: rw
      additionalGids:
        - 110                             # the render node's group
```

The AMD unit also names `/dev/kfd`, the compute node that every AMD GPU on a
host shares. Two AMD units would name the same node, and the boot refuses
units that share one (`ORKER_PROFILE_INVALID`, `UNITS_OVERLAP`), so an AMD
profile holds one unit per host.

**One GPU host, one Orker, one vendor.** Every gpu Orker of a host takes the
same lock, so only one of them holds its profile at a time. Serve each GPU host
from one pool, with one gpu Orker on it. A profile takes its units from one CDI
kind, so an Orker offers one vendor, and a host with AMD and Intel GPUs serves
one of them at a time.

**Capacity.** The units are the capacity; a gpu profile needs no
`orker.capacity`.

- `orker.resources.max_gpu` (`ORK_ORKER_MAX_GPU`, default `1`) caps the units
  one task may hold, from 0 to 64. A request above it is refused, never
  clamped. `max_gpu: 0` with a gpu profile refuses boot.
- The Orker's cap is the lower of `max_gpu` and its unit count. It is fixed at
  boot, so a unit that fails does not change what submit sees. Submit refuses
  a request above the pool's GPU cap (`RESOURCES_UNSATISFIABLE`).
- A task holds its units whole, each held by no other task, for its life. The
  Orker never waits for units: a poll is granted only while enough units are
  free, and a task that cannot get its units is not polled. Each poll holds the
  cap until its task arrives, then shrinks to the task's request. With
  `max_gpu: 1` on two units, two one-unit tasks run at once. With `max_gpu: 2`
  on two units, a poll needs both free, so one task runs at a time.
- Each free unit is probed every `audit_interval`. A unit leaves service when
  its driver does not answer within 5 s, when its probe starts and reports
  nothing within 60 s, or when the engine refuses the probe's container (a
  device that is gone); it returns after three good probes. A probe the engine
  never starts, as on a busy host, judges nothing: the unit stays as it was.
  After three such passes in a row, a pass whose probe image the engine gave no
  answer about included, the profile holds `PROBE_NOT_STARTED` until a probe
  starts. Where other units' probes do start, a unit whose own does not three
  passes in a row leaves service. A unit whose probe's container could not be
  removed is kept from tasks, and is not probed, until that container is gone.
- While fewer units are usable than the cap, the Orker polls for no task, a
  `gpu: 1` task included. The profile then holds `UNITS_BELOW_CEILING`, its
  pool stays live, and runs wait with that reason; submit still accepts them,
  and they wait until their own `timeout:`. So set `max_gpu` below the unit
  count when one unit's fault should not stop GPU work: with `max_gpu: 1` on
  two units, the Orker keeps serving on the other. An Orker of two or more
  units whose `max_gpu` is more than half its unit count logs one warning at
  boot naming both; a single-unit host never warns.
- Usage reports `gpu_seconds`, the units times the time they were held. It is
  reserved time, not measured use, and budgets have no GPU dimension.

**NVIDIA (experimental).** `nvidia.com/*` kinds are accepted, audited under a
compiled grammar and proven by emulation (the real `nvidia-cdi-hook` run in a
dind over inert nodes), not on NVIDIA hardware: the real node set, the driver
library mounts and CUDA under the mandatory profile are unproven.

Requirements:

- NVIDIA Container Toolkit 1.19.1 or later. The Orker finds the toolkit's
  `/usr/bin/nvidia-cdi-hook`, root's, in root's directories, and hashes it; its
  build must be one this release lists. Hold the toolkit package
  (`apt-mark hold nvidia-container-toolkit nvidia-container-toolkit-base`, or
  `dnf versionlock`) and upgrade in this order: an OrkStack release that lists
  the new toolkit, then the toolkit, then restart the Orker. A build the release
  does not list (distro-patched, self-built, older than 1.19.1 or newer than the
  release) disables the gpu profile alone, not the Orker
  (`HOOK_BUILD_UNKNOWN`, table below): install a listed build, or a release that
  lists yours, and restart.
- The container engine's default runtime must be runc or crun, by name and by the
  binary it is registered at. An NVIDIA runtime set as Docker's default, or a
  `runc` registered at another binary, refuses the boot
  (`DEFAULT_RUNTIME_REFUSED`); a change of it later is drift.
- `orker.cdi.spec_dirs` must hold every directory the engine reads CDI specs from
  (Docker reports them in `docker info`; for an engine that does not, the
  defaults `/etc/cdi` and `/var/run/cdi`, which the Orker logs). Otherwise the
  boot is refused (`CDI_SPEC_DIRS_MISMATCH`).
- Driver files lie under `/usr/lib`, `/usr/lib64`, `/usr/bin`, `/usr/sbin`,
  `/sbin`, `/lib/firmware`, `/usr/share/{vulkan,glvnd,egl,nvidia}` or
  `/etc/vulkan`, after links, and each file and the directories above it are
  owned by root and not writable by others. A host that is not merged-`/usr`
  keeps its libraries under `/lib` and `/lib64`, which this release does not
  admit as mount sources: such a host is refused until a release adds them.

A stock `nvidia-ctk cdi generate` spec is refused (`CDI_HOOK_REFUSED`). Generate it
with `--disable-hook update-ldcache --disable-hook enable-cuda-compat --disable-hook update-application-profile`
(and, from 1.20.1, `--disable-hook apply-cuda-memory-limits`), where the
persistenced, fabric manager and MPS daemons do not run (their sockets are
refused). The generator lists `/dev/nvidia-modeset` whenever the node exists,
and this release refuses it (compute does not need it), so generate to a file
and delete that node from it before it goes to `/etc/cdi`:

```bash
sudo install -d -m 0700 /root/orkstack-cdi
# leave out the last flag on a toolkit older than 1.20.1:
sudo nvidia-ctk cdi generate --output=/root/orkstack-cdi/nvidia.yaml \
  --disable-hook update-ldcache --disable-hook enable-cuda-compat \
  --disable-hook update-application-profile --disable-hook apply-cuda-memory-limits
# delete every deviceNodes entry whose path is /dev/nvidia-modeset:
sudo vi /root/orkstack-cdi/nvidia.yaml
sudo grep -c nvidia-modeset /root/orkstack-cdi/nvidia.yaml    # must print 0
sudo install -o root -g root -m 0644 /root/orkstack-cdi/nvidia.yaml /etc/cdi/nvidia.yaml
```

Stop the toolkit's `nvidia-cdi-refresh` service (or point it at another output
file), or it rewrites the spec with the node; a rewritten spec is a change and
latches drift until the Orker restarts. Admitted: the `create-symlinks` and
`disable-device-node-modification` hooks, `rwm` nodes whose `fileMode` and `gid`
equal the host's, and read-only library, binary and share files. A unit is named
`0` or `GPU-<uuid>`, never `all`. A spec file of the kind added later, a changed
mount source or a changed runtime is drift too.

**Changing the profile** (its units or its CDI kind) is read at boot, so it
takes the recipe below: drain the Orker, stop it, edit its configuration, and
start it. A spec changed under a running Orker is drift, not a change to
read: restart the Orker, and it audits the spec again.

```bash
orkctl orker drain orker-7f3a --timeout 4h -w
# on the Orker's host, as root, once drain exits 0:
sudo systemctl stop orkstack-orker
# edit /etc/orkstack/orker.yaml, then:
sudo systemctl start orkstack-orker
```

Use the name of your Orker's unit in place of `orkstack-orker`.

**Ordering after a CDI refresh.** If a unit on this host writes CDI specs at
boot, put it in the Orker's `After=` line beside `docker.service`, so the
Orker audits the spec the host keeps. The Orker's unit also lists the lock's
group, `SupplementaryGroups=docker orkstack-gpu`, and otherwise follows the
device Orker's unit above. A refresh that runs after the Orker has started and
changes a spec's bytes is drift: drain the Orker, then restart it, so it audits
the new spec.

**Unavailable and drifted profiles.** The Orker audits the profile at boot,
at every `audit_interval`, and again at dispatch, just before its container is
created and just before it starts. A profile holds one of two states:

- **Unavailable** clears itself when its cause does, and the pool stays live:
  runs sent there wait, with the cause as their pending reason. An attempt
  that meets an absent spec or device fails `PROFILE_NOT_OFFERED` and spends one
  of the task's own attempts.
- **Drift** latches until the Orker restarts, and is never adopted. An attempt
  that meets it fails `PROFILE_DRIFTED` before its container starts, and runs
  again on another Orker of the pool without spending an attempt, within the
  never-started budget described for a device profile ("Running a device
  Orker").

| Reason | State | Meaning | Clears when |
|---|---|---|---|
| `GPU_HOST_LOCK_HELD` | unavailable | another process holds the GPU host lock; the detail names it | that process exits |
| `FOREIGN_UNITS_HELD` | unavailable | containers this Orker did not start under its lock still run with its units | those containers are gone |
| `SPEC_ABSENT` | unavailable | a spec the profile was audited from is missing | it is back as audited |
| `DEVICE_ABSENT` | unavailable | a unit's node is missing | it is back as the same node, after three good checks |
| `ALL_UNITS_UNHEALTHY` | unavailable | no unit has passed its probe | a unit has passed three probes |
| `UNITS_BELOW_CEILING` | unavailable | fewer units are usable than the cap | enough units are usable again |
| `PROBE_NOT_STARTED` | unavailable | the container engine started none of the profile's unit probes in three passes in a row; the units themselves are not judged | a probe starts |
| `PROBE_IMAGE_UNAVAILABLE`, `PROBE_IMAGE_MISMATCH` | unavailable | the probe image cannot be pulled, or is another build | the probe image checks pass again |
| `HOOK_BUILD_UNKNOWN` | unavailable | the NVIDIA hook binary is a build this release does not list; the detail names its digest and the listed releases | the build is listed, after the next audit |
| `SPEC_CHANGED` | drift | a spec's bytes differ from the audit, a spec file of the kind appeared, or a mount source changed (the detail says `MOUNT_SOURCE_CHANGED`) | restart |
| `HOOK_BINARY_CHANGED` | drift | the hook binary differs from the audited build, or can no longer be held to root's | restart |
| `HOST_VIEW_CHANGED` | drift | a container no longer sees the devices as the Orker does, or the engine's default runtime changed (the detail says `DEFAULT_RUNTIME_REFUSED`) | restart |
| `DEVICE_CHANGED` | drift | a unit's node now leads elsewhere, or changed its numbers or group | restart |
| `HOST_LOCK_MISMATCH` | drift | the lock directory was replaced | restart |

`orkctl orker list` shows a gpu profile's units and its cause, as in
`amd (gpu; drifted)`, and `orkctl orker get` gives each cause in full. Admin →
Pools shows the same causes in words.

A container under another GPU host lock is never removed or adopted by this
Orker. Containers left by an earlier boot's lock are not removed either.
While a running one still holds units of the profile, the profile reports
`FOREIGN_UNITS_HELD` and names the containers. After confirming that their
Orker has exited, remove them yourself, with `docker rm -f <ids>`. To list
exited unit containers of earlier boots, run
`docker ps -a --filter label=ork.units.lock`.

**Limits.** A gpu profile is Linux-only and runs on the container daemon's own
host, as a device profile does. Its units are exclusive, but nothing clears a
unit's memory between the tasks that hold it ([SECURITY_MODEL.md](./SECURITY_MODEL.md#what-a-unit-does-not-guarantee)).
A pinned task cannot hold units, and a task that names the profile without
`resources.gpu` fails `GPU_COUNT_REQUIRED` before it starts: write the count.

### Changing a profile

A device profile changes under its one name while the pool rolls, Orker by
Orker, by profile contracts ("Running a device Orker"). Never change a
contract's definition under the same label: submit refuses a pool whose
Orkers define one label two ways (`PROFILE_MISMATCH`). Give each definition a
new label, and say with `accepts:` which older labels it still serves.

```yaml
orker:
  profiles:
    sensor:
      kind: devices
      contract: "2"        # this definition
      accepts:
        - "1"              # runs pinned to contract 1 may run under it
      devices:
        - path: /dev/serial/by-id/usb-FTDI_FT232R-if00-port0
          container_path: /dev/sensor
          permissions: rw
```

**Take T from the engine.** Where a step below says "note T", run `orkctl
orker list` once the pool shows the state the step asks for; T is its
**As of** time, the engine's clock when it finished reading the fleet
(`ListOrkersResponse.read_at`).

**A compatible change** (images keep working on the new definition: a device
or `rw` added, a container path images read from their configuration):

1. Roll the new definition in as a new label that accepts the old one, as
   above. While the pool is mixed, a task whose image declares no contract
   pins `1`, which every Orker serves.
2. Note T once no Orker of the pool serves only `1`.
3. Carry `accepts:` forward: the next change is `contract: "3"` with
   `accepts: ["1", "2"]`.
4. Drop an old label from `accepts:` only when it is unused (below).

A device or permission the change adds is guaranteed to a run only once every
Orker of the pool carries it.

**A breaking change** (images must change, such as a container path old
images hard-code):

1. Roll the new contract in beside the old one on every Orker, keeping the
   old one the default. One host device may back both, at one container path.

   ```yaml
   sensor:
     kind: devices
     default: "1"
     contracts:
       "1":
         devices:
           - path: /dev/serial/by-id/usb-FTDI_FT232R-if00-port0
             container_path: /dev/sensor
             permissions: rw
       "2":
         devices:
           - path: /dev/serial/by-id/usb-FTDI_FT232R-if00-port0
             container_path: /dev/ttySensor
             permissions: rw
   ```

2. Build the new images with `devices: {sensor: "2"}` in their
   `interface.ork.yaml` ([ACTIVITY_IMAGES.md](./ACTIVITY_IMAGES.md#declaring-the-interface)),
   and create the Orkflows' new versions with them. Their tasks pin contract
   `2` and run under it alone; older versions keep pinning `1` and keep
   running. An image that cannot declare is pinned in the Orkflow instead,
   `devices: [sensor@2]` ([DSL.md](./DSL.md#device-profiles)).
3. Optionally move `default:` to `"2"` once no image that declares nothing
   needs the old shape.
4. Retire contract `1` only when it is unused (below), and no Orkflow version
   still in use declares it: `orkctl orkflow get -j` shows each task's
   `device_contracts`.

Images that move before step 1 is done on every Orker are refused
`PROFILE_UNAVAILABLE`, naming the Orker that lacks the contract; finish
step 1. The same holds whenever the pool stops carrying the contract: an
Orker rolled back, or a new one joining with an old configuration, refuses
every submit and schedule fire that needs it (a fire is recorded
`ScheduleFireRefused`) until it carries the contract or leaves. **A new Orker
joins a pool only with the pool's full contract set.**

**Rollback.** Roll the old definition back in under a new label (`contract:
"3"`, `accepts: ["1", "2"]`), or move `default:` back to a contract still
defined. Never reuse a label for another definition, a rollback included.

**Knowing a label is unused.** With T noted once every Orker of the pool
serves the replacement (the new default, or the new contract), a label may be
dropped from `accepts:`, or retired, when, at or after T + 7 minutes, in every
namespace (`orkctl namespace list`, and `default`),

```bash
orkctl run list -F 'status=PENDING,RUNNING,PAUSED' -F 'created_at<2026-11-19T12:02:00Z'
```

lists nothing, with the instant T + 2 minutes written as an RFC 3339 time
(here for T = `2026-11-19T12:00:00Z`). Every run pinned only to the old label was created before T
plus 90 s (a submit refuses a census older than 60 s, and starts within 30 s);
the margins cover 30 s of clock skew between engine replicas and the time a
started run takes to be listed, which is best-effort beyond 5 minutes.
Composed children are covered by their open parent, and a run that carries on
keeps its `created_at`. The check is conservative: any run open since before
T + 2 minutes holds it, one pinned to the new label too, so a long run blocks
the retire until it ends; note a later T only once every Orker still serves
the replacement.

### An engine's key files and an Orker on one host

`ork` and `orker` share one configuration file and, in small installs, one
host. The engine's key files (`identity.signing.key_files`,
`identity.keys_copy_file`, `auth.break_glass_key_file`,
`auth.signin.key_files`, a trusted issuer's `jwks_file` and a login's
`client_secret` given as `file:/PATH`) are `ork`
settings, so an Orker given the same configuration file, or the same
environment, learns where they are. Two rules follow:

1. Every file such a setting names, in the configuration file the Orker was
   given or in its environment, is one of the Orker's own sources: no task's
   secret can name it, whatever `orker.secret_allow` says
   ([SECURITY_MODEL.md](./SECURITY_MODEL.md), "The Orker's own sources").
2. At boot, an Orker that can open one of those files logs an error naming
   the setting. With `orker.refuse_readable_engine_keys: true` it refuses to
   start instead. The check fails closed: a setting whose file the Orker
   cannot tell (a value that does not parse, an unexpected shape, a relative
   path, which is relative to the engine's working directory) is reported
   and refused the same way. Give the engine's key settings absolute paths.

Run `orker` as a user that cannot read the engine's key files, or on
another host. A separate configuration file for each binary keeps the Orker
from knowing the paths at all, and then the operating system's permissions
are the only guard.

### An Orker's own storage credential

The control plane's objects — the access document, Orkflow definitions,
namespaces, webhook signing secrets, the audit trail — are trusted for where
they lie. An Orker whose storage credential can write them can write itself a
role, so with `auth.mode: enforce` roles hold against every caller of the API
but not against whoever holds such a credential. Give each Orker a credential
of its own, limited to the prefixes it needs, and keep the engine's broader
one for `ork` alone.

An Orker needs exactly this, and nothing else. Each prefix ends in its slash;
the engine-only prefixes listed below with "nothing" must be refused, and
`metadata/idempotency/` is listed because the scope check tests that the
credential is refused there.

| Prefix | An Orker needs |
| --- | --- |
| `orkflows/`, `manifests/` (artifacts and their manifests) | put, get, list; an artifact's upload may be multipart, which a failed upload aborts |
| `metadata/commits/` | put, get, list |
| `metadata/attested/` | get, list |
| `metadata/memo/` | put, get, list |
| `metadata/logs/` | put |
| `metadata/attempts/` | put, list |
| `metadata/probes/` | put, get, list, delete |
| `metadata/receipts/`, `metadata/staging/event-sources/` | put |
| `metadata/run-context/` | get; never list |
| `metadata/idempotency/` (idempotency claim heads and protocol activation record) | nothing: engine credential only. An Orker's credential must be refused put, get, list and delete on the prefix, including a broad GET of it; permanent, never a lifecycle rule |

Where the store separates listing from reading, as AWS S3 does, grant listing
by prefix for every prefix above where the Orker reads a key that may not
exist: without it the store answers `403` for a missing key, and the Orker
cannot tell "no commit yet" from "forbidden". `metadata/run-context/` is the
exception, and takes no listing: an engine writes the object before the run
starts, so an Orker reads no key there that may not exist, and a credential
that cannot list cannot enumerate other runs' objects. Where the store answers
`403` for a missing key, a missing object and a refused one then read alike,
and `RUN_CONTEXT_UNAVAILABLE` says it may be either. On AWS S3:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::BUCKET/orkflows/*",
        "arn:aws:s3:::BUCKET/manifests/*",
        "arn:aws:s3:::BUCKET/metadata/commits/*",
        "arn:aws:s3:::BUCKET/metadata/memo/*",
        "arn:aws:s3:::BUCKET/metadata/probes/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": [
        "arn:aws:s3:::BUCKET/metadata/attested/*",
        "arn:aws:s3:::BUCKET/metadata/run-context/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": [
        "arn:aws:s3:::BUCKET/metadata/logs/*",
        "arn:aws:s3:::BUCKET/metadata/attempts/*",
        "arn:aws:s3:::BUCKET/metadata/receipts/*",
        "arn:aws:s3:::BUCKET/metadata/staging/event-sources/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "s3:DeleteObject",
      "Resource": "arn:aws:s3:::BUCKET/metadata/probes/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:AbortMultipartUpload",
      "Resource": "arn:aws:s3:::BUCKET/orkflows/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "orkflows/*",
            "manifests/*",
            "metadata/commits/*",
            "metadata/attested/*",
            "metadata/memo/*",
            "metadata/attempts/*",
            "metadata/probes/*"
          ]
        }
      }
    },
    {
      "Effect": "Deny",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::BUCKET/metadata/idempotency/*"
    },
    {
      "Effect": "Deny",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["metadata/idempotency/*"]
        }
      }
    }
  ]
}
```

Grant no other action: not a copy from another prefix, not `s3:PutBucketPolicy`,
lifecycle or versioning, not a delete of an object version. Where the
idempotency claim head is a security boundary, the explicit Deny keeps every
Orker credential out of `metadata/idempotency/` even if a broader role is
attached later; the allow-list grants nothing there, and `metadata/idempotency/`
must never be expired by a bucket lifecycle rule. Then, once every Orker runs
with its own credential, **rotate the credential they shared**: a copy of it
on a retired host is reported by nobody.

**The scope check.** Every Orker tests its own credential at boot, every
`orker.store_scope_recheck` (§1, `1h`), and a minute after a round that could
not tell. A round makes a conditional write the store must refuse on a key
under `metadata/probes/` first, as its control; then, for every control-plane
prefix, a conditional write, a conditional delete and a one-key listing; then,
for the two prefixes above an Orker may only read, `metadata/attested/` and
`metadata/run-context/`, the same write and delete, and for
`metadata/run-context/` the listing; then a read of `metadata/identity/sentinel`,
which every engine writes at boot, and a read and GetObject of
`metadata/idempotency/sentinel`, a list, conditional write and conditional
delete under `metadata/idempotency/`, and a broad GET of that prefix, all of
which the credential must be refused. Only the store's own error code counts,
never the HTTP status alone:

| The store answers a request outside the allow-list | Means |
| --- | --- |
| `AccessDenied` | refused |
| `PreconditionFailed`, `NoSuchKey`, or any 2xx | reached: the credential reaches that prefix |
| anything else: `NoSuchBucket`, `SignatureDoesNotMatch`, a 5xx, `SlowDown`, a timeout | unclear |

A round is **scoped** when its control passed and every request was refused,
**unscoped** when any request reached, and unclear otherwise. A write the store
answered 2xx stored an object its condition should have stopped; the Orker
deletes it and logs that the store ignored the condition. The check creates
nothing else.

The Orker keeps one verdict. Only a round that ends scoped or unscoped sets
it, so an unclear round never moves it either way; a scoped verdict whose last
confirmation is older than two re-check intervals lapses to no verdict. The
verdict, when it was last confirmed and the last round's finding (the first
prefix reached, or the store's code) are on the Orker's `DescribeOrker`
answer, as `store_scope`, `store_scope_confirmed_at` and `store_scope_detail`,
with the head-scope probe's version (`idempotency-head-1`) for the
`metadata/idempotency/` check; a report missing that version, errored, not
reported, ambiguous or unknown is unconfirmed. `results_scope` says whether
the credential may write every namespace's
results or only named ones. The Orker logs at error at every round while its
verdict is not scoped, and every engine logs at error, once a minute, each
live Orker whose verdict is not scoped or that reports none (an older
release).

When task identity is configured or enabled for the deployment, the engine
writes `metadata/idempotency/sentinel` and every keyed entry point — `SubmitRun`,
a trigger's `submitFrom`, retries and peeks — runs a dedicated keyed head-scope
check before any head read, peek or candidate, independent of whether the
Orkflow asks for task identity. It is not the per-tree
`checkStoreScopedForIdentity` and it does not use an `UnscopedOrkers`
projection that drops `DescribeOrker` errors: a live Orker whose head-scope
report is missing, errored, not reported, ambiguous or unknown is unconfirmed
and refuses keyed submissions with `IDENTITY_STORE_UNSCOPED` in both
`identity.unscoped_orkers: refuse` and `report` modes. Report mode only
affects task-identity run checks; the keyed head boundary still refuses while
unconfirmed. On a deployment with task identity off (local/dev,
single-credential `make up`, CI/Seaweed dev stack, examples), keyed submissions
proceed and a one-time log and metric `ork.idempotency.head_unscoped` says the
head is not a security boundary in that single trust domain. Production bucket
and IAM policy must deny every Orker credential read, list and write on
`metadata/idempotency/`.

The check decides nothing: it never cordons an Orker, never stops one and
never ends a task. Only the store's existing health check pauses an Orker
(§5, "When object storage goes away"). An Orker on the `local` backend has
no credential to scope and reports itself unscoped.

What it cannot tell:

- A store that evaluates a request's precondition before its policy answers a
  forbidden writer `PreconditionFailed`, which reads as unscoped.
- It makes four kinds of request. A policy that refuses them and allows
  another way to write (a copy, a multipart upload, deleting a version), or
  lets the credential change the bucket's own policy, passes it. It catches a
  shared or broad credential; it is not an audit of a policy.
- A credential no running Orker holds is checked by nobody, which is why the
  shared one is rotated.
- It is the Orker's own word. A scoped verdict says the credential this Orker
  holds was refused; it is no evidence against a compromised host, which can
  answer anything. And the allow-list itself lets any Orker write any
  namespace's commits and memos, so a stolen credential can still forge a
  result or poison a cached task's memo, scoped or not.
- Reading is tested on the sentinels only, because a missing key
  cannot tell a reader from a non-reader. A credential that may read but not
  list another control-plane prefix (webhook secrets, the audit trail) passes;
  one that may list it does not. A round that finds a sentinel missing
  where it may read cannot tell, so it is unclear, never scoped.
- Each engine reports on its own, so a deployment with three engines logs each
  unscoped Orker three times a minute.

### Reading identity records

The engine reads the records it keeps of awaited tasks, composed tasks and
a run's outputs through one semaphore per replica: a capacity of the
process, never a setting, held in memory and lost with it. It has 256 slots
in three classes: a run's own reads and writes first, a resolution's door
second, and a listing of recorded results last, capped at 16 of the 256. A
run's requests never take the last 16, so a door is answered however many
run reads wait. A
request that finds no slot within its attempt's time, less half a second,
is answered "busy" and retried like any read the store did not answer. It
decides nothing by itself.

### Live task logs: where they are, what bounds them, how long they stay

A task's output is bytes, so it travels as stored objects and never through a
Temporal payload or the event stream (AGENTS.md §2.2). The Orker executing an
attempt buffers its lines and flushes them as numbered chunks **while the task
runs** (`metadata/logs/{run-id}/{task-id}/[{item}/]{attempt}/{seq}`, plus a
`.trunc` notice); `orkctl run logs -f`, `RunService.StreamTaskLogs` and the
`/ws/runs/{id}/tasks/{task}/logs` socket read them back. Both counters are
zero-padded, so **the key carries the order** and no reader sorts by
modification time, which two clocks and a retry would make a lie.

Because the chunks are in the bucket rather than in the process that produced
them, **any replica serves any run's logs** — one it never started, one whose
Orker has exited, one that finished before the reader connected. Under
`ORK_ARTIFACT_BACKEND=local` that stops being true for the same reason the run
archive does: each process reads its own directory.

**Following and replaying are two different reads, and the flag decides which
— never the task.** `orkctl run logs -f` (`follow=true` on the RPC and the
socket) waits for chunks that do not exist yet and returns when the task
reaches a terminal state. Without `-f` the command prints the chunks the store
holds when it runs and returns, even against a task that is still writing, so
a script that wants a transcript is not left tailing a chatty task forever.
Both resume on `from_seq`, the last sequence already received: the stream
continues **after** it, so a reconnect replays nothing and skips nothing.
`orkctl run logs -f` does this by itself when the engine goes away under it, as
`run watch` does: after an `unavailable`, a `canceled` it did not cause, the end
of its connection, or a clean end with no `last` chunk, up to six times in a row
without a chunk, saying each resume on stderr. Any other error ends it, and a
read without `-f` is not resumed.

**A follow moves with the task's retries.** Keys are per ATTEMPT, and a
Temporal retry changes nothing a task's status shows — the task stays RUNNING
while try 2 writes under a new prefix. So a follow that named no attempt
(`attempt=0`, the default and what the UI sends) re-reads which attempt is
latest while the one it is on is silent, and moves onto a later one from its
first chunk; a stream that resolved the attempt once would sit on a dead
prefix while reporting itself live.

That makes `from_seq` half a cursor: sequences are dense **per attempt**, so a
reconnecting client sends `from_attempt` beside it. A cursor from another
attempt is dropped and the new attempt is delivered from its start — a retry
is usually shorter than the try that failed, so applying the old cursor would
deliver nothing. That would lose lines when a task retries while a follower is
away, so after a resume `orkctl run logs -f` reads the rest of the cursor's
attempt, and each attempt up to the one the engine moved to, before going on. A
line an Orker the cluster already gave up on writes after its retry began is not
seen, by a resumed follower or by an uninterrupted one. An explicit `--attempt N` is pinned and never moves. Every
client sends both halves (`ui/src/lib/taskLogs.ts`, `internal/api/ws.go`,
`orkctl run logs --from-seq N --from-attempt N`); the CLI **refuses** a cursor
that names no attempt rather than guess, which is how a resume silently skips
a retry's first chunks.

Two bounds decide when a chunk is written, and a deployment tunes both:

- `ORK_ORKER_LOG_FLUSH_BYTES` (64 KiB) batches a chatty task, so a hundred
  thousand lines cost a few hundred objects rather than a hundred thousand.
- `ORK_ORKER_LOG_FLUSH_INTERVAL` (500 ms) bounds the wait for a slow one, so a
  task printing a line a minute is visible in half a second. It is also the
  shortest gap between two uploads of one attempt, and it does not stay fixed:
  after every 120 chunks (about a minute of steady output) it doubles, up to
  8× (4 s at the default), so a two-hour task printing steadily writes about
  1,900 objects rather than 14,000 while its first minute keeps the
  half-second latency.

While the pace holds a chunk back, the chunk grows — up to 1 MiB — rather than
blocking the task. Only a task writing more than 1 MiB per interval (2 MiB/s at
the default) waits on its own `write(2)`, which is the bound: there is no
queue and nothing is dropped. A store that refuses a chunk after three tries
costs the task that one stall; for the next 5 s (doubling to 30 s while it
keeps failing) chunks are counted as dropped without being tried, and the first
chunk that lands afterwards says how many bytes were lost.

A third bounds the damage. `ORK_ORKER_LOG_MAX_BYTES` (16 MiB) caps ONE task
attempt: at the cap the Orker writes a final chunk saying so, in words, and
stores nothing more. **Truncation is visible in the stream**, never silent —
`orkctl run logs` prints the notice and the RPC sets `truncated` on it. The
Orker's own memory is one flush buffer per running task — at most 1 MiB plus
one line — and a single over-long line is split rather than accumulated.

**What one reader costs the engine is bounded in bytes, not in chunks.** A
replica holds one page per open subscriber: at most **4 MiB of chunk data,
plus the one chunk that crossed that budget** (`logChunkPage`,
`logChunkPageBytes`, `internal/api/logs.go`). A count alone is not a size —
raising `ORK_ORKER_LOG_FLUSH_BYTES` raises what a page weighs. A page cut by
the budget is followed by another read, so a replay is whole. Size a replica
for this per concurrently open pane or `orkctl run logs`; a run page opens one
per expanded task.

A reader that meets a removed chunk mid-stream stops at the gap rather than
skipping it, so a resumed read continues from the last sequence it actually
received.

### Retention cleanup and bucket lifecycle rules

Two independent mechanisms bound what the bucket keeps, and they are
complementary, not alternatives.

**The cleanup worker** (`ORK_CLEANUP_ENABLED=true`, off by default because it
deletes durable data) is what enforces run retention (§5, "Run retention"). Each
pass walks the run index in key order — memory proportional to one page of
`ORK_CLEANUP_BATCH_SIZE × 2` keys, one pass over the index per iteration —
prefiltering on creation time with the shortest retention any namespace has.
For each candidate it asks the cluster whether the execution still exists and
when it CLOSED; one not yet past its OWN namespace's run retention (else the
deployment maximum) is left alone. One past it is retired explicitly — the
cleaner deletes the execution itself rather than waiting for a TTL — and, once
the cluster reports that execution gone, its run-scoped storage is removed:
logs, attempt records, snapshots and the commit records. The cluster deletes
asynchronously, so a pass first deletes the executions of every run it retires
and only then, once at its end, asks the cluster about each and removes the
storage of those it no longer holds. A retired run's storage is reclaimed at
the end of the cleanup pass if the cluster has then finished deleting its
execution, otherwise on a later pass. Until it is removed the run's attempt
records are still read, never a missing record blamed on its Orker. Once it is
removed, the run's attempt records read as reclaimed, with its run retention,
and a lost Orker's record reads as missing, never as reclaimed.
Its object-reference markers are released too when the artifact GC is
`off`, and kept for the GC otherwise (`docs/STORAGE.md`, "Reclaiming space").
The archive body, its index rows and the cleanup sidecar are permanent, so a
retired run stays listable and readable.

**The artifact GC** deletes the artifact bytes of retired runs on the `s3`
backend, beside the cleanup worker and only when it runs.
`ORK_CLEANUP_ARTIFACT_GC` is `dry_run` by default: every pass decides and
reports what it would delete, and deletes nothing. While it is `dry_run` or
`delete`, retirement keeps each run's reference markers (one zero-byte object
per artifact object the run referenced) and its run-objects list, which
retirement released before; only a `delete` pass releases them, once it has
decided the run. A deployment left in `dry_run` therefore keeps them for every
run it retires, beside the artifact bytes they name, which nothing deletes in
`dry_run` either. Switching from `dry_run` to `off` stops keeping new ones,
and leaves those already kept until a `delete` pass decides their runs. Run
`orkctl admin gc preview` and read its counts and the run holding the
low-water mark before you set `delete`. `ORK_CLEANUP_ARTIFACT_GC_GRACE` (1 h,
at least 10 m) is how long a retirement stands before it counts, and the
margin over the mark; `ORK_CLEANUP_ARTIFACT_GC_BATCH` (1000) is how many
objects one pass examines, within half of `ORK_CLEANUP_INTERVAL`. It reclaims at
most batch × passes a day (24,000 objects a day at the defaults), whatever the
number of replicas: replicas duplicate the walk and add nothing. Each pass costs
⌈open runs / 1000⌉ index listings, one listing of the runs closed since the last
sweep, one of the runs started in the last hour, at most a batch of `HEAD`s, the
clock probe's `PUT` and `HEAD`, and, per object examined, a few reads of the
store and one lookup in the cluster per run it has to verify. Every run started
by this release carries its start stamp in its memo, so the walk dates it from
its record alone. A run started before the upgrade carries none until it carries
on into a fresh history: the walk lists every record of such runs from the
cluster, 100 run ids a listing (one a run where the cluster has no `IN`), and
dates one by its start only when the cluster holds exactly one execution of it.
That costs up to about ten times the walk's own listings while such runs are
open, and never more than 20,000 listings a pass (the walk reads at most
2,000,000 records). A listing that fails, or reaches its page bound, holds the
pass (`lowwater_unknown{walk_failed}`), never truncates it. One residue remains, for runs started before the upgrade only: an operator's
manual Temporal reset of such a run, whose earlier executions have since left
the cluster's index, is dated by the reset; a run started by this release
carries its stamp through a reset.

Before `delete`, check its preconditions (`docs/STORAGE.md`, "Reclaiming
space"):

- every engine's clock and the cluster's are within a quarter of the grace of
  the store's; a replica past that holds its deletes (`clock_skew`);
- the store lists what was just written (AWS S3 and single-filer SeaweedFS do);
- the store lets `ork` delete under `orkflows/`, and the Orkers' credential is
  denied `metadata/` and `orkflows/` deletes;
- a versioned bucket has a `NoncurrentVersionExpiration` rule.

Nothing produced before the oldest open or unarchived run was created is
reclaimed while that run lives, so reclaim lags behind the oldest open run.
After a bucket restore, set `ORK_CLEANUP_ARTIFACT_GC=off` until the sweep has
re-archived every run the restore lost.

**An execution the cluster no longer holds** is retired only once its own
namespace's run retention, counted from the finish its archive body records,
has passed. Nothing removes an execution earlier in normal operation — the
backstop TTL sits past every namespace's retention, and never below the longer
of an idempotency key's life (`engine.idempotency_ttl` plus five minutes) and a
concurrency reset's (`engine.concurrency.reset_audit_window` plus five minutes),
plus the margin, so a retry under a key finds a finished run — so one missing earlier
means a restored or damaged cluster, or an `ork` replica pointed at the wrong
`ORK_TEMPORAL_NAMESPACE`. Such a run is kept, logged at error ("kept a run
whose execution is missing before its run retention") and counted
(`ork.cleanup.runs{outcome="not_found_not_due"}`; alert on any), and
every pass examines it again until its retention has passed, when it is retired
like any other: its retention is the namespace's promise, and a missing
execution does not shorten it. A run whose body is missing, unreadable or
records no finish cannot be dated and is never retired; each pass fails on it
and logs it. When more than a tenth of the runs one pass looked up (at most
`ORK_CLEANUP_BATCH_SIZE`) are missing before their retention, that pass retires **no** run whose execution is missing,
even one already due (`not_found_held`), because it is reading the wrong cluster
or a damaged one, and every later pass holds them too until one whole walk of
the index has had no pass over that share (a restart forgets the hold; each run
is still checked against its own retention). Runs the cluster still holds are
retired as usual. After a
cluster restore, or before pointing a replica at another Temporal namespace,
set `ORK_CLEANUP_ENABLED=false` until the cluster is confirmed.

On S3 a run's four run-scoped prefixes are emptied concurrently, one
`DeleteObjects` request per listing page (up to 1000 keys), so the store must
support `DeleteObjects` (AWS S3 and SeaweedFS do). A key the store refuses fails
that run's cleanup — it is not marked cleaned and a later pass retries it.

**A backlog drains without waiting.** `ORK_CLEANUP_BATCH_SIZE` bounds one
pass, not the rate: a pass that processed a full batch starts the next pass at
once, resuming the index walk after the last run it examined, and the worker
returns to `ORK_CLEANUP_INTERVAL` after the first pass that reaches the end of
the index. A pass whose walk failed, or in which at least half the runs it
examined failed, does not drain at once: it waits one `ORK_CLEANUP_INTERVAL`
and then resumes where it stopped, so an outage of the cluster or the store is
not walked through at full speed. One run that keeps failing among others does
not slow the drain. A backlog of retired runs therefore clears at the store's and the
cluster's speed, a batch at a time; the next ticked pass walks from the start
again, so a run a drain passed before it was due is examined once it is.

Cleanup **fails closed**: if the retention policy or any namespace's own value
is unreadable, or the stored policy holds no positive maximum run retention,
that iteration deletes nothing and leaves the backstop as it is; an archived run the cluster
reports as STILL RUNNING is refused rather than retired (deleting would
terminate it, and a run is archived only at its end, so it is a defect to
surface); per-run storage failures are logged and retried by a later
pass; a repeated pass is a no-op because the `artifacts_cleaned` sidecar
records what was done.

**The archive sweep** runs on every `ork` replica whether or not cleanup is
enabled, because it only writes and the cluster's own retention fires either
way. A run's terminal publish writes its archive, so a run terminated from
outside the workflow runs nothing that could, and a run whose ending object
storage refused has that write refused too. Each pass lists the runs the
cluster holds that closed at least `ORK_CLEANUP_INTERVAL` ago, asks the archive
whether each has a body, and builds any missing archive
from the run's history, the same body a run's own write leaves: the run a live
`GetRun` answers, and its whole stream. It stores nothing, so any replica's pass
is complete and two replicas converge. From then on the run is an ordinary
archived run: listed, retired at its namespace's run retention, readable from
any replica after the cluster lets it go. Cleanup deletes a run's execution
only once its archive body is written, so a run whose execution it deleted and
whose storage the next cleanup pass removes is archived throughout: no pass
counts it at risk. Its cost is one `HEAD` per finished
run the cluster holds, on every replica, every pass: at one run a second and the
default 96 hours in the cluster, about 350,000 an hour per replica. Raising
`ORK_CLEANUP_INTERVAL` lowers that, but two intervals must stay well below the
time a run has in the cluster: a run waits out one interval and then the next
pass, and one deleted before a pass looks at it leaves nothing to report. Each
pass logs an error when two intervals reach that time. What cannot be recovered
is said:
Of a run that was resumed it asks about the newest ending, which the cluster
names, and dates what is at risk by that ending's close; it lists the runs a
resume marked once a pass, and asks the cluster about those alone.

- events lost from an earlier part of a long run, and numbers the run never
  published, are `gap` lines (`docs/STORAGE.md`);
- a record of the run's tasks that is gone or does not decode is replaced by the
  one before it, and the run's `Error.details` says its tasks are shown as of an
  earlier event; when that one cannot be read either, the run's name, input and
  outcome come from its history, its tasks are not shown, and `Error.details`
  says so. A run with no error of its own gets `RUN_RECORD_INCOMPLETE`
  (`docs/REASONS.md`), and keeps its status: a run that succeeded still reads
  `SUCCEEDED`.

A read that fails in a way that may heal, such as object storage not answering,
writes nothing and is tried on the next pass: an archive is immutable, so an
outage's holes must not be written into one.

**What it cannot do.** The cluster fixes a run's deletion when the run closes,
as its close plus the cluster's retention at that moment, and nothing a client
does postpones it afterwards: raising the retention moves only runs that close
later. (Read in the source of Temporal server 1.32.0:
`GenerateDeleteHistoryEventTask` and `executeDeleteHistoryEventTask`; the
`temporalio/temporal:1.10.1` image this repository pins bundles 1.32.2, a patch
release of it. It has not been tested against a running cluster.) So a
finished run with no archive is **lost** if object storage is down at every pass
from a cleanup interval after its close until that deletion: by default 95 hours
of the 96 the maximum run retention and `ORK_CLEANUP_RETENTION_BUFFER` add up
to. Nothing is left to say it existed. A run that already has its archive is
not at risk, and neither is a run that has not finished. While the risk stands,
every pass logs an error naming the runs nearest to expiry and when the first of
them expires, and sets `ork.archive.sweep.unconfirmed` and
`ork.archive.sweep.earliest_expiry` (§7, "Lifecycle metrics"); alert on the
first. A pass that cannot see sets `ork.archive.sweep.list_failed` or stops
advancing `ork.archive.sweep.last_success`; alert on those too, because a blind
sweep cannot count what it did not see. While object storage is down the pass
cannot tell an archived run from one that is not, so it counts every finished
run it holds, and its figures are an upper bound. A longer outage than you can
afford calls for a larger `ORK_CLEANUP_RETENTION_BUFFER`, which helps only the
runs that close after it is set.

**Force cancels and the signing keys.** A force cancel is signed and verified
with the engines' keys from the published copy each engine holds, so it works
through a storage outage only while that copy is at most
`identity.keys_copy_max_age` old; past it every force cancel is refused
`unavailable`, and an ordinary cancel still works. Raise the setting ahead of
planned maintenance of the object store. A fleet in which some engines hold no
key answers `no_signing_key` from those, and works from the others.

**A force cancel's audit records** are written as it goes, and tried again
until it ends. One that could not write them, because object storage was down,
has them written as its run is archived, from the signed decision and record
the cluster holds; each says it was backfilled. The sweep archives such a run
only once they are written, except in its last pass before the cluster deletes
it.

**A force cancel nobody can verify.** A run whose close carries a force
cancel's record cannot be read, and is not archived, while the keys that record
was signed under cannot be read: a later pass may decide it. Within three
cleanup intervals of the cluster's delete time, by the cluster's retention as
last read, the sweep stops waiting and archives it `CANCELED`
`RUN_FORCE_CANCEL_UNVERIFIED`, naming nobody ([REASONS.md](./REASONS.md)). Each
one is an error in the log and counts as `unverified` beside `archived` in
`ork.archive.sweep.runs`. For a resumed run, that last archive also needs
object storage to answer for the ending its resume set aside; while it does not,
the run stays unarchived and is counted at risk.

An archive write that stops short, on all three attempts of the run's own
publish, leaves no body, because the body is its last write. The run reads as
not archived and the sweep finishes it. Cleanup never retires a run the cluster
still holds until its body is there. A release before this wrote the body first,
so a write of that time that stopped short keeps its body: the run reads by id,
and the sweep does not repair it, so it is not listed and not retired.

**A run whose payload key no engine holds.** A finished run whose payloads
were sealed under an engines' payload key no engine holds is counted at risk
with that cause, apart from any other failure; each pass logs it and reports
it on `ork.archive.sweep.key_unavailable` (§7, "Lifecycle metrics"). At its
final pass, at least two cleanup intervals before the cluster deletes it, the
sweep archives it from what is plaintext — who the run is, from its memo, its
newest record, and one gap line, reason `PAYLOAD_KEY_UNAVAILABLE` — and counts
it as `archived_without_key` beside `archived` in `ork.archive.sweep.runs`.
The sealed start, events and values are then lost permanently, even after the
alert `OrkStackArchivedWithoutKey` clears; the archive states the loss as a
gap. Restoring the engines' payload key file the runs were sealed under, from
where the deployment keeps it, to every engine, readable by the engine's user
only, lets runs still open be archived whole. A pass cut short (its index
listing or object storage failed) keeps the gauge's previous value.

**Workload artifact bytes are not reclaimed automatically.** The archive
records which objects each run references, and `DeleteUnreferencedObjects`
can delete an object no archived run claims, but the cleanup worker does not
call it: it would be a scan of the whole reference index, not a delete under
one run's prefixes. A bucket lifecycle rule is the operational answer for
`orkflows/` (and `objects/` on `local`); choose its expiry by how long archived
artifact references must stay readable — `orkctl run artifact provenance`
reports `bytes_present: false` for bytes a rule removed.

**Bucket lifecycle rules** expire objects by age regardless of retention, and
are the only retention for the prefixes nothing in OrkStack deletes. Each
rule below changes no recorded result, only how far back a read can look —
provided its expiry is longer than any run lasts (artifact bytes expired
under a running run fail its dependents' input staging):

| prefix | what a rule shortens |
|---|---|
| `metadata/logs/` | task output of finished runs (`orkctl run logs`) |
| `metadata/attempts/` | per-attempt records (`orkctl run attempts`, the flake index, usage and budgets). A record a rule has expired, or a lost Orker's, reads as missing evidence, never as reclaimed; a retired run's reads as reclaimed, with its run retention, once the cluster no longer holds the run |
| `orkflows/`, `objects/` | artifact bytes; references stay, `bytes_present` turns false |
| `metadata/audit/` | the control-plane audit trail (`orkctl admin audit`); no setting shortens it |
| `metadata/deliveries/` | webhook delivery records (`orkctl webhook deliveries`); a log, never a queue |
| `metadata/delivery-bodies/` | bodies of webhook deliveries still being sent; each delivery deletes its own when it settles, so a rule only reclaims those of a delivery stopped from outside. Keep it at a day or more: a shorter rule can expire a body before its last attempt, which then records the body as gone |
| `metadata/memo/` | cached-task memos; keep the rule no shorter than `ORK_CACHE_MAX_TTL` (a memo past it can never be reused anyway) |

Do not expire the other prefixes: `metadata/orkflows/`, `metadata/namespaces/`,
`metadata/settings/`, `metadata/triggers/` and `metadata/webhooks/` are
definitions and registries; `metadata/commits/` holds the commits a retry
adopts, `metadata/snapshots/` what live reads need and `metadata/run-context/`
what a live run's tasks read about it, all three reclaimed by cleanup at
retention; `metadata/runs/`, `metadata/run-resumes/` and
`metadata/index/` are the archive; and `metadata/idempotency/` holds the
permanent claim heads and protocol activation record, never GC'd or deleted by
OrkStack, whose expiry by a rule could let a second run start under one key.
That includes `metadata/snapshots/{ns}/{run}/continuations/`: the event
segments, switch snapshots and saved state a run that carried on into a fresh
history wrote (§2, "Runs that span several executions"). A live run reads its
segments for its whole life and its archive is built from them, so a rule that
expired one would turn part of the run's stream into a recorded gap. The
full `{seq}.pb` snapshots of a run that writes snapshot overlays are the same:
its `{seq}.ovl` overlays name them, so a rule that expired one would make the
run's live state at those events unreadable (§5, "Snapshot overlays").

```bash
# SeaweedFS or AWS S3: expire task logs after 30 days.
mc ilm rule add local/orkstack-artifacts --prefix "metadata/logs/" --expire-days 30

# AWS S3: the same rule.
aws s3api put-bucket-lifecycle-configuration --bucket orkstack-artifacts \
  --lifecycle-configuration '{"Rules":[{"ID":"ork-task-logs","Status":"Enabled",
    "Filter":{"Prefix":"metadata/logs/"},"Expiration":{"Days":30}}]}'
```

**Abort incomplete multipart uploads.** An Orker uploads an output artifact
larger than 64 MiB in 16 MiB parts, four at a time, so a failed part is
re-sent alone rather than the whole artifact. A failed upload is aborted, but
an Orker killed mid-upload leaves its parts in the bucket, invisible to every
listing and still billed. Add one bucket-wide rule that collects them; it
touches no complete object:

```bash
# SeaweedFS needs no rule: it removes incomplete uploads itself, after
# `stale_uploads_expiry` (24h by default; `mc admin config get local api`).

# AWS S3
aws s3api put-bucket-lifecycle-configuration --bucket orkstack-artifacts \
  --lifecycle-configuration '{"Rules":[{"ID":"ork-abort-incomplete-multipart","Status":"Enabled",
    "Filter":{"Prefix":""},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]}'
```

A `put-bucket-lifecycle-configuration` call replaces the bucket's whole rule
set, so put this rule in the same document as any expiry rules above.

Retention is separate from `orkctl orkflow delete`, which removes an
Orkflow's stored versions only after its run-safety gate proves no affected
run is live; neither deletes archived run records.

### Versioning is off until you set a build id

With no `ORK_BUILD_ID`, both binaries register unversioned workers and every
run goes to whatever is polling. That is what keeps a
single-process `make run-ork` + `make run-orker` working with no configuration
at all, and it is deliberate: a build id is the release's identity and there is
no sane value to invent for it.

`ORK_DEPLOYMENT_NAME` *does* have a default, so **one variable turns versioning
on in the workers**:

```bash
export ORK_BUILD_ID="2026.08.16-a1b2c3d"     # → deployment "orkstack", version "orkstack.a1b2c3d"
```

Both binaries print what they resolved, on every boot:

```
level=INFO msg="worker deployment versioning" enabled=true deployment=orkstack \
  build_id=2026.08.16-a1b2c3d version=orkstack.2026.08.16-a1b2c3d \
  run_workflow_behavior=Pinned claim_workflow_behavior=AutoUpgrade \
  schedule_fire_workflow_behavior=Pinned event_worker=unversioned
```

A deployment name may not contain `.` — the cluster reserves it. Both binaries
refuse to start on one rather than let the server reject it on the first poll.

### …and the first versioned release needs one call on the cluster

Registering a version does not route anything to it. Until the deployment has
a **Current Version**, the task queue's current version is nil, and

> A nil Current Version represents all the unversioned workers
>
> — `api@v1.64.0/workflowservice/v1/request_response.pb.go`,
> `SetWorkerDeploymentCurrentVersionRequest.BuildId`

which a versioned release does not have. So a deployment's first versioned
release, the first to set `ORK_BUILD_ID`, boots two healthy, polling workers
that receive **nothing**:
submitted runs sit at `HistoryLength 2` (`WorkflowExecutionStarted`,
`WorkflowTaskScheduled`), no pending activities, indefinitely. Nothing in the
logs says why, because nothing is wrong with the workers.

One call fixes it, and no worker has to restart:

```bash
orkctl release promote "$ORK_BUILD_ID"
```

`release promote` and `release rollback` name the release current now and
the one that will be, and ask for confirmation before they write; in a
script (no terminal on standard input) they refuse unless given `--yes`.

`orkctl release` speaks OrkStack's own vocabulary — a **release** is one build
of `ork` and `orker` deployed together — and reads the deployment, the
namespace and the cluster address from the engine it talks to, so there is
nothing to pass by hand. It refuses, with nothing changed, while the release
could not carry what it would take: no engine of it running, a pool in use
with no uncordoned Orker of it, a pool that hosts pins with no pin host of it,
a pool whose Orkers host event-source instances with no fit source host of it,
or **runs started before versioning still executing** (§3.5) — the refusal
names each and what to start or wait for. The raw cluster
command it makes underneath is listed in §4, "Underneath: the cluster commands".

Backlogged runs start within seconds of it. §3 step 0, "First versioned
release only", is the full procedure; every release after that inherits a
Current Version from its
predecessor, and takes over with the same call at §3 step 4
(`TestIntegration_AVersionedReleaseIsIdleUntilItsVersionIsCurrent`).

---

## 2. One deployment spans both binaries

`ork` and `orker` are **released in lockstep as one version**. This is not a
convention; it is what makes the pinning guarantee hold.

Temporal routes the activities of a `PINNED` workflow to the workflow's own
Deployment Version — with one exception:

> Activities of `PINNED` workflows are sent to the same Deployment Version.
> Exception … when the activity Task Queue workers are not present in the
> workflow's Deployment Version, in which case the activity will be sent to the
> **Current Deployment Version of its own task queue**.
>
> — `api@v1.64.0/enums/v1/workflow.pb.go`, `VERSIONING_BEHAVIOR_PINNED`

So if the Orker polling `ORK_ORKER_QUEUE` does not carry the engine's exact
`(ORK_DEPLOYMENT_NAME, ORK_BUILD_ID)`, the exception fires and an in-flight
run's tasks land on whatever is current — a newer Orker build, mid-run. Setting
`ORK_BUILD_ID` on the engine and forgetting it on the Orker is therefore the
one misconfiguration to watch for. Check both boot lines print the same
`version=`.

### What is versioned, and what is not

| worker | queue | versioned | behaviour |
|---|---|---|---|
| run worker (`ork`) | `ork-tasks` — **fixed** | yes | `RunWorkflow` = **Pinned**, `ScheduleFireWorkflow` = **Pinned**, `WebhookDeliveryWorkflow` = **Pinned**, `ClaimHeadWorkflow` = **AutoUpgrade** |
| Orker (`orker`) | `ORK_ORKER_QUEUE` (default `ork-tasks`) | yes | task activities only; must match the engine |
| projection worker (`ork`) | `ork-engine-events` | **no** | `PublishEvent`, and a webhook delivery's `SendWebhookAttempt` and `SettleWebhookDelivery` |

**`ORK_ORKER_QUEUE` does not move the engine.** It names the queue Orkers poll
and the queue the engine dispatches task activities to. The queue that hosts
`RunWorkflow` and the idempotency claim executions is `internal/task.DefaultQueue` — the
constant `ork-tasks` — whatever `ORK_ORKER_QUEUE` says (`cmd/ork/main.go`,
`queuesFor`; `TestQueues_OrkerQueueMovesTaskExecutionOnly`). With the variable
unset both names are `ork-tasks` and the distinction is invisible; set it, and
one release polls two queues:

```
msg="temporal workers started" task_queue=ork-tasks event_queue=ork-engine-events \
  orker_queue=ork-tasks-gpu-pool
```

One value is refused: `ORK_ORKER_QUEUE=ork-engine-events` is the projection
worker's own queue, so every task activity would be dispatched to it and the
pool a document names would resolve to the engine's internals. Both binaries
report it and exit at boot rather than starting — `task.ResolvePoolBinding`
refuses the channel wherever it came from, and `ork` checks it again against
its own queues (`cmd/ork/main.go`, `queues.validate`;
`TestQueues_RefuseAnExecutionChannelThatIsTheEnginesOwnEventQueue`).

Under versioning both appear, separately, in that version's poller list — the
engine's queue as a **workflow** poller and the Orker's as an **activity**
poller. That is the shape `orkctl release status` reads (§3 step 2: engines on
the one, Orkers per pool on the other), and reading it as one name aborts
healthy rollouts.

**Why `RunWorkflow` is Pinned.** It interprets a DAG whose scheduling order,
event sequence and activity arguments are decided by current code. Change the
ready-task ordering, the event counter, or the shape of the task activity
input, and replaying a half-finished history against the new build produces a
different command stream — a non-determinism error that kills a run the
operator did nothing to. AutoUpgrade would hand exactly that history to the new
build on its next workflow task. Pinned lets the run finish on the code that
started it.

**Why a schedule's fire is Pinned.** `ScheduleFireWorkflow` is the action
every Orkflow schedule takes: it prepares one run (a local activity on the run
worker) and starts it as its child, then lives exactly as long as that run so
the schedule's overlap policy applies to the run. It is pinned for the reason
`RunWorkflow` is, and it costs nothing more: it holds open no version its run
does not already hold open, and its child run is pinned to the same version. A
fire opened before a rollout finishes, with its run, on the version that
opened it; a fire started after the switch runs on the new version
(`internal/engine/schedule_integration_test.go`).

**Why a webhook delivery is Pinned.** `WebhookDeliveryWorkflow` is one
delivery: an activity that makes one `POST`, retried by its policy, and one
that records the delivery ([WEBHOOKS.md](WEBHOOKS.md), "Attempts and
retries"). It lives about a minute at the default policy, so it holds its
version open no longer than the runs whose transitions queued it, and its
history never replays on a build it did not start on. Its activities run on
the unversioned `ork-engine-events`, so while engines of a release older than
the one that queued a delivery still poll it, an attempt can reach one that has
no such activity; that attempt fails and counts against the delivery's four.
Finish a rollout's engines before relying on delivery during it.

**Why `ClaimHeadWorkflow` is AutoUpgrade.** It binds one submission snapshot,
attaches once the claim-head CAS succeeds, runs its TTL timer and releases its
slot through one activity; its command stream is independent of run semantics,
and it lives for `ORK_IDEMPOTENCY_TTL` (default 24h). Pinning it would strand
a long-lived claim holder on a version you want to decommission, and that
version would never report `Drained`. The legacy `IdempotencyClaimWorkflow`
type is registered and polled only by pre-cutover releases; this release
neither registers nor polls it, old histories are not replayed, and residual
old-API requests find no worker or binding and cannot start. The new attach,
unattached-deadline, release-activity and internal-deadline command paths enter
only through `workflow.GetVersion` gates with recorded history fixtures.

**Why the projection worker is unversioned.** `PublishEvent` writes the read
model and the archive from arguments the workflow already computed. It carries
no run semantics, and it must stay executable by *any* live replica of *any*
version — that is what lets every replica answer a read for every run. With no
versioned poller on `ork-engine-events`, the exception clause above routes
those activities to the queue's own current version, i.e. to the unversioned
pollers. `internal/engine/versioning_rollout_integration_test.go` asserts this
directly: in a rollout, a v1-pinned run's remaining events are published by a
replica the v1 release does not contain.

**A child run is a `RunWorkflow` its parent starts.** A composed task
(`uses: orkflow:`, `docs/DSL.md` "Composition") starts its child run as a
child workflow of the parent, on the **run channel the parent runs on**
(`ork-tasks`, never `ORK_ORKER_QUEUE`), with the parent-close policy
`REQUEST_CANCEL` and no retry or timeout of its own. A child started by a
Pinned parent on a queue of the parent's own version starts on that version —
Temporal's inheritance rule — so the child's plan, which the parent's release
built at submit, is interpreted by that same release's code; a child started
after a rollout's switch still runs on the parent's version
(`internal/engine/versioning_compose_integration_test.go`, the observation
rather than an assumption). A parent holds its release open until its
children end, exactly as any running run holds it, and `orkctl release`
counts a child as the run it is.

### Schedules: what the cluster shows

An Orkflow schedule (`docs/ORKFLOW_SCHEDULES.md`) is a Temporal Schedule and
nothing else. Operators who look at the cluster directly will see:

- `temporal schedule list` shows each one as `ork-schedule/{namespace}/{name}`,
  with the OrkStack identity in its memo and the authored record as its
  action's argument;
- each fire is a `ScheduleFireWorkflow` execution with id
  `ork-schedule-fire/{schedule id}-{nominal time}` on `ork-tasks`, and the run
  it starts is an ordinary `RunWorkflow` child with an `ork-…` id;
- a schedule's fire workflows retire with the cluster's execution retention
  (derived from the maximum run retention), so a recent fire older than that
  reads `unavailable` in `orkctl schedule get` — never blank, never
  successful. The schedule itself is not subject to that TTL.

Editing a schedule with the `temporal` CLI edits the record itself and is not
supported, on the same terms as editing the bucket by hand: the authored spec
travels inside the schedule's action, and `ork` logs a warning when the
cluster's policy no longer matches it. Change a schedule with
`orkctl schedule update`.

### Runs that span several executions: what the cluster shows

A run whose history grew past its budget carries on into a fresh history: it
continues as new, so on the cluster it is a chain of executions — generations
— under one workflow id, its run id. This is an operator-only view; every
OrkStack surface shows one run, with one id, one event stream and one archive.
Operators who look at the cluster directly will see:

- `temporal workflow list --query 'WorkflowId="ork-…"'` lists one record per
  generation; every closed one has status `ContinuedAsNew`, and only the
  newest is `Running` (or its final status). Each record's `StartTime` is its
  own generation's, so the run's own `created_at` travels in the
  `orkflow_created_at` memo, which every record of the chain carries.
- `temporal workflow show --workflow-id ork-…` shows the current generation:
  its start carries an empty run-id argument and the reference to its saved
  state, and its events begin after the carried sequence. The events of
  earlier generations are in their immutable event segments under
  `metadata/snapshots/{ns}/{run}/continuations/`, which every read follows.
- the cluster's index writes a switch's closing and starting records
  independently, in an order it does not guarantee, so for a moment a run can
  show as two `Running` records or only as the one that just closed. OrkStack
  deduplicates by workflow id, treats a `ContinuedAsNew` record that closed
  within the last **hour** (the switch-visibility window, W) as its run still
  live, and settles such records with one batched listing by id per 100 runs —
  a describe only for a run still caught between its two records. Every
  liveness question — lists, the deletion gate, admission, release and drain
  counts — therefore counts such a run once and never as gone. The assumption
  is that the index shows a switch's successor within W; the server contract
  test records the lag the test cluster shows (`TestIntegration_ContinueAsNewServerContract`,
  item j). A cluster whose visibility takes longer than an hour to index a
  switch can briefly under-count a switching run.
- retiring a run deletes every generation, oldest first, then the current one
  by its own execution id (the cleanup worker does this; an execution
  already gone counts as deleted).

To list the runs carrying on right now:
`temporal workflow list --query 'WorkflowType="RunWorkflow" AND ExecutionStatus="ContinuedAsNew"'`
returns the closed generations, and their workflow ids are the runs.

---

## 3. Rolling a release forward

```bash
NEW=2026.08.23-c4d5e6f      # v2
OLD=2026.08.16-a1b2c3d      # v1, currently serving
```

Every step is an `orkctl release` command against any engine replica, of
either release. Nothing is stored by OrkStack between them: the cluster's
routing is the only record of which release takes new runs, and every command
reads it fresh.

```text
$ orkctl release status
deployment:  orkstack
current:     2026.08.16-a1b2c3d since 2026-09-24T09:02:11Z
ramping:     -

RELEASE             ROLE       ENGINE  ORKERS  POOLS SERVED    RUNS  STATE
2026.08.16-a1b2c3d  current    2       4       build,gpu,main  14    serving
2026.08.23-c4d5e6f  candidate  1       2       gpu,main        0     not ready (1 blocker)

2026.08.23-c4d5e6f cannot take new runs yet:
  - pool "build" is in use (orker-b45e of release 2026.08.16-a1b2c3d serves it) and no Orker of release 2026.08.23-c4d5e6f serves it, so tasks its runs send there would not run on its own Orkers. Start one with ORK_BUILD_ID=2026.08.23-c4d5e6f ORK_ORKER_POOL=build.
```

Steps 1–6 are every release that has a predecessor. **The very first versioned
release of a deployment has none, so start at step 0** — skip it and the
release runs nothing at all (§1).

0. **First versioned release only: make it current before you rely on it.**

   ```bash
   FIRST=2026.08.02-0a1b2c3
   ORK_BUILD_ID=$FIRST ./bin/ork &
   ORK_BUILD_ID=$FIRST ./bin/orker &

   orkctl release status            # FIRST is a candidate, nothing is current
   orkctl release promote "$FIRST"  # refused while it cannot carry new runs
   ```

   Runs submitted before the promotion are backlogged, not lost: they start
   within seconds of it and no worker restarts. If you are switching a system
   that is already serving unversioned traffic, read §3.5 first — `promote`
   refuses while runs started before versioning are still executing.

1. **Start v2 alongside v1.** Same namespace, same pools, new `ORK_BUILD_ID`.
   Do not stop anything yet.

   ```bash
   ORK_BUILD_ID=$NEW ./bin/ork &
   ORK_BUILD_ID=$NEW ./bin/orker &
   ```

   In a replicated deployment (§0) that means **all** of v2: every `ork`
   replica and an Orker in every pool the release dispatches to, with a pin
   host wherever v1 hosts pins. v1's replicas stay up and keep serving the API
   — the two releases coexist behind one address, and which release a new run
   executes on is the cluster's routing, never the replica the client happened
   to reach: after the switch, a run submitted **to a v1 replica** executes
   wholly on v2.

   **Start v2's engines before its Orkers, and point `orkctl` and the web UI
   at a v2 replica from then on.** An engine reads an Orker's answers
   (`DescribeOrker`, a failed attempt's detail) with its own build's types.
   From v0.4.0 an engine drops a field it does not know, so it reads an Orker
   of a later release correctly. An engine of v0.3.1 or earlier refuses the
   whole answer instead, so upgrading from it, **upgrade every engine before
   any Orker**: to a v0.3.1 replica every v0.4.0 Orker reads unavailable in
   `orkctl orker list`, counts as not answering in a submit's pool checks and
   in `orkctl release status` (`UNVERIFIED`, which blocks `ramp` and
   `promote`), and a cordon it sends is applied but answered with an error.
   A task's output is masked (`orker.log.mask_secrets`) only once its pool's
   Orkers run v0.4.0: until then they run it unmasked, as they always did.
   The other direction needs no order: an Orker stays strict on what it is
   sent, and a newer engine asks a pool's Orkers before sending one a field
   it may not know ("Fan-out, caching and failure handlers need every Orker of
   a pool on a release that supports them").
   A release that changes the stored access document's format must reach
   every engine before any engine writes the new format: an engine that cannot
   decode the document it reads refuses every caller but configured admins
   ([ACCESS.md](./ACCESS.md#a-document-this-release-cannot-use)).

2. **Check v2 can carry the work:**

   ```bash
   orkctl release status
   ```

   v2's `STATE` reads `ready` when nothing blocks it. Otherwise every blocker is
   listed with what to start, in OrkStack's words: no engine of v2 running; a
   pool **anybody is serving now** with no uncordoned Orker of v2 (from the
   Orker inventory, so a pool that is quiet today is still judged); a pool
   that hosts pins with no pin host of v2; a pool whose Orkers host
   event-source instances with no fit, uncordoned source host of v2
   (`SOURCES_NOT_HOSTED`); an engine of v2 that cannot hold
   concurrency limits while a limit has runs holding or waiting
   (`CAPABILITY_MISSING`); or an Orker that did not answer (`UNVERIFIED` — a
   read that could not be made is never a pass). A count
   the cluster could not give reads `unknown`, never 0.

3. **Ramp** (optional but recommended):

   ```bash
   orkctl release ramp "$NEW" --percent 10
   ```

   New runs split between the releases. Watch error rates. Raise the
   percentage as confidence grows; `--percent 0` returns every new run to v1.
   A ramp above 0 runs the same check as promote and is refused on the same
   blockers.

4. **Make v2 current:**

   ```bash
   orkctl release promote "$NEW"
   ```

   ```text
   release 2026.08.23-c4d5e6f is current (was 2026.08.16-a1b2c3d).
   New runs start on 2026.08.23-c4d5e6f; the 14 runs executing on 2026.08.16-a1b2c3d finish there.
   Keep 2026.08.16-a1b2c3d running until "orkctl release wait 2026.08.16-a1b2c3d" exits 0.
   ```

   From this moment every **new** run executes on v2. Every run already in
   flight stays on v1 and finishes there. The command returns only after the
   engine's own channel — what dispatch reads — reports the new routing, or
   says out loud after 10 s that the change is recorded but not yet applied.

   A promotion is refused, and nothing is written, when the routing changed
   since the command's own read (`the releases changed since you read them`):
   read again and decide again. There is no override flag; the cluster's own
   commands remain (§4, "Underneath").

5. **Wait for v1 to drain — do not skip this:**

   ```bash
   orkctl release wait "$OLD" --timeout 2h
   ```

   ```text
   waiting for release 2026.08.16-a1b2c3d to drain…
     09:15:40  3 runs, 1 pin   draining (checked 09:13:02)
               pin "build" of run ork-… on orker-7f3a, expires in 0h41m
     09:31:02  1 run, 0 pins   draining (checked 09:28:40)
     09:47:25  0 runs, 0 pins  drained
   release 2026.08.16-a1b2c3d is drained; its engines and Orkers may be stopped.
   ```

   It exits 0 only when the cluster reports v1 drained **and** no Orker of v1
   hosts an open pin **and** every Orker answered; 4 at `--timeout` (default
   1h), naming every run and pin left; 1 when v1 takes new runs, is unknown,
   or the engine stops answering. The cluster refreshes its drain verdict on a
   delay of minutes (three by default; the development stack and the proofs
   shorten it to seconds, §4 "Underneath"). `wait` is a loop in `orkctl`;
   nothing server-side holds rollout state.

   Stopping v1 while it is still draining strands its runs: their tasks stay
   scheduled and unstarted and the runs stay `RUNNING` until v1's workers come
   back, and then finish on v1. **v2 does not pick those tasks up** — if the
   §2 exception ever fired here, an in-flight run's remaining tasks would run
   silently on a newer Orker build, the thing this document exists to prevent
   (`TestIntegration_APinnedRunStrandsWhenItsVersionsOrkerStopsBeforeDrained`
   fails the day that changes).

   **This order is required, not advice.** Until `release wait` exits 0, keep
   at least one Orker of v1 taking work, **uncordoned and not stopping**, on
   every pool v1 served. A stopping Orker finishes what it runs but takes no
   new task, and a cordoned one polls nothing, so stopping *or cordoning* the
   last Orker of v1 on a pool strands its runs' next tasks exactly as above: the
   next step of a DAG, a fan-out item, and a task an Orker handed back all wait
   for an Orker of v1 on that pool (`TestIntegration_HandBackDuringARolloutWaitsForItsOwnRelease`).
   While v1 has runs in flight, `orkctl release status` and `wait` name such a
   pool, as a warning that changes no exit code: `release v1 has 3 runs and no
   Orker taking work on pool gpu; a task they send there waits until one does`
   (`Release.unserved_pools`). The waiting task says the same on the run:
   `orkctl run get` prints `fetch waits: waiting for an Orker of release v1 on
   pool gpu; none takes work (1 stopping)` (`TaskRun.pending_reason`, derived
   on read from the run's release and this replica's Orker inventory, never
   stored, and omitted when either cannot be read). To recover, start an
   Orker with v1's `ORK_DEPLOYMENT_NAME` and `ORK_BUILD_ID` on that pool, or
   uncordon one; the tasks then run on it. Run each release's Orkers as their
   own Deployment (or ECS service, or systemd unit) and remove the old one only
   after `release wait`: a rolling update of one Orker Deployment from v1 to v2
   stops v1's last Orkers early, which is exactly the stranding above.

6. **Stop v1** once `release wait` exits 0 — every replica and every Orker
   carrying that build id. Its Orkers are idle by then and exit at once,
   whatever their stop grace. Stopping *some* of them earlier is safe while
   another Orker of v1 keeps taking work on each pool v1 served (step 5); the
   release is what must not disappear while runs are pinned to it. An Orker
   that hosts an open pin must not be stopped before the pin closes:
   `orkctl orker drain <orker>` waits for exactly that. A run holds its release
   while it waits on an **awaited task** (at most 30 days, the cap on
   `await.timeout_seconds`), while any fan-out item is unsettled, while a
   composed child runs (children are counted as runs), and while a failing
   run's failure handlers run.

**Keyed submissions across the idempotency claim-head cutover.** A release
that carries the claim-head protocol neither registers nor polls the legacy
`IdempotencyClaimWorkflow`. Stop and drain old engines — their API endpoints,
listeners and workers — before promoting the release to current; once it is
current, legacy claim executions have no old worker. Keyed submissions pause
`CLAIM_PROTOCOL_UNAVAILABLE` until the deployment's protocol activation record
is `active` with no routing reservation, and every routing change (promote,
ramp, rollback) briefly reserves in that record; retry a keyed submit after
the reservation clears. Unkeyed submissions, schedules and event sources
continue unaffected; triggers share submit's keyed refusal. Run the internal
activation tool described in §5, "Idempotency keys", after the old processes
are drained and one of its activation paths holds.

The rollout is held end to end by
`TestIntegration_PinnedRunFinishesOnItsOwnVersionWhileNewRunsMoveOn` (the run
in flight at the switch finishes wholly on v1, including the task scheduled
after it) and, through `orkctl`, `TestIntegration_ReleaseRolloutThroughOrkctl`.

**Why OrkStack's check is stronger than the cluster's own.** The cluster
refuses a promotion only for a version no poller was ever seen on, and for one
missing a channel the current version polled *only if that channel had work
recently* — a pool whose work arrives weekly passes on a quiet day. It knows
nothing of cordons, pin hosts, or runs started before versioning.
`orkctl release` judges every pool anybody is serving, from the Orker
inventory, and leaves the cluster's guards on underneath.

### Releases that add Orkflow constructs

A stored Orkflow version outlives the release that created it. An older
engine refuses to *create* a construct it does not know, but asked to *run* an
already-stored version it decodes the definition with unknown fields dropped.
So, during a ramp, create a document that uses a construct only once the
release that introduced it is Current (versioned) or on every replica
(unversioned); and before rolling back past it, stop submitting versions that
use it. What an older release does with each:

| construct | an older release running a stored version that uses it |
|---|---|
| `await:` | treats the await as a container task and fails it — explicit |
| `each:` (fan-out) | runs the node once as a plain task, staging no items for its dependents; fails `RENDER_FAILED` only if `with:` reads `.each` — **silent** otherwise |
| `uses: orkflow:` | an older run worker cannot decode the start (`Task.orkflow`, `RunPlan.children`) and retries the workflow task until a new worker takes it — under Pinned, possibly never; a composed task reaching an older Orker fails `IMAGE_NOT_PINNED` |
| `outputs:` | returns the values of the tasks no other task needs instead of the declared outputs — **silent** |
| `join:` | runs every task as `all_succeeded`: a `none_failed` re-join is skipped (visible), but an **`any_failed` failure handler runs after its needs SUCCEEDED** (a rollback after a successful deploy) and an `all_done` handler only on success — **silent and destructive** |
| `cache:` | runs every task uncached; memos left behind are inert — benign |
| schedules | no `ScheduleFireWorkflow` is registered, so a fire cannot start — pause or delete every schedule (`orkctl schedule pause`/`delete`) first |

Before rolling back past join policies, hold every namespace whose current
versions declare a failure handler (or promote versions without one), then
release the hold only once none declares one or the deployment is rolled
forward again:

```bash
orkctl namespace update NS --hold "rolling back past join policies"
orkctl release rollback "$OLD"
orkctl release wait "$NEW"        # runs already on the newer release drain there
```

Runs already executing on the newer release — items, children and failing
runs included — stay pinned there and must drain (`orkctl release wait`). The
Orker-side half of fan-out, caching and failure handlers is checked at submit
per pool (§1, "Fan-out, caching and failure handlers need every Orker…").

---

## 3.5 Turning versioning on for a system that is already running

Steps 1–6 move runs between two versions. Turning versioning on for the first
time moves them from *no* version, and that is not symmetric: a run that
started unversioned has **nothing pinning it**.

> Workflow execution does not have a Versioning Behavior and is called
> Unversioned. This is the legacy behavior.
>
> — `api@v1.64.0/enums/v1/workflow.pb.go`, `VERSIONING_BEHAVIOR_UNSPECIFIED`

So when the first version becomes Current, an unversioned run in flight
**upgrades onto it** at its next workflow task, and is pinned there from then
on: a run whose first task was executed by an unversioned Orker finishes on
the first version, and its second task runs on that version's Orker.

That is convenient — nothing strands — but it is the one moment when a
**partial history meets a different build**: the new version replays what the
unversioned build wrote. Pinning cannot protect it, because the run was not
pinned when it started. Two ways to handle it:

- **Drain first (safest, and the only safe option when the code changed).**
  Stop submitting (`orkctl namespace update NS --hold REASON` per namespace),
  let running runs finish, then do §3 step 0. Nothing is ever replayed across
  builds. `orkctl release promote` enforces this: while no release is current
  and a run started before versioning is still executing, it refuses with
  `N run(s) started before any release was current are still executing`.
- **Switch live** — a raw procedure only (§4, "Underneath"), because OrkStack
  cannot verify the two builds are identical. Safe only when the versioned release is the *same binary*
  as the unversioned one already serving — the usual case, since a build id is
  a label on a build you are already running. Same binary means the same
  command stream by construction, which is the only thing that makes replaying
  an unversioned run's partial history onto the new version a non-event.

  It is **not** made safe by the replay guards in §6. Those guards compare current code against a fixture recorded at
  a known commit; they say nothing about whatever build is running in your
  cluster right now, and a fixture is only "older" than the code once someone
  commits a change after recording it.

  Worse, a live switch across an actual code change is exactly what breaks:
  an unversioned run whose recorded command stream no longer matches the new
  workflow body fails its next workflow task with a determinism violation.
  `TestCommittedHistory_CatchesAnEmitInsertedIntoTheStream`
  (`internal/engine/replay_test.go`) shows the mechanism: it replays the
  committed history against a body carrying one extra emit and the SDK rejects
  it with `TMPRL1100`. Upgrading across such a change therefore means
  draining first.

Either way, keep the old workers up until their runs are done. That rule is
not about versioning: an Orker killed mid-task loses that attempt until its
`timeout_seconds` expires, and the default retry policy is a single attempt
(`internal/engine/retry_spacing.go`, `retryPolicyFor`), so the task fails.

---

## 4. Rolling back

```bash
orkctl release rollback "$OLD"
```

```text
release 2026.08.16-a1b2c3d is current again (was 2026.08.23-c4d5e6f).
New runs start on 2026.08.16-a1b2c3d; the 6 runs executing on 2026.08.23-c4d5e6f finish there.
Keep 2026.08.23-c4d5e6f running until "orkctl release wait 2026.08.23-c4d5e6f" exits 0.
```

`rollback` is `promote` aimed only at a release that was current before; it
refuses a candidate (use `promote`) and runs the same check, so it is refused
the same way if v1's Orkers are already gone.

New runs go back to v1 immediately. **Runs already pinned to v2 keep finishing
on v2** — that is the intended outcome, not a fault, and it is why v2's workers
must stay up until *they* drain.

Both halves follow from the same routing rule: with a run in flight on v2
and v1 made Current again, a run submitted **to the v2 replica** afterwards
executes on v1, while the in-flight run finishes on v2 and its task scheduled
*after* the rollback is executed by v2's Orker.

This only works while v1's workers are still running, which is the real rule
behind the drain wait: **never decommission the previous version until the next
one is proven.** Pinning cuts both ways: after a rollback, v2 is the version you
cannot decommission yet.

If v2 is already gone and a run is stranded on it, the escape hatch is a
per-execution versioning override. It stays a raw cluster command on purpose:
it moves one run onto a build that did not start it, which OrkStack never does
on its own.

```bash
temporal workflow update-options \
  --workflow-id ork-01m6qt8vete0691h2jn074a2yk \
  --versioning-override-behavior pinned \
  --versioning-override-deployment-name "$ORK_DEPLOYMENT_NAME" \
  --versioning-override-build-id "$OLD" \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"
```

That moves one run onto a version that did not start it, so the determinism
argument in §2 applies in full: if the two builds disagree about the command
stream, the run fails its next workflow task. Use it to rescue a run you would
otherwise abandon, not as a routine tool.

**Rolling back past a release that added Orkflow constructs** (fan-out,
composition, `outputs:`, join policies, caching, schedules) needs the
preparation in §3, "Releases that add Orkflow constructs" — for join policies
it is a hold, because the silent outcome is destructive.

**Rolling back below 0.2.0, the release that moved to the Temporal Go SDK
1.50**, is one-way for the runs it executed. From 0.2.0 the engine records a
marker in a run's history (the SDK's flag 9, ordered child cancellation) the
first time one cancellation reaches more than one of the run's open scopes,
so that they are canceled in the order they were opened. That happens on an
operator's cancel of a run that declares a failure handler, and on a run that
fails or is canceled while two or more of its awaits or pins are open. An
older engine does not know the marker. Handed such a history, it fails the
run's workflow task on every attempt (`unknown SDK flag: 9` in its log), and
the run stays `RUNNING`, making no progress, until an engine of 0.2.0 or
later picks it up again. Nothing is lost, but nothing moves. On an unversioned
fleet any engine may execute a run's next workflow task, so a run that started
on the older release can record the marker too. So:

- with versioning on, roll back as above: a run stays on the build that
  started it, so 0.2.0's runs finish on 0.2.0, whose processes keep running
  until `orkctl release wait` reports it drained;
- with versioning off, roll back below 0.2.0 only when no run is open. Any
  run that was open while a 0.2.0 engine ran may carry the marker, whenever
  it was created, so the check counts every open run, not only those created
  since 0.2.0. For each namespace that takes runs:
  1. hold it: `orkctl namespace update NS --hold "rolling back"`;
  2. wait until
     `orkctl run list -n NS -F 'status=PENDING,RUNNING'` lists no run.
     A run waiting on an await stays open until the await is resolved or its
     deadline passes, which may be hours: resolve it
     (`orkctl run resolve`) or cancel it (`orkctl run cancel`) rather than
     wait;
  3. once every namespace is empty, replace the engines, then release each
     hold: `orkctl namespace update NS --release-hold`;
- an unversioned fleet that mixes older and 0.2.0 engines meets the same
  failure whenever an older engine picks up such a run, so replace every
  engine replica together when rolling forward to 0.2.0.

**Rolling back below 0.3.0, the release whose runs no longer wait for each
task's start events to be published**, is one-way for the runs it started. A
run that a 0.3.0 engine submitted pins a publish window in its plan and
records the `task-publish-window` marker at its first plain task (§5, "A run
that pauses new tasks"); it then schedules several tasks' publishes in one
workflow task. Every run a 0.3.0 engine starts also records the
`emit-past-cancel` marker at its first event, and an older engine cannot
replay that either. An older engine replays such a history with every publish
awaited, so its commands differ from the recorded ones: it fails the run's
workflow task on every attempt, and the run stays `RUNNING`, making no
progress, until an engine of 0.3.0 or later picks it up again. A run submitted
by an older engine pins no window and keeps the awaited path on every build.
So the rules are 0.2.0's: with versioning on, roll back as above; with
versioning off, roll back below 0.3.0 only when no run is open, through the
same hold; and replace every engine replica together when rolling forward to
0.3.0.

**A release that lets runs carry on into a fresh history** ships after the
release that reads them (below), and the default turns on only in a release
after one that already contained the writer. Rolling back below the writer,
but not below the reader, while runs are carrying on fails those runs
explicitly, `RUN_STATE_UNSUPPORTED` with a terminal event: an older release
refuses a saved-state format it does not know. Turn
`engine.continuation.enabled` off first and let runs that carry on finish
(the check below lists them).

**Never roll back below the build that introduced the read side of
continue-as-new**, which reads runs carried on into a fresh history. That
build shipped before any build that lets a run carry on, and it stays the
floor; every release from 0.1.0 contains it:

- a release older than it that picks up a run's later generation ends that
  generation before any side effect — the run fails, and every reader of this
  release or later reports `RUN_STATE_UNSUPPORTED` ("this run was carried
  forward by a newer release and an older release could not carry it on; roll
  the engines forward") — but it publishes no terminal event, so its archive
  comes from the archive sweep (§1), and under a release older than the sweep
  it has none and becomes unreadable once the cluster's retention expires it;
- once any run's archive records a gap in its events (a `gap` line,
  `docs/STORAGE.md`), a rollback below it is forbidden permanently: an older
  release refuses the unknown archive line, so every read of that run fails.

Check before rolling back:
`temporal workflow list --query 'WorkflowType="RunWorkflow" AND ExecutionStatus="ContinuedAsNew"'`
lists the closed generations of runs carrying on; while it returns any, do
not go below that build.

**Before rolling back below the release that raised the fan-out maximum to
10,000 items**, lower `engine.each_max_items` to at most 1,000, then wait
until every run created before that change has finished: every running run
`orkctl run list` shows has a later `created_at` (a run that carries on into
a fresh history keeps its `created_at`). An older release computes a larger
fan-out's per-item bounds differently, so it could fail such a run's replay.
Once a rolled-back process polls, the fleet check (§5) already refuses new
submits that need more than 1,000 items.

**Before rolling back below the release that passes large definitions by
reference** (R3), set `engine.definition_by_reference` off on every replica,
then wait until every run started with its definition by reference has
finished. An older release cannot read such a run's definition: it replays
the run's history into a nondeterminism error and leaves the run stuck. The
check: each such start logs `definition_by_reference=true` with its
`run_id` ("run starts with its definition passed by reference"); list those
run ids and confirm none is still running (`orkctl run get <id>`). Under
versioning a `RunWorkflow` is Pinned, so such a run stays on the build that
started it until it finishes; drain that build before decommissioning it.
Once a rolled-back process polls, the fleet check (§5) refuses new submits
that would need a reference.

**Before rolling back below the release that writes snapshot overlays** (R4),
set `engine.snapshot_overlays` off on every replica, then wait until every
run started while it was on has finished: an older release cannot read a
`{seq}.ovl` snapshot, so its reads of such a run's live state, and its
publishes of the run's events, would fail. The check: the plan of such a run
carries `snapshot_overlay` (`temporal workflow show` on a running run, its
first event's fourth input, which
`TestDeployR4_TheOverlayFlagIsInTheFirstEventsFourthInput` in
`internal/engine/replay_snapshot_overlay_test.go` checks against a recorded
history), and only runs created before the flag went off can; confirm, as for
R3, that none is still running. A finished run's archive
body is always full — its last snapshot is never an overlay — so it stays
readable on any release.

### Rolling back past task identity

A run that uses task identity (docs/TASK_IDENTITY.md) needs an engine that
can continue it: an engine of a release before task identity, asked to,
fails its workflow tasks and tries again for as long as it is the only
engine there. So `orkctl release status` counts, beside each release's runs,
how many use task identity (`14 (2 use task identity)`), and, on a
deployment with no release current, those that run on no release. The count
comes from the cluster's run index, which trails the truth by seconds; where
the cluster does not index the runs that use task identity, the status says
they could not be counted, never 0.

`orkctl release promote` and `rollback` are refused while any such run is
open, or while how many are open cannot be counted, and an engine of the
target release does not advertise task identity. The refusal names the
count. Let those runs finish, or pass `--abandon-identity-runs` to go ahead:
those runs then fail their workflow tasks until an engine that has task
identity returns, and with none coming back, end each from the cluster:

```bash
temporal workflow terminate --workflow-id "$RUN_ID" --reason "rolled back past task identity" \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"
```

It is then a run terminated from outside, which OrkStack reports with its
own reason. A ramp is never refused for this: it sends new runs only. A
deployment that is not versioned has no `rollback`; replacing its engines by
hand with a build before task identity strands the runs `orkctl release
status` counts there in the same way.

### Rolling back past payload encryption

A run whose payloads are encrypted ([PAYLOAD_ENCRYPTION.md](./PAYLOAD_ENCRYPTION.md))
needs an engine that holds the engines' payload keys: any other engine cannot
read its payloads and fails its workflow tasks, trying again for as long as it
is the only engine there. So `orkctl release status` counts, beside each
release's runs, how many have encrypted payloads (`14 (2 have encrypted
payloads)`), and, on a deployment with no release current, those that run on
no release. The count comes from the cluster's run index
(`OrkflowPayloadEngineKey`, present on such a run), which trails the truth by
seconds. With payload encryption off, the count asks whether the cluster
indexes the encrypted_run mark: none means no such run is open, and a question
the cluster does not answer counts as unknown, never 0.

`orkctl release promote` and `rollback` are refused while any such run is
open, or while how many are open cannot be counted, and an engine of the
target release does not advertise payload encryption. The refusal names the
count. Let those runs finish, or pass `--abandon-encrypted-runs` to go ahead:
those runs then fail their workflow tasks until an engine that has payload
encryption, and the key they are wrapped under, returns, and with none coming
back, end each from the cluster as under "Rolling back past task identity". A
ramp is never refused for this: it sends new runs only. The flag is separate
from `--abandon-identity-runs`: abandoning one kind of run never abandons the
other. Admin → Releases shows the same counts and offers no button for the
override.

### Rolling back past the idempotency claim-head protocol

Once the deployment's protocol activation/transition record exists — the
record under `metadata/idempotency/` described in §5, "Idempotency keys" — a
rollback to a release that predates the claim-head CAS protocol is prohibited.
Old code ignores claim heads and the activation record and could admit a
second run under a key whose slot is active, poisoned or retired. Treat the
upgrade as one-way: `orkctl release` rollback and promote refuse a build
lacking `idempotency-head-1` as a routing target once the record is
`activating` or `active`, or `pre_protocol` with an activation reservation;
for in-doubt work use another idempotency key, or restore object storage from
a backup outside normal operations, accepting that runs started since the
backup are lost. A pending routing reservation left by a crash is resolved by
rerunning the internal activation tool
(`ork --activate-idempotency-protocol --confirm-old-drained`), which completes
the Temporal-side fence with a fresh Describe/conflict token to a safe target
and clears the reservation only after a subsequent Describe shows the routing
revision advanced past or the opaque conflict token changed from the recorded
baseline; until then the reservation stays pending and keyed submissions and
activation stay blocked. Manual out-of-band routing is unsupported.

### Back to unversioned workers

To take a deployment out of versioned routing altogether — an escape hatch,
not a release step, and deliberately not an `orkctl release` verb — point its
Current Version at the unversioned workers:

```bash
temporal worker deployment set-current-version \
  --deployment-name "$ORK_DEPLOYMENT_NAME" --unversioned \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"
```

New runs then go to whatever unversioned pollers exist, so start those first;
`--allow-no-pollers` overrides the check if you have to do it in the other
order, and leaves new runs backlogged until an unversioned worker appears.
Runs already pinned to a version still need that version's workers.

### Underneath: the cluster commands

`orkctl release` is a thin layer over the cluster's own worker-deployment API:
one read of the deployment, its releases, the engine's channel and the run
index, plus the Orker inventory; then, for a write, exactly one call with the
cluster's own guards left on and the read's conflict token. Nothing is hidden
from an operator who wants the raw commands, and they are the path for
anything `orkctl release` refuses — a switch-live first promotion of an
identical build (§3.5), a ramp or promotion you have decided to force, a
per-run override, a return to unversioned workers.

The `temporal` CLI reads none of the `ORK_` variables, and its own defaults
are the namespace `default` on `localhost:7233`, so a bare command succeeds
against a namespace nobody deployed to. Hand it every coordinate:

```bash
export ORK_DEPLOYMENT_NAME=orkstack          # §1's default, stated once
export ORK_TEMPORAL_NAMESPACE=ork-main
export ORK_TEMPORAL_ADDRESS=localhost:7233   # the frontend of the cluster you mean

# what `orkctl release status` reads (plus the Orker inventory and run index)
temporal worker deployment list \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"
temporal worker deployment describe-version \
  --deployment-name "$ORK_DEPLOYMENT_NAME" --build-id "$NEW" \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"

# what `orkctl release promote` / `rollback` write (§1, §3 step 0 and 4, §4)
temporal worker deployment set-current-version \
  --deployment-name "$ORK_DEPLOYMENT_NAME" --build-id "$NEW" \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"

# what `orkctl release ramp` writes (§3 step 3)
temporal worker deployment set-ramping-version \
  --deployment-name "$ORK_DEPLOYMENT_NAME" --build-id "$NEW" --percentage 10 \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS"

# what `orkctl release wait` polls for (§3 step 5) — the cluster's half of it
temporal worker deployment describe-version \
  --deployment-name "$ORK_DEPLOYMENT_NAME" --build-id "$OLD" \
  --namespace "$ORK_TEMPORAL_NAMESPACE" --address "$ORK_TEMPORAL_ADDRESS" \
  | grep -i drainage

# the routing dispatch itself reads, per channel (§3 step 4)
go run ./test/tools/queue-routing \
  -namespace "$ORK_TEMPORAL_NAMESPACE" -address "$ORK_TEMPORAL_ADDRESS" \
  -queue ork-tasks:workflow -queue ork-tasks:activity \
  -want "$ORK_DEPLOYMENT_NAME.$NEW"
```

`describe-version`'s cluster-side drain verdict does not see an open pin: a
pin lives in its host process. `orkctl release wait` adds that check from the
Orker inventory; the raw command does not.

**The development and proof Temporal drains in seconds; a production cluster
keeps its defaults.** The cluster decides that a version that stopped taking
new runs has drained by counting the running pinned workflows still on it, on
a delay set by two dynamic-config values. Both default to three minutes:
`matching.wv.VersionDrainageStatusVisibilityGracePeriod` before the first
count, which gives a workflow that started on the version a moment before it
stopped being current time to reach visibility, and
`matching.wv.VersionDrainageStatusRefreshInterval` between the counts that
follow (Temporal server 1.32, which the development image pins). The
`temporal` service of `deploy/docker-compose.yml` passes
`--dynamic-config-value` for both, `10s` and `3s`, so every test that waits for
a release to drain waits seconds rather than minutes. The proofs read the same
image and command from that service for the Temporal they start for
themselves (`proofrun temporal-args`, docs/PROOFS.md), so the settings reach
them too. They are development and proof settings, never a recommendation:
a shorter grace period can report a version drained while a workflow that
started on it has not yet reached visibility, and every refresh is a
visibility query and a new run of the version's own workflow on the cluster.
The quickstart's Temporal (the root `compose.yaml`) and every
production cluster keep the defaults.

The same service also passes `history.transferProcessorUpdateAckInterval` at
`5s`, against a default of `30s`. A closed execution's delete runs only once its
close task reads as acknowledged in the transfer queue's saved state, which this
setting saves, and which reaches only as far as the oldest task still pending.
The development server has one shard, so overlapping deletes hold each other
back: on this image a delete beside others took 31.9 to 136 seconds at the
default and 3.9 to 11 at `5s`. It is a development and proof setting too, and a
tradeoff a production cluster has no reason to take: it saves that state six
times as often to make a delete show sooner.

**Permissions.** A cluster behind an authorizer must grant the engine's
identity `DescribeWorkerDeployment`, `DescribeWorkerDeploymentVersion`,
`SetWorkerDeploymentCurrentVersion`, `SetWorkerDeploymentRampingVersion` and
`CountWorkflowExecutions` on its namespace. Without them the three release
RPCs answer `permission_denied` and nothing else in the engine changes.

**Releases that predate the Orker inventory.** Their Orkers are not in
`orkctl orker list`: they still make their pool in use while their release is
current, but they cannot make a pool served, so rolling **back** to such a
release is refused and the raw command is the path; rolling forward from one
cannot see its pin hosts, so check pin hosts by hand for that rollout.

---

## 5. Ops notes

- **Two route families face callers outside the operator's boundary.**
  `POST /v1/triggers/{id}` starts a run, and
  `POST /v1/runs/{run_id}/awaits/{task_id}` (with `/reject` for a rejection)
  resolves an awaited task that declares `callback: true`, authenticated by
  that await's one-time bearer token. Both are plain JSON on the API port, and
  the same advice holds for both: what to expose, to whom and how fast is the
  gateway's decision — OrkStack queues nothing, retries nothing and rate-limits
  nothing on either. Every other route is the operator surface, and that
  includes the web UI on the same port: `/`, its assets under `/_app/` and
  every route of the app, so a gateway that routes by path sends those to
  `ork` too (§0, "The web UI").
- **Activity inspects answered from memory.** The catalog read
  (`ListActivities`) carries each image's interface, icon and descriptions,
  reused for 5 minutes. An `InspectActivity` that sets `allow_cached` for a
  reference pinning a digest — what a client asks about the images a run's
  tasks ran — is answered from a per-process cache once that process has
  read the digest: at most 512 answers or about 16 MiB of memory, least
  recently used first out, never a failure, never a tag. Any API caller can
  fill it, and it stays bounded. A replica that restarts reads each digest
  once more. Without `allow_cached` (`orkctl activity inspect`, the Admin
  page's inspect form) every inspect reads the registry, as creating an Orkflow does.
- **Run ids** are `ork-` and a UUIDv7 in lowercase base32, 30 characters, and
  single-use for all time; a run started by an earlier release keeps
  `ork-{timestamp}-{sequence}`, and both stay valid. Nothing may parse one or
  derive meaning from its parts (`internal/engine/runid.go`): within one replica
  a later id sorts after an earlier one, and across two that means nothing.
  Order runs by `created_at`. The one exception, and it is not a licence to
  order by id: two places compare ids to break a tie between runs with the
  *same* timestamp, so a page is stable rather than arbitrary — `mergeRuns`
  (`internal/api/service.go`, guarded by
  `TestListRuns_OrdersRunsByTimeNotByRunID`) and `RunQuery.finish`, which
  orders one page of the archive index (`pkg/artifacts/archive.go`). Those two
  are the whole list.
- **Listing runs is a question the cluster answers.** At boot each engine
  registers search attributes on its Temporal namespace (every one, and how
  to add them by hand, is in "Temporal search attributes" below), among them
  `OrkflowNamespace` (`task.EnsureRunSearchAttributes`),
  `OrkflowOriginKind`/`OrkflowOriginId`
  (`task.EnsureRunOriginSearchAttributes`) and `OrkflowOriginRootRunId`
  (`task.EnsureRunRootSearchAttribute`), and stamps every run it starts
  with the ones that apply, so `run list -n payments`, `run list --filter
  origin.kind=TRIGGER --filter origin.id=trg-…`, `run list --filter
  origin.root_run_id=ork-…` and an `origin.kind` filter on the runs page are
  visibility predicates over live runs rather than filters over a page of
  everyone's. That is a tenancy
  property: filtered afterwards, how far a list could see would be set by how
  busy the OTHER namespaces were. Finished runs come from the archive, whose
  run, origin and root index keys begin with the namespace (`docs/STORAGE.md`).
  All of them are keywords; Temporal's limits per visibility store are in
  "Temporal search attributes" below.

  The boot line reports each answer separately
  (`INFO connected to temporal … run_namespace_index=true run_origin_index=true
  run_root_index=true`), so a cluster that refuses one keeps the others. Before
  registering, the engine waits up to a minute for the cluster to see the
  Temporal namespace it just ensured (`task.WaitNamespaceVisible`): a namespace
  created a moment ago answers "not found" until the cluster's namespace cache
  catches up. The registrations keep asking on "not found" under the same
  minute, since with several frontends one may not see the namespace yet when
  another already does, and each call is bounded within it; a namespace still
  not found then fails the boot, naming it. Whether an
  attribute is usable is read back from the cluster, not from this engine's
  own registration call, so every replica gives the same answer. A plan
  pins the root answer at submit, so one run tree has one answer. A cluster that refuses
  the registration — the operator API behind an authorizer, a visibility
  store without custom attributes — still boots and warns once
  (`WARN visibility does not index …`, naming the attribute and the
  consequence); the reader then walks the whole index instead of trusting a
  predicate the cluster cannot apply, and a list that cannot finish that walk
  fails rather than returning a short one. A run started without
  `OrkflowNamespace` (before the attribute existed, or by an engine that booted
  unindexed) carries its namespace only in its memo, so a scoped read asks for
  `(OrkflowNamespace = "x" OR OrkflowNamespace IS NULL)` — `IS NULL` is
  accepted by every visibility store of a supported Temporal server — and keeps
  those runs by their memo: a namespace's list, stats and `max_running` count
  still see them, and another namespace's such runs are read and dropped, under
  the bound of a walk that filters.

  That has a transitional cost while such runs are within the cluster's
  retention. They exist only from before v0.3.0, when `OrkflowNamespace` was
  introduced, or from an engine that booted unindexed (the boot race the wait
  above closes). Until they age out, a scoped run list reads other namespaces'
  unstamped runs and, past its page bound, fails explicitly rather than
  returning a short page; and the `max_running` check walks the live unstamped
  runs on each submit, after one count finds any. Both end as those runs age
  out under run retention. Nothing re-stamps them: a closed execution's search
  attributes cannot be changed from outside its workflow, and OrkStack keeps no
  database to do it with. A run
  started before origins were recorded renders `unrecorded` and matches no
  origin filter. No setting controls any of this.

  The boot registers four more for concurrency limits (which no Orkflow can
  declare yet), as one answer
  (`task.EnsureConcurrencySearchAttributes`, `concurrency_index=` on the boot
  line): `OrkflowGatePhase` and `OrkflowRunQueued` (keywords), and
  `OrkflowConcurrencyHeld` and `OrkflowConcurrencyQueued` (keyword lists). The
  answer is `true` only when all four, and `OrkflowNamespace`, are indexed with
  those types; one missing or present under another type answers `false`, with
  a `WARN visibility does not index concurrency limits` naming it, and the
  engine still boots. A KeywordList attribute counts against the visibility
  store's own limit for that type, separately from the keywords.
- **A double submit is settled by the claim-head record and the cluster, not by a replica.** One
  `--idempotency-key` sent to two replicas at once returns one run id: the key's
  slot is serialized by the claim-head record under `metadata/idempotency/keys/`
  and the claim is a per-attempt Temporal workflow (`engine.ClaimHeadWorkflow`),
  not process memory. Retries are safe from any address behind the load balancer.
  A key is scoped to the ork namespace it was submitted into, so two tenants
  can both submit `nightly` and get their own run; unscoped, the second would
  be answered with the first tenant's run id and its work would never start.
  With `auth.mode: enforce` it is scoped to its caller too
  ([AUTHENTICATION.md](./AUTHENTICATION.md#idempotency-keys), "Idempotency
  keys").
- **Idempotency keys: one key, one submission, one run id, at most one run.**
  - *The claim-head record.* Each key has a mutable, create-if-absent-then-compare-and-swap record at
    `metadata/idempotency/keys/<sha256(deploymentID || 0x1F || temporalNamespace || 0x1F || namespaceID || 0x1F || sharedClaimKey)>.json`.
    The digest is the full 64-hex SHA-256 and no raw names appear in the path.
    `deploymentID` is the resolved deployment identity (`ORK_DEPLOYMENT_NAME` /
    task deployment), `temporalNamespace` is `ORK_TEMPORAL_NAMESPACE`, and
    `namespaceID` is the namespace's immutable incarnation id (`ns_default` for
    the default namespace), resolved with ensure=true and read directly and
    uncached, not through the 10-second incarnation cache. If any of the three
    cannot be resolved or minted, the submission fails closed
    (`CLAIM_PROTOCOL_UNAVAILABLE`/`STORE_REFUSED`) before any claim or start.
    The record is mutated only by ETag compare-and-swap (`If-Match`, or
    `If-None-Match: *` on create), bounded to 256 KiB serialized, 128 slots and
    32 pending start attempts per binding, with `format_version: 1`. Slots are
    sorted by name: `"shared"` or `"owner:<sha256(ownedClaimKey)>"` in full hex.
    It holds no raw key, principal or input—only small slot metadata (token,
    `claim_workflow_id`, `claim_execution` RunID, `run_id`, optional
    `previous_run_id`, `binding_state`, `legacy`, `fingerprint`, small
    `identity` and `slot_state`/`poison_reason`/`poisoned_at`). Slot-table
    overflow refuses `IDEMPOTENCY_KEY_HELD`; pending-attempt overflow refuses
    `IDEMPOTENCY_START_PENDING`; a corrupt, oversized or over-depth head fails
    closed (`IDEMPOTENCY_HEAD_UNREADABLE`/`STORE_REFUSED`) and is never
    overwritten. CAS retries are bounded by `submitWorkBound`; a store outage or
    exhausted contention fails closed `STORE_REFUSED`, with no claim or start.
    Head rules: a retired head blocks new slots of every kind; a poisoned
    shared slot or raw retirement blocks the raw key for all slots; a poisoned
    owner slot blocks that owner and new shared slots permanently while other
    distinct owner slots remain usable; a shared slot is created only when no
    slot exists, and an owner slot only when no shared slot exists (distinct
    owner slots up to 128); the same slot is joined or inspected, never
    overwritten. An enforcing submission with a shared slot present answers or
    uses the shared slot after `mayTakeSharedClaim`/`run.read` and never
    creates an owner slot. An observe or asserted submission with a verified
    caller first checks and uses its own owner slot; other owners' slots block
    shared with poisoned-before-active precedence: any poisoned slot or owner
    answers `IDEMPOTENCY_KEY_RETIRED`, else any active owner answers
    `IDEMPOTENCY_KEY_HELD` (`UNAVAILABLE`, no timestamp), with uniform text
    regardless of which other owner occupies the head. An unverified/asserted
    caller with no owner digest sees any owner slot as blocking, with the same
    precedence. Answers and peeks evaluate only the caller's own owner slot
    digest, the shared slot and head state/retired; they never disclose another
    owner's slot metadata and use uniform error texts. The 128-slot cap is
    whole-key: a single caller holds one owner slot; filling 128 slots requires
    128 distinct owner coordinates (a trigger's key is one owner slot); a shared
    slot never coexists with an owner slot.
    The record is permanent: no GC, no bucket lifecycle rule and no OrkStack
    delete, even after every slot is released. One small head per key per
    deployment, Temporal namespace and namespace incarnation remains forever;
    this is an accepted storage-growth risk operators audit under
    `metadata/idempotency/keys/`, with metrics
    `ork.idempotency.heads_created_total` and
    `ork.idempotency.head_created_bytes_total`. Different deployments and
    separate Temporal namespaces sharing one bucket do not collide; distinct
    Temporal clusters sharing a bucket must use unique deployment
    (`ORK_DEPLOYMENT_NAME`) and Temporal namespace names, and two deployments on
    one Temporal namespace remain unsupported. Key scope is per namespace
    incarnation: deleting a namespace with active keyed work discards its head
    space, and a recreated namespace gets fresh keys, so two runs with the same
    key across incarnations are possible while an old-incarnation run is live.
    Operators must not delete a namespace with active keyed work and must use
    new keys after any delete/recreate.
    There is no OrkStack API, CLI or RPC for claims. Operators inspect the head
    object with engine credentials and store tooling, use the slot's
    `claim_workflow_id` and `claim_execution` with Temporal tooling, and read
    logs and metrics. `ork.idempotency.stale_slots` is a read-only gauge of
    active/legacy slots whose latest Temporal execution is mismatch/reset/
    abnormal or legacy running, observed by keyed-path inspection and a
    read-only sweep and never mutating heads. Metrics
    `ork.idempotency.head_cas_total{result}`,
    `ork.idempotency.poisoned_slots_total{cause}`,
    `ork.idempotency.retired_total{cause}`,
    `ork.idempotency.start_pending{outcome}` and the one-time
    `ork.idempotency.head_unscoped` carry no key or principal labels; logs carry
    hashed/digested key identifiers, slot, token, workflow/execution ids, cause
    and operator guidance, never raw key, principal or input.
  - *Claim executions and start admission.* Each new claim attempt runs `ClaimHeadWorkflow` under a unique token T and a
    unique workflow ID derived from the head key digest, slot and token (for
    example `ork-idem-` plus 32 hex of
    `sha256(headKeyDigest || 0x1F || slot || 0x1F || token)`). Workflow IDs are
    never reused (a duplicate start fails), and there is no single fixed claim
    workflow ID per key. This release does not register or poll the legacy
    `IdempotencyClaimWorkflow` type; old workers are drained, old histories are
    not replayed, residual old-API requests find no worker or binding and cannot
    start, and the old-API drain wait is `submitWorkBound` before activation.
    A new execution starts Unattached with its binding snapshot; its TTL timer
    does not start and it refuses `AdmitStart`/`Rebind` until the API sends
    `Attach(token, execution)` after the successful head CAS and before any
    `AdmitStart`. Attach matches the start token and the execution's current
    RunID, records `AttachedAt` (deterministic workflow time), starts the TTL
    timer and is idempotent for the same token/execution; any other
    token/execution is rejected. Attachment state is workflow state, not a
    head field. An unattached execution exits at its
    attachment deadline (fixed `submitWorkBound`, 30 s) with a deliberate error,
    no head release and no run; the API best-effort abandons/terminates an
    unattached execution on head CAS loss or caller error. A retry observing an
    active slot and a running unattached execution may send `Attach` before that
    deadline; if the execution exited unattached, the active slot stays and
    later observation poisons/retires it. The head records `claim_execution`
    from the start handle or immediate Describe before its CAS; no slot points
    to a normally completed claim from a pre-attach TTL expiry. The workflow
    carries no Temporal execution timeout, no RetryPolicy on start and no
    ContinueAsNew; new command paths are version-gated with recorded history
    fixtures.
    After Attach, the TTL is anchored to `AttachedAt`, and the internal
    `claimGrace` deadline is `AttachedAt + TTL + claimGrace` (`claimGrace` is
    fixed at 5 minutes and pinned in the per-token start input like the TTL). At
    the TTL boundary with no unresolved admitted start, the workflow sets
    `Sealing=true` in durable state before running the release activity;
    `AdmitStart` and `Rebind` are rejected once sealed or at/past the TTL, a
    pre-seal update that adds a pending token makes the workflow wait without
    releasing, and `ConfirmStarted` for an already-started run remains
    idempotent while sealing. The release activity is the only slot remover: it
    derives the workflow's current execution RunID at runtime and CAS-removes
    only its own slot when slot token and `claim_execution` equal it. A reset
    execution's new RunID cannot remove the original slot and its release is a
    no-op, leaving the head for poisoning. The activity retries, holding the
    workflow and key during a store outage; after release the workflow returns
    and accepts no update. With unresolved pending starts, the workflow waits
    through TTL until the internal deadline, then returns a deliberate FAILED
    error without release; the slot stays active and the next observation
    poisons/retires it. There is no takeover.
    Starts are admitted per attempt token: the claim execution holds `Attached`,
    `AttachedAt`, `Started` and a bounded `PendingStarts` set (at most 32
    tokens, sorted for deterministic state). The API mints a fresh token per
    start attempt and calls `AdmitStart(runID, attemptToken)` on the exact claim
    execution before every `StartRun`; the binding run ID must match, Attached
    must be true, `Started` returns started, an already-pending token returns
    admitted idempotently, 32 pending refuses `IDEMPOTENCY_START_PENDING`, and
    otherwise the token is added. No `StartRun` is issued without a successful
    admission; a failed or unreachable admit starts nothing. `ConfirmStarted(runID)`
    sets `Started` and clears `PendingStarts`; `RefuseStart(runID, attemptToken)`
    removes only that exact token and repeats as a no-op. It is used for a
    definite start refusal (which records `RUN_START_FAILED`) and for a
    definite pre-start failure before the starter runs (withdrawing the token,
    recording nothing); an unknown/timeout outcome leaves the token pending. A
    retry may admit a new
    token and start the same claimed run ID (a single-use run ID accepts at most
    one execution); observing the run as its own calls `ConfirmStarted`.
    `ClaimLifeOf`/`ClaimedAt` target the exact execution. Describe supplies
    status and reset detection (`LastResetTime`, latest-RunID mismatch, legacy
    `FirstRunId != ownRun`), and the deterministic `claim_life` Query returns
    `Attached`, `AttachedAt` (nullable before attach), TTL, `Started`,
    `PendingStarts`, `Sealing` and pending count. When attached and not
    sealing/releasing, `freeBy` is `AttachedAt + TTL + claimGrace` (anchored to
    `AttachedAt`, not a run start or Describe StartTime); while
    unattached, sealing or releasing, answers carry no free-by instant and use
    held/attaching/start-pending wording. A failed `claim_life` Query or an
    empty execution is `CLAIM_LIFE_UNREADABLE` (`INTERNAL`), never guessed.
    Every new claim creation reads the head and inspects the relevant slot's
    Temporal latest execution; it never joins, advances or overwrites a reset,
    missing, abnormal or legacy slot. Describing the slot's workflow ID with an
    empty run ID reads its latest RunID; if the workflow ID is missing or the
    latest RunID differs from the stored `claim_execution` (reset or new run),
    the slot is poisoned (a shared-caused abnormal end retires the raw key)
    before refusing, and the reset execution is never joined. Only a matching
    latest RunID is inspected: RUNNING with a non-legacy slot is joined or used
    (updates target its exact RunID; a running unattached execution may receive
    Attach first); a `legacy=true` slot is never joined or advanced, new claims
    are held/refused, and when it ends observation poisons/retires it and
    answers any existing run; `binding_state=rebind_pending` is reconciled
    before any start; terminated/canceled/timed-out/failed/reset slots are
    poisoned before refusing; a missing execution (Temporal NotFound) while a
    slot is active is abnormal and poisoned/retired, never freed; a
    COMPLETED-normal execution with a lingering slot is re-read once and, if
    still present, poisoned/retired as inconsistent—never removed and never
    answered as a normal free key.
    A poisoned or retired slot preserves run id, fingerprint and identity. A
    matching retry shape—exact fingerprint, or existing run-again identity
    rules using the slot's identity and origin/Orkflow, plus slot authorization
    (shared slot requires `mayTakeSharedClaim`/`run.read`; owner slot requires
    the caller's own digest or trigger)—that finds an existing run in the
    cluster or archive is answered with that run. If no run exists, the answer
    is `IDEMPOTENCY_KEY_RETIRED` (`FAILED_PRECONDITION`) or `CLAIM_RESET`
    (`INTERNAL`), telling the caller to use another key; a poisoned or retired
    answer never uses a stale or foreign run id. Only R2 after `synced`
    evidence, or an existing run with matching metadata, may be answered.
    Rebind is coordinated through the head: when the old claimed run ID R1 is
    observed foreign/taken, the API CASes the head slot (token and stored
    `claim_execution` match) to `run_id=R2`, the new fingerprint and identity,
    `binding_state=rebind_pending` and `previous_run_id=R1`; only after that CAS
    succeeds does it call Temporal `Rebind` R1->R2; only after Rebind succeeds
    does it CAS the slot to `binding_state=synced`. No `AdmitStart`/`StartRun`
    occurs before `synced`; on Rebind success the claim clears
    `Started`/`PendingStarts` and requires new admission. A head CAS failure or
    lost response, Rebind failure or crash starts nothing; reconciliation reads
    the head and the running binding, sets `synced` only when the binding
    matches the new candidate, otherwise poisons/retires, and never answers
    stale R1 or starts.
  - *Protocol activation record and routing reservation fence.* Per deployment and Temporal namespace there is a create/CAS
    activation/transition record at
    `metadata/idempotency/<sha256(deploymentID || 0x1F || temporalNamespace)>/protocol.json`
    (`format_version: 1`, `min_protocol: "claim-head-1"`): state
    `pre_protocol|activating|active`, `routing_epoch`, nullable
    `routing_reservation` {token, operation, target_build,
    prior_routing_fingerprint, target_routing_fingerprint,
    prior_routing_revision, prior_routing_conflict_token, started_at},
    `legacy_census_at` and `activated_at`. It is permanent, has no GC and is
    engine-credential only. Keyed submissions are allowed only in `active` with
    `routing_reservation` null; absent, `pre_protocol`, `activating`, a pending
    reservation, an unreadable record or a store failure refuses
    `CLAIM_PROTOCOL_UNAVAILABLE` before candidate or head work. The
    revision/opaque conflict-token baseline is captured from the same Temporal
    Describe as `prior_routing_fingerprint`; the adapter exposes it, and
    reservation initialization and fence recovery fail closed if it cannot
    supply a numeric revision or opaque token.
    Every new-release routing operation (`promote`, `ramp`, `rollback`, target
    release) and any activation routing change CAS-acquires the reservation
    (creating `pre_protocol` with it if absent) before Temporal `SetRouting`,
    recording prior/target fingerprints and that baseline. Unified old-target
    predicate: a build lacking `idempotency-head-1` may be a routing target only
    when the protocol record does not exist or is `pre_protocol` with no
    activation reservation; once `activating` or `active`, current and ramping
    routing targets must advertise `idempotency-head-1`. After `SetRouting`
    succeeds, CAS increments `routing_epoch` and clears the reservation; a
    definite failure clears it without an epoch. Crash recovery never clears on
    prior-match alone (an already-sent `SetRouting` with a valid conflict token
    may commit later): recovery/activation performs a Temporal-side fence write
    with a fresh Describe/conflict token to a safe target for the current
    protocol state, requiring the write to succeed AND a subsequent Describe to
    show the routing revision advanced past (or the opaque conflict token
    changed from) the recorded baseline before clearing or committing the
    recorded target. If no safe target exists, the adapter cannot supply a
    revision/opaque token, or the baseline change cannot be confirmed, the
    reservation stays pending: activation and keyed submissions stay blocked,
    nothing clears automatically, and manual out-of-band routing is unsupported.
    Operator recovery is to rerun the activation tool to complete the
    Temporal-side fence; a crash before any routing RPC was sent is
    indistinguishable from one sent after the crash, and both require the fence.
    Activation is performed by the internal admin tool
    (`ork --activate-idempotency-protocol --confirm-old-drained`, with the
    optional `--idempotency-protocol-path fresh|legacy-census|natural-drain`
    selecting the path, `fresh` by default; an internal `ork` flag with no new
    public API, CLI, RPC or configuration setting; it runs with the
    deployment's config and credentials, and `--confirm-old-drained` asserts
    the old API endpoints, listeners and workers are drained). It transitions
    `pre_protocol -> activating -> active`; any
    activation routing change uses the reservation above and is
    completed/fenced/cleared before the `active` CAS. The `active` CAS requires
    `routing_reservation` null, current and ramping routing targets advertising
    `idempotency-head-1`, live fresh engine pollers, routing unchanged since the
    pre-CAS reads (`routing_epoch`, revision/opaque token and fingerprints), the
    old-poller census empty, and one of three activation paths:
    (a) a fresh Temporal namespace with no old-type executions (verify
    namespace creation time and age, retention and listing;
    bootstrap/no-live-runs only—moving a namespace strands live runs);
    (b) a complete legacy census while namespace retention demonstrably covers
    every legacy claim (the tool checks creation, retention and listing; an
    unreadable or expired legacy claim or unprovable coverage refuses
    `CLAIM_PROTOCOL_UNAVAILABLE` and requires a fresh namespace). The census
    skips old `resume-reset:` lease executions (resume leases, never migrated,
    poisoned or blocking) and branches on legacy execution status: RUNNING ->
    migrate to an active `legacy=true` head slot preserving metadata (old
    workers are drained so it cannot advance or start; new claims are held or
    refused; when it ends observation poisons/retires it and answers the
    existing run, no new start); TERMINATED/CANCELED/TIMED_OUT/FAILED/RESET
    (abnormal) -> poisoned/retired slot preserving metadata, answering an
    existing run or refusing, no new start; COMPLETED normally -> write no head,
    so the key is free and reusable normally. If census finds two legacy
    executions (shared + owner) for one raw key, both running/abnormal, it
    migrates both captured slots and sets head `state=retired` with
    `retired_reason=legacy_overlap` before serving keyed; migrated slots are
    never joinable, and a matching retry on either coordinate answers its
    existing run;
    (c) natural drain on an existing namespace: all old engine processes,
    listeners and workers are drained (no old pollers, endpoints removed), no
    legacy-type RUNNING execution remains according to the Temporal listing (the
    server's finite execution timeout closes stragglers; `max(ttl+claimGrace)`
    is only an upper estimate, not a normative bound), and `submitWorkBound` has
    passed after the old stop. Accepted limitation: under (c), legacy keys whose
    claims ended abnormally or expired before activation may be reused fresh
    under the new protocol; only keys captured by census/migration or with
    post-activation heads get permanent retirement and retired answers. Do not
    resume keyed traffic merely after terminating old claims without an
    applicable path.
    Once this release is current, legacy `IdempotencyClaimWorkflow` executions
    have no old worker: stop and drain old engines before promote, and keyed
    submissions resume only at `active`. Rollback to a pre-protocol release once
    the activation record exists is prohibited (old code ignores heads and could
    duplicate a run); treat the upgrade as one-way, use another key, or restore
    a backup outside normal operations. Fresh `make up` and CI empty deployments
    initialize the protocol record to `active` via the activation tool (empty
    legacy census, no old pollers) before serving keyed submissions;
    identity-off does not bypass `active`. Bucket co-tenants must use unique
    deployment (`ORK_DEPLOYMENT_NAME`) and Temporal namespace names.
  - *Capability guard and poller liveness.* Every engine advertises `idempotency-head-1` in its caps on the
    engines' presence channel (`ork-engines`,
    [AUTHENTICATION.md](./AUTHENTICATION.md#every-engine-enforces), "Every
    engine enforces"). A keyed submission checks that every live engine poller
    (workflow channel and presence, scoped by deployment and Temporal namespace)
    advertises `idempotency-head-1` before minting a run ID, writing admissions,
    or reading/CASing the head. Liveness is exactly Temporal's fresh poller
    list/expiry per the existing presence and capability code, with no extra
    age heuristic; any read error fails closed. A live engine lacking the token
    or an unknown answer refuses keyed submissions `UNAVAILABLE`
    `CLAIM_PROTOCOL_UNAVAILABLE`. Unkeyed submissions, schedules and event
    sources are unaffected; triggers share submit's keyed check.
  - *Resume reset and lease-only claims.* While the protocol is not `active` (or a routing reservation is pending), a resume
    reset's claim lease is refused `CLAIM_PROTOCOL_UNAVAILABLE`, and the guard
    runs before `confirmResume` writes the resume plan (`recordResume`) or
    marks the run resumed (`resumeEndings.MarkResumed`): nothing is written or
    marked on refusal. Legacy resume leases are drained and ignored. After
    activation, `ResumeClaims` uses `ClaimHeadWorkflow` in lease-only mode: no
    head slot, CAS, activation check, attach, release activity or head access;
    a fixed deterministic workflow ID `ClaimWorkflowID(resumeClaimKey)` with its
    own start TTL (not `AttachedAt`) and the existing `claim` Update/`binding`
    Query lifecycle. A frozen legacy lease at the same workflow ID fails closed
    until its finite execution timeout closes, and a new lease never attaches
    to it. The legacy census skips old `resume-reset:` lease executions.
  - *Dedicated keyed Orker head-scope check.* When task identity is configured or enabled, every keyed entry point
    (`SubmitRun`, a trigger's `submitFrom`, retries and peeks) runs a dedicated
    keyed head-scope check before any head read, peek or candidate, independent
    of whether the Orkflow asks for identity. It requires every live Orker's
    scoped report covering `metadata/idempotency/` (engine-written
    `metadata/idempotency/sentinel`; the probe must fail read/GetObject/list/
    put/delete and a broad GET of the prefix); a report missing, errored, not
    reported, ambiguous or unknown is unconfirmed and refuses
    `IDENTITY_STORE_UNSCOPED` in both `identity.unscoped_orkers: refuse` and
    `report` modes. It is not the per-tree `checkStoreScopedForIdentity` and
    does not drop `DescribeOrker` errors. With task identity off (local/dev,
    single-credential `make up`, CI/Seaweed, examples), keyed submissions
    proceed with a one-time log/metric `ork.idempotency.head_unscoped`;
    production bucket/IAM policy must deny every Orker credential read, list
    and write on `metadata/idempotency/`. See "An Orker's own storage
    credential".
  - *A retry is answered before anything that could refuse it.* Every keyed
    submission takes one read-only look at its key before the source-run check
    and preparation: a hold, `max_running`, an enforced budget, a concurrency
    refusal, a changed image policy or a source whose archive lost its input
    do not refuse an identical retry whose run exists. An answer from that
    look admits no new run; a retry it cannot answer goes through the ordinary
    path unchanged. A key read that fails is `unavailable`, with "submit again
    under the same key" (or `internal` with `STORE_REFUSED`, `CLUSTER_REFUSED`,
    `RUN_STATE_UNREADABLE`, `CLAIM_LIFE_UNREADABLE`, `CLAIM_RESET` or
    `IDEMPOTENCY_HEAD_UNREADABLE` when the read would fail again); if
    preparation refuses the submission in the same breath, the answer names
    that refusal after the wait. The look reads the key's claim-head document
    (one head for shared and owner slots, not two independent claim workflows),
    plus one source read when the request names a source and one claim describe
    (`ClaimLifeOf`) when the key names a run that never started. It is
    read-only: it never writes, CASes or poisons a slot; the later claim path
    performs the poison CAS, and until then the active/poisoned head slot still
    blocks new claim creation. Answers and peeks evaluate only the caller's own
    owner slot digest, the shared slot and head state/retired.
  - *A key is bound to what was submitted.* The claim and its head slot hold the submission's
    fingerprint: the Orkflow, the version as the caller wrote it (none when
    it wrote none, so a retry across a promotion is the same submission), the
    run it asks to run again, and the input as sent (key order and spacing
    do not matter). The same key with any of those different is refused
    `already_exists`. `allow_empty_pool`, `no_cache` and `origin_reference`
    are not part of it. A Payload with no data is no input, the same rule the
    source-run check uses: a run again carrying no input against a source
    whose archive lost its input is refused `failed_precondition`, keyed or
    not, and an empty object (`{}`) is an input.
  - *Run again by key.* A run again sent with no input after its source run no
    longer holds one (or is gone), naming no Orkflow name or version other
    than that of the run its key names, is answered as the run again of that
    source the key names: its run comes from the slot's recorded identity and
    origin (or archive), never from a request field. A request naming another
    Orkflow is not answered; one naming another version is refused
    `failed_precondition` naming the run's version. `orkctl run again
    --idempotency-key` and the run page send that shape when the source
    returned no input and no input overrides were given, or when the source
    is gone. A source that still holds its input keeps `already_exists` for a
    no-input request under the key.
  - *A retry reads the key's run id, and what it reads decides.* It looks in
    the cluster first, then the archive. The key's own run is answered; a
    run the cluster let go is answered from the archive; and only when both
    say there is no such run is the id started, by the retry, under its own
    origin, after the head admits the attempt in the exact claim execution.
    Anything that cannot be read is `unavailable`, never a start. So a replica
    lost between its claim and its start strands nothing: the next retry
    starts the id.
  - *A key whose claimed run never started.* A later submission under a
    claimed key that does not find its run is prepared afresh; its preparation
    is what admits or refuses it, naming the key. A claim with an unresolved
    admitted start or 32 pending attempts answers `IDEMPOTENCY_START_PENDING`
    (`unavailable`; submit again under the same key for the same run ID; no
    takeover; it may retire at the internal deadline). A claim that is
    unattached, sealing or releasing, a shared request blocked by an active
    owner slot, or a full 128-slot table answers `IDEMPOTENCY_KEY_HELD`
    (`unavailable`, no timestamp or free-by; retry later, or use another key
    for a full slot table). If the run can no longer start, preparation
    answers `failed_precondition` with its code (`SOURCE_RUN_GONE`,
    `SOURCE_INPUT_DROPPED`, `ORKFLOW_NOT_FOUND` or the refusal's own code); for
    `SOURCE_INPUT_DROPPED`, resending the original input under the same key
    starts the claimed run while the claim can accept it. A retired head or
    poisoned slot with no matching existing run answers `IDEMPOTENCY_KEY_RETIRED`
    (`failed_precondition`), or `CLAIM_RESET` (`internal`) for a reset, telling
    the caller to use another key; a matching retry that finds the existing run
    is answered with that run first. No answer gives a free-by instant for a
    held, unattached, sealing or retired key. A key read that fails answers
    `internal` with `STORE_REFUSED`, `CLUSTER_REFUSED`,
    `IDEMPOTENCY_HEAD_UNREADABLE`, `CLAIM_LIFE_UNREADABLE` or `CLAIM_RESET`, or
    `unavailable`; no start is issued blind. Before any candidate or head read,
    the capability guard and protocol activation checks apply and refuse
    `CLAIM_PROTOCOL_UNAVAILABLE`. Once the cluster's retention can no longer
    hold a claim execution that names a run, a missing execution is treated
    abnormal and poisons/retires its slot; a retry is answered with an existing
    matching run or refused retired and told to use a new key.
  - *Operator termination, reset and batch resets never free a key early.*
    There is no OrkStack command to free a key sooner and no record is edited
    by hand. Raw Temporal terminate or reset of a claim execution (find it by
    the slot's `claim_workflow_id`/`claim_execution`, workflow type
    `ClaimHeadWorkflow`) runs no release activity, leaves the head slot active
    (or poisoned) and blocks replacement even before observation; the next
    claim observation sees closed/reset/missing and CASes poison/retire before
    refusing. Use another key. A batch reset of workflows also resets open claim
    executions; each observed reset poisons its slot and retires a shared/raw
    key (`CLAIM_RESET`; no free-by), so use another key for any key in doubt. A
    claim workflow reset after normal release cannot remove a new slot because
    its new RunID no longer matches the slot's `claim_execution`.
  - *A start whose answer was lost is never recorded as a failure.* The
    engine reads the id: a run that landed is answered, and one that did not
    is `unavailable` with nothing recorded, for the retry to read again
    (`resource_exhausted` when the cluster said it was rate-limiting, and
    `canceled` or `deadline_exceeded` when the caller left first, as a
    `CancelRun` or schedule call the cluster could not answer is). Only
    a start the cluster definitely refused (invalid, not found, permission,
    failed precondition, unimplemented) is recorded as `RUN_START_FAILED`, and
    the caller calls `RefuseStart(runID, attemptToken)` for its pending token;
    an unknown outcome leaves that token pending until a retry or the internal
    deadline. If that record cannot be written, the submission says so
    (`unavailable`) instead of reporting a failure no replica can find.
  - *An id held by something else rebinds through the head once.* When the
    key's id was started by something that is not the key's own run, the head
    slot moves through `rebind_pending` (R2 metadata, `previous_run_id=R1`) to
    `synced` around Temporal `Rebind` R1->R2; no `AdmitStart`/`StartRun` before
    `synced`. A failed head CAS, lost response, failed Rebind or crash starts
    nothing and reconciles to `synced` only with matching binding evidence or
    poisons/retires; a poisoned/retired answer never uses stale or foreign R1
    and answers R2 only with synced evidence or existing matching metadata.
  - *The engine finishes on its own clock.* Once it has a candidate, it
    spends up to 30 s on the protocol check, claim-head CAS, attach, admission
    and start whatever the caller's deadline; a caller that left learns the
    outcome by submitting again under its key. A callback token is disclosed
    only to the submission that started the run.
  - *A key claimed by v0.3.0* (or answered by a v0.3.0 engine during a
    rollout before activation) carries no fingerprint and is answered as v0.3.0
    answered it: its run if found, its pending run if not, never started.
    Each pending answer logs a warning and counts
    `ork.idempotency.legacy_pending`. Activation drains old workers and accounts
    for such legacy executions by its paths; after activation old types are not
    polled or replayed, and old assertions cannot create a head.
  - *The cluster keeps a finished run at least a key's life.* The retention
    OrkStack sets on the cluster is the largest of the maximum run retention,
    `engine.idempotency_ttl` plus five minutes and
    `engine.concurrency.reset_audit_window` plus five minutes (what a key's
    closed limit remembers of its resets must stay readable until none of them
    could act again), plus the enforcement margin; an engine that cannot raise
    it to that refuses to boot; no namespace's run retention changes, and runs are retired when
    they were. Set `engine.idempotency_ttl` the same on every engine. After
    lowering it, or the maximum run retention, a claim execution missing once
    the cluster no longer holds it is treated abnormal and poisons/retires its
    slot; a retry is answered with an existing matching run or refused retired
    and told to use a new key.
- **One namespace, one deployment.** The engine's queue name is fixed, so two
  OrkStack deployments in one namespace would fight over the current version of
  `ork-tasks`. Give each environment its own namespace, as above.
- **`ORK_TEMPORAL_NAMESPACE` is the hard partition.** Nothing — no workflow, no
  activity, no queue, and no worker deployment — crosses it. Parallel test or
  staging environments get their own namespace.
- **Rolling a replica.** Stop it whenever you like: its runs continue on the
  other replicas' workers, and a client reconnects anywhere with
  `from_sequence`. Under versioning the constraint is the *version*, not the
  replica — do not take the **last** replica of a version down until that
  version reports `Drained` (§3 step 5).
- **Process hygiene.** Before any manual end-to-end, make sure no stray
  Orker of yours is still polling the namespace: a forgotten worker steals
  activities from every later run and looks like a code bug. Stop only what
  you started, by its PID — never by name or pattern (`AGENTS.md` §11.1). A
  pattern such as `/bin/orker$` matches every worktree's dev stack and every
  proof running on the host, and an unanchored `bin/ork` also matches the
  `orkctl` you are about to drive the deploy with. `make down` stops this
  worktree's dev stack, including any process whose executable is this
  worktree's `bin/ork` or `bin/orker`, and `scripts/proof-stop.sh
  proof/<name>` stops a proof you started.

### Temporal search attributes

Every `ork` registers the custom search attributes below on its Temporal
namespace (`temporal.namespace`, `ork-main` by default) at boot, before it
serves (`internal/task/searchattr.go`). Each group is its own registration
with its own answer, so a cluster that refuses one keeps the others. The
boot line `INFO connected to temporal` reports each answer under the key
the table names (`true`: the cluster indexes it). A group the cluster
refuses does not stop the boot: the engine logs `WARN visibility does not
index …` once, naming the attribute, and carries on without it. Only a
Temporal namespace the cluster still cannot see after a minute fails the
boot.

<!-- search-attributes: table -->
| Attribute | Type | Used for | Without it | Boot log key |
|---|---|---|---|---|
| `OrkflowNamespace` | Keyword | listing, counting and `max_running` of one OrkStack namespace's live runs | each list, count and `max_running` check walks the runs instead (a count, every live run; a list, every run), and one that cannot finish the walk fails rather than answer short | `run_namespace_index` |
| `OrkflowOriginKind` | Keyword | filtering runs by `origin.kind` | a list filtered by origin walks every run instead, and fails rather than answer short when it cannot finish | `run_origin_index` |
| `OrkflowOriginId` | Keyword | filtering runs by `origin.id` | a list filtered by origin walks every run instead, and fails rather than answer short when it cannot finish | `run_origin_index` |
| `OrkflowOriginRootRunId` | Keyword | filtering runs by `origin.root_run_id` (everything below a root) | a list filtered by root walks every run instead, and fails rather than answer short when it cannot finish | `run_root_index` |
| `OrkflowRunPaused` | Keyword | showing a paused run as `PAUSED` in lists, the `PAUSED` status filter, and the paused-runs count (`ork.runs.paused`) | a paused run lists as `RUNNING`, a list filtered on `PAUSED` is refused, and paused runs are not counted; once runs have written it, removing it stops them (below) | `run_paused_index` |
| `OrkflowResultsRecorded` | Keyword | `true` on a run whose results are recorded by the engine (one that holds a task identity, or belongs to a run tree in which one does), stamped at its start: the `results_recorded` run filter and `orkctl run records --not-applied` | the engine warns at boot, naming it, and starts; its runs carry no mark, and the filter and the command are refused by name | `results_recorded_index` |
| `OrkflowPayloadEngineKey` | Keyword | the id of the engines' payload key a sealed run's or schedule's own key is wrapped under, stamped at its start: the open runs under one key file are counted by it before the file is retired, and `orkctl release status` counts the open runs that have encrypted payloads by its presence | **required while payload encryption is on**: registered at boot with the others, and the engine refuses to start without it, naming it, its type and the command that creates it. Unused otherwise | `payload_engine_key_index` |
| `OrkflowGatePhase` | Keyword | a concurrency gate's phase, `active` or `lingering`, so the cluster counts a namespace's active limit keys | concurrency limits cannot be held on this cluster, and `ork.concurrency.index_unavailable` reads 1 | `concurrency_index` |
| `OrkflowRunQueued` | Keyword | `true` on a run waiting for a concurrency slot | concurrency limits cannot be held on this cluster, and `ork.concurrency.index_unavailable` reads 1 | `concurrency_index` |
| `OrkflowConcurrencyHeld` | KeywordList | the gate ids a run holds, by which a rebuilding gate lists the open runs | concurrency limits cannot be held on this cluster, and `ork.concurrency.index_unavailable` reads 1 | `concurrency_index` |
| `OrkflowConcurrencyQueued` | KeywordList | the gate ids a run is queued at; a rebuilding gate lists the open runs by it too, beside `OrkflowConcurrencyHeld` | concurrency limits cannot be held on this cluster, and `ork.concurrency.index_unavailable` reads 1 | `concurrency_index` |

`concurrency_index` is `true` only when the four concurrency attributes and
`OrkflowNamespace` are all usable; one already registered under another type
makes the four unusable, and the boot names it.

Never remove one while runs are open. `OrkflowRunPaused` above all: a run
started while it was registered writes it at each pause and unpause, and
stops there, neither progressing nor ending, until it is registered again
(docs/LIMITATIONS.md, "Paused-run index"). The engine also reads two
attributes the cluster owns, `TemporalWorkerDeploymentVersion` and
`TemporalScheduledStartTime`; they need nothing from you.

**When the engine cannot register them.** The engine registers them through
Temporal's operator API. A cluster whose operator API is behind an
authorizer that refuses the engine needs them added by someone who may:
add them before the first engine boots, or restart the engines afterwards
so each finds them. A command for an attribute that already exists is
refused and changes nothing.

On a self-hosted cluster, with the `temporal` CLI and a principal allowed
to call the operator API:

<!-- search-attributes: self-hosted -->
```bash
temporal operator search-attribute create --namespace ork-main --name OrkflowNamespace --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowOriginKind --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowOriginId --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowOriginRootRunId --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowRunPaused --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowResultsRecorded --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowPayloadEngineKey --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowGatePhase --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowRunQueued --type Keyword
temporal operator search-attribute create --namespace ork-main --name OrkflowConcurrencyHeld --type KeywordList
temporal operator search-attribute create --namespace ork-main --name OrkflowConcurrencyQueued --type KeywordList
temporal operator search-attribute list --namespace ork-main
```

Temporal Cloud is not supported yet as a whole: the engine also registers
its namespace and sets its retention, which Cloud administers itself
(docs/LIMITATIONS.md, "Engine, cluster and gateway"). Its search attributes
are added with `tcld`, by a user who holds Namespace Admin on the namespace
(an Account Owner or Global Admin holds it on every namespace); Cloud names
a namespace `<namespace>.<account>`:

<!-- search-attributes: cloud -->
```bash
tcld namespace search-attributes add --namespace ork-main.acct1 \
  --search-attribute OrkflowNamespace=Keyword \
  --search-attribute OrkflowOriginKind=Keyword \
  --search-attribute OrkflowOriginId=Keyword \
  --search-attribute OrkflowOriginRootRunId=Keyword \
  --search-attribute OrkflowRunPaused=Keyword \
  --search-attribute OrkflowResultsRecorded=Keyword \
  --search-attribute OrkflowPayloadEngineKey=Keyword \
  --search-attribute OrkflowGatePhase=Keyword \
  --search-attribute OrkflowRunQueued=Keyword \
  --search-attribute OrkflowConcurrencyHeld=KeywordList \
  --search-attribute OrkflowConcurrencyQueued=KeywordList
```

Replace `ork-main` with your `temporal.namespace`, and `acct1` with your
account id. The newer `temporal cloud namespace search-attribute create`
does the same, one `--name` and `--type` at a time.

**Limits.** Temporal bounds custom attributes per namespace and type, and
counts your own attributes in the same namespace against them:

| Visibility store | Keyword | KeywordList |
|---|---|---|
| SQL (PostgreSQL 12+, MySQL 8.0.17+, SQLite 3.31.0+) | 10 | 3 |
| Temporal Cloud | 40 | 5 |
| Elasticsearch | no Temporal limit | no Temporal limit |

OrkStack uses eight Keyword and two KeywordList attributes, nine Keyword
with payload encryption on, so a SQL-backed namespace has two Keyword (one
with payload encryption) and one KeywordList left for your own. On Elasticsearch an attribute is shared by every
namespace of the cluster. Temporal Cloud does not support removing a custom
attribute (its docs send you to Temporal Support), so one added there
stays.

Sources: Temporal's [search attribute
limits](https://docs.temporal.io/search-attribute), [self-hosted and
Cloud creation](https://docs.temporal.io/self-hosted-guide/visibility/custom-search-attributes),
[`tcld namespace search-attributes add`](https://docs.temporal.io/cloud/tcld/namespace)
and [Cloud permissions](https://docs.temporal.io/cloud/users).

#### Running without Temporal admin rights

On a cluster another team runs, the engine's Temporal credential need not be
an admin's. Three things then need a cluster admin, once, before the first
engine boots: the namespace, its retention, and the search attributes above.
With those in place every `ork` and `orker` boots on a credential that
needs no admin access (below says exactly what it needs). Set
`temporal.manage_namespace: false` there too, so neither binary asks the
cluster to change them at all ("A cluster OrkStack does not administer").

**What the cluster admin creates.** The retention is the namespace's
retention TTL, and it decides OrkStack's maximum run retention: an engine
that may not change it takes the TTL less `engine.cleanup.retention_buffer`
(24h by default) as the maximum, and refuses to boot when that is not
longer than an idempotency key's life (`engine.idempotency_ttl`, 24h, plus
5 minutes) or a concurrency reset's (`engine.concurrency.reset_audit_window`,
24h, plus 5 minutes). `96h` gives the default 72h maximum. On a self-hosted cluster:

```bash
temporal operator namespace create --namespace ork-main --retention 96h
```

then the search attributes, with the self-hosted commands above. On
Temporal Cloud (not supported yet as a whole, above), Cloud sets retention
in whole days:

```bash
tcld namespace create --namespace ork-main --region <region> --retention-days 4 \
  --search-attribute OrkflowNamespace=Keyword \
  --search-attribute OrkflowOriginKind=Keyword \
  --search-attribute OrkflowOriginId=Keyword \
  --search-attribute OrkflowOriginRootRunId=Keyword \
  --search-attribute OrkflowRunPaused=Keyword \
  --search-attribute OrkflowResultsRecorded=Keyword \
  --search-attribute OrkflowPayloadEngineKey=Keyword \
  --search-attribute OrkflowGatePhase=Keyword \
  --search-attribute OrkflowRunQueued=Keyword \
  --search-attribute OrkflowConcurrencyHeld=KeywordList \
  --search-attribute OrkflowConcurrencyQueued=KeywordList
```

**What the engine's credential then needs.** Every call `ork` and `orker`
make, at boot and while they run, other than the three above, is one
Temporal's own authorizer classes as read or write access to the
namespace: starting, signalling, cancelling, describing, listing, counting
and deleting runs, reading their history, polling and completing tasks,
heartbeats, schedules (the concurrency census's, `ork-conc-census`, which
any engine creates or updates at boot, and an OrkStack schedule someone
creates), describing task queues, and, when versioning is on, setting a
Worker Deployment's current or ramping version (`orkctl release`). Temporal
Cloud lists most of these under its namespace Write permission.

| Cluster | The engine's and the Orker's credential |
|---|---|
| self-hosted, Temporal's default authorizer and claim mapper | `write` on the namespace (`ork-main:write`), and `read` on the cluster (`temporal-system:read`): the SDK asks `GetSystemInfo` before its first call, and Temporal classes that as a cluster read. That default authorizer applies a cluster role to every namespace, so `temporal-system:read` also lets the credential read every other namespace's runs and histories: on a shared cluster, agree that with its admin, or have the cluster's own authorizer allow `GetSystemInfo` alone |
| self-hosted, an authorizer of your own | what yours grants for the calls above; none needs admin access |
| Temporal Cloud | Write permission on the namespace, held by the user or service account whose API key or certificate the engine uses |

What could not be checked against Temporal Cloud's published permissions,
which do not list them: `GetSystemInfo`, `ListSearchAttributes`,
`DeleteWorkflowExecution`, `StartActivityExecution` (how `orkctl orker`
reaches one Orker) and the Worker Deployment calls. Temporal's own server
classes each as read or write access to the namespace (`GetSystemInfo` to
the cluster).

**What still needs admin rights.** Raising the maximum run retention
(`orkctl admin retention set`) above the TTL less the buffer is refused
until a cluster admin raises the TTL first; lowering it needs nothing. A
search attribute a later release adds must be created by the admin before
that release's engines boot, or the feature it serves falls back as the
table says.

**The boot lines that confirm it.**

```text
INFO connected to temporal … run_namespace_index=true run_origin_index=true run_root_index=true run_paused_index=true concurrency_index=true
INFO retention maximum derived from the cluster: this engine may not change the namespace's retention … cluster_retention=96h0m0s max_run_retention=72h0m0s
WARN the cluster refused to set the retention backstop; the retention it keeps covers it … cluster_retention=96h0m0s backstop=96h0m0s
```

The first line's `true`s say every attribute was found. A first boot logs
the INFO line: it asked whether it may set the retention, was refused, and
derived the maximum from the TTL. The WARN line appears when the TTL is
longer than the backstop and the engine may not lower it, once per process
for each pair of values, and then at DEBUG. Every refusal, logged or not,
counts `ork.retention.backstop.refused{outcome="covered"}`. A namespace whose TTL
is too short refuses the boot, naming the TTL to set and the command that
sets it, and counts `outcome="short"`, which pages
([RUNBOOKS.md](./RUNBOOKS.md), RetentionBackstopShort); in the cleanup loop
it keeps the engine running on the shorter TTL.

#### A narrower credential for Orkers

By default an Orker's Temporal credential can do whatever the engine's can.
An Orker needs far less, and a self-hosted cluster whose authorizer you build
into its server (Temporal's `temporal.WithAuthorizer` and
`temporal.WithClaimMapper`) can hold it to exactly this. Temporal's shipped
authorizer cannot: its smallest role that lets a worker poll also lets it
start, signal and terminate runs. Temporal Cloud has no role for a worker
alone either, so there this recipe does not exist.

Give the Orkers credentials of their own (the settings of "Temporal over TLS"
are each binary's), run them with `temporal.manage_namespace: false`, and
admit an Orker's credential to these calls and no other:

| Call | Who makes it | Why |
|---|---|---|
| `/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo` | every Orker | the SDK asks the cluster's capabilities before its first call |
| `/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace` | every Orker | with `temporal.manage_namespace: false`, the check of its namespace at boot |
| `/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue` | every Orker | activity tasks on its pool's channel, its control channel, the presence channel and its pins' channels; never a workflow task |
| `/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat` | every Orker | a running attempt's heartbeat, which also brings it a cancellation |
| `/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted` | every Orker | an attempt that ended |
| `/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed` | every Orker | an attempt that failed |
| `/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled` | every Orker | an attempt that was cancelled |
| `/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat` | every Orker | the SDK's own liveness report |
| `/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker` | every Orker | the SDK's notice when the Orker stops |
| `/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution` | pin hosts only | the SDK's answer to the run that asked for a pin: a Signal named by the pin's session id, a lower-case UUID, with an input of a few hundred bytes |

Admit the activity poll on an Orker's own channels and refuse it the
workflow-task poll: the default pool's channel has the name the engine's runs
are decided on, so a rule by channel alone would let an
Orker answer workflow tasks.

**A pin host is the exception, and it is narrow.** An Orker with
`ORK_ORKER_MAX_PINS` at zero never signals; give it no `SignalWorkflowExecution`
at all. A pin host must send one Signal for each pin it opens: the Temporal
SDK's session creation answers the run that asked for the pin that way.
Admit it only when your authorizer has checked the request itself:

- the signal's name is a canonical lower-case UUID (36 characters, as
  `uuid.NewString` writes it). Every signal OrkStack acts on (an await's
  resolution, a pause, a concurrency grant) is named in words, so none can
  pass;
- the signal's input is at most 16 KiB.

An authorizer that admits `SignalWorkflowExecution` by its name alone gives a
pin host's credential every Signal, an approval's among them, and loses what
this recipe is for.

**What a pin host's credential can still do.** Signals named like a session
reach any run, and a run reads only the one its own pin asked for, so none is
acted on. But each is recorded in the run's history: a stolen pin host's
credential can send many and grow a run's history toward its limit, which ends
the run `RUN_HISTORY_LIMIT`. That is an outage, not a forged decision. Keep
pin hosts to the pools that need pins.

`TestIntegration_AnOrkerCallsOnlyItsList` (`cmd/orkctl`) runs an engine, an
Orker without pins and a pin host under such an authorizer
(`test/tools/temporal-authz`, built with the Temporal server go.mod there pins)
and fails on any call this table does not name, on any it names that no path
made, and unless a pin host's own credential is refused an await's resolution.

### Temporal over TLS

`ork` and `orker` dial Temporal in plaintext by default. Each binary has its
own settings (§1), so the engine and the Orkers can hold different
credentials:

| Setting | What it does |
|---|---|
| `temporal.tls.enabled` | TLS, verifying the server against the system roots |
| `temporal.tls.ca_file` | verify the server against these PEM roots instead |
| `temporal.tls.cert_file`, `temporal.tls.key_file` | a client certificate and its key, for mutual TLS; set both or neither |
| `temporal.tls.server_name` | the name the server's certificate must hold, when it is not `temporal.address`'s host |
| `temporal.api_key_file` | a file holding an API key, sent as a bearer on every call |

Any of the files, or `server_name`, turns TLS on. `enabled: false` beside one
of them is refused, so a client key or an API key is never sent in
plaintext. There is no setting that skips verification of the server: a
cluster with a private CA uses `ca_file`. The minimum is TLS 1.2.

At boot each file must be a regular file of at most 1 MiB that reads and
parses, the key must match its certificate, and an API key must be printable
ASCII with no space; a refusal names the setting and never a file's content.

**Rotation without a restart.** A file is re-read when its inode, size or
modification time changes, and once a minute in any case, so a Kubernetes
projected volume (whose files are links to a directory that is swapped) and
a replacement within one second are both seen. A changed certificate is
used at the next handshake, a changed API key at the next call. A re-read is
checked as boot checks it: half a pair, or a file that does not parse, is
not adopted, the last good value stays in use, and the refusal is logged and
counted (below). A path or a server name of white space alone is refused at
boot rather than read as unset. An environment variable that is set but
empty still wins over the configuration file (§1), so a template that
renders `ORK_TEMPORAL_TLS_CA_FILE=` empty turns that setting off: the boot
line `temporal connection` says `tls=false` when no setting is in force.

**Expiry.** Each process also looks at its files once a minute, so a
connection that stays up for weeks still sees a rotation and an approaching
end. A certificate within seven days of its end, or past it, is logged at
warn once a day; it is still used, since the server is what refuses it.

| Metric | Labels | What it counts |
|---|---|---|
| `ork.tls.reload` | `ork.file`, `ork.outcome` | each re-read of a changed file: `adopted`, or `refused` (the last good value stays in use) |
| `ork.tls.cert.not_after` | `ork.file` | the end, in Unix seconds, of the certificates a file holds; for a CA file, the earliest |
| `ork.temporal.auth_failures` | | calls the cluster refused as unauthenticated: a revoked key or an expired certificate shows here |

`ork.file` is the setting that names the file (`temporal.tls.cert_file`, …),
never its path. A refused file is logged at error, again each hour while it
stays refused, and at info when it holds the value in force again; a look at
a file that has not returned after a minute (a hung network mount) is logged
at error.

On an Orker, every file these settings name is one of its own paths, which
no secret floor admits as a task's secret (§5, "Secrets on a shared pool").
`orkctl` never dials Temporal and needs none of this.

### A cluster OrkStack does not administer

By default each binary creates the Temporal namespace at boot, the engine
registers the search attributes above, and the engine sets the namespace's
retention from the maximum run retention. A managed cluster (Temporal Cloud,
or one another team runs) administers namespaces through its own control
plane. There, set `temporal.manage_namespace: false` on every `ork` and
`orker`: neither then makes any of those calls, and each checks instead.

- **The namespace.** Each binary describes it at boot and refuses to start
  when the cluster does not have it, naming it and the command that creates
  it.
- **The search attributes.** The engine reads which the namespace has. Each
  one missing, or of another type, is logged at warn with its name, its type,
  what goes without it and the command that creates it; the engine starts,
  and only the feature that attribute serves falls back, as the table above
  says. `OrkflowPayloadEngineKey` (Keyword) is the exception: while payload
  encryption is on, the engine refuses to start without it, managed or not,
  because the open runs under one engine key are counted by it before that
  key's file may be retired.
- **The retention.** The engine never sets it. It needs the cluster to keep a
  finished run at least as long as the larger of the maximum run retention
  and an idempotency key's life, plus `engine.cleanup.retention_buffer`: the
  retention the engine would otherwise set itself. Shorter, the engine
  refuses to start, saying the retention it found and the one it needs. A
  first boot takes the retention it finds less the buffer as the maximum.
  `orkctl admin retention set` refuses (`failed_precondition`, with the same
  two numbers) a maximum the cluster's retention could not hold; lowering it
  is always allowed.
- **The interval.** The cluster's retention can be lowered at any time by
  whoever administers it, and a run the cluster deletes before OrkStack
  retires it is lost. So the archive sweep reads the retention again on
  every pass (below), and the engine refuses to start when
  `engine.cleanup.interval` is longer than `engine.cleanup.retention_buffer`,
  since a lowered retention could otherwise delete a run between two checks.

The two refusals that name the cluster's retention, at boot and from
`orkctl admin retention set`, are the only places OrkStack names it to a
client: an operator has to act on it there.

**The check on every pass.** Managed or not, each pass of the archive sweep
compares the cluster's retention with what the maximum run retention needs.

| Outcome | What happens |
|---|---|
| `confirmed` | nothing more |
| `short` | logged at error with both numbers, the finished runs at risk and when the first of them is deleted; `orkctl admin retention get` and the Admin page's Maximum run retention say so until it clears |
| `failed` | the retention or the stored maximum could not be read, or the cluster reported none: counted, never read as a pass. After a `short` check it keeps that warning, and adds that it could not be checked again; otherwise, after three in a row it is logged at error, and the Admin page says since when the cluster's retention has not been confirmed and why |

A check older than three cleanup intervals is not read as current: the
Admin page then says since when the retention has not been checked, as a
stalled sweep checks nothing. A pass the engine's shutdown interrupts makes
no check. The finished runs at risk are those a pass could not confirm have
an archive; a run with one is kept by the archive.

| Metric | Labels | What it counts |
|---|---|---|
| `ork.temporal.retention_check` | `outcome` | each pass's check: `confirmed`, `short` or `failed` |
| `ork.temporal.retention_short` | | seconds the cluster's retention is short of what is needed at the last check; 0 when it is not. A failed check after a short one keeps the shortfall |

### The API listener's TLS

The API listener serves plaintext HTTP/1.1 and HTTP/2 by default, for a
gateway in front to terminate TLS. Without one, the engine serves TLS
itself:

| Setting | What it does |
|---|---|
| `engine.tls.cert_file`, `engine.tls.key_file` | the server certificate chain and its key; set both or neither. The port then serves HTTP/1.1 and HTTP/2 over TLS (ALPN) and no plaintext |
| `engine.tls.client_ca_file` | PEM roots a client certificate must chain to. The listener requests one and does not require one, since a browser has none and signs in; a certificate that is presented and does not verify fails the handshake |

The rules are those of "Temporal over TLS": every file must be a regular
file of at most 1 MiB that reads and parses, the key must match its
certificate, a client CA needs a certificate, a refusal names the setting
and never a file's content, and the minimum is TLS 1.2. Files are re-read
on change and once a minute, as there, and counted on the same metrics,
`ork.file` being `engine.tls.cert_file` or `engine.tls.client_ca_file`. A
changed client CA takes effect at the next handshake: a connection already
open keeps the certificate it was opened with until it closes, so a
revocation by replacing the CA file takes effect as clients reconnect. A
client CA only decides which client certificates may be presented: a
verified certificate does not yet authenticate a caller (AUTHENTICATION.md).
Health checks stay on the admin listener, which does not serve TLS.

`orkctl` reaches an engine serving TLS with an `https://` server, verified
against the system's roots or `--ca-file` (`ORK_CA_FILE`), and presents a
certificate with `--client-cert` and `--client-key`. It presents that
certificate whenever the engine asks for one, whatever issuers the engine
names, so one the engine does not trust fails the handshake rather than
being left out; an engine that asks for none is said, once, on stderr. An Orker reaches it
with `orker.engine.ca_file` and, for mutual TLS, `orker.engine.auth.cert_file`
and `orker.engine.auth.key_file`.

### The processes themselves

`ork` holds signing keys and `orker` holds tokens and the forms of the secrets
it masks. On Linux a process's memory can be read by its own user through a
core dump, `/proc/<pid>/mem` or a debugger, so at start, before the
configuration file is read, both binaries make themselves undumpable
(`prctl(PR_SET_DUMPABLE, 0)`): the kernel writes no core dump for them, gives
their `/proc` entries to root, and refuses a trace by another process of the
same user.

- It is not inherited by what they start: the flag is reset when a program is
  executed, so the container CLI an Orker runs, and the containers behind it,
  are untouched. The core-size limit, which is inherited, is not lowered.
- `process.allow_debug: true` (`ORK_PROCESS_ALLOW_DEBUG`) leaves the process
  as it was, for an operator who must attach a debugger or take a dump, and is
  logged at warning at every boot while set. The admin listener's profiling
  endpoints are unaffected either way.
- A `prctl` that fails is logged at error and the process starts all the
  same.
- Off Linux it does nothing.
- It does not stop root, a kernel debugger, a hypervisor or the host's
  hibernation image. Set `kernel.yama.ptrace_scope` to `1` or more, and keep
  swap off or encrypted, on a host where that matters.

**Secrets on disk.** An Orker writes tasks' secrets to memory-backed
storage only (`orker.secrets.dir`, §1), and identity tokens and credentials
to memory-backed storage where it can (`orker.identity.dir`, §1). What you configure is yours to place: keep `ork`'s and `orker`'s
configuration files, and every file that holds a credential they read (an
engine's key files, an Orker's storage or engine credential, a trusted
issuer's keys), on memory-backed storage or an encrypted disk. OrkStack does
not check where they lie. A killed attempt's secrets are cleared at the next
boot from the root that boot chooses: after a change of
`orker.secrets.dir`, or of `$XDG_RUNTIME_DIR`, remove the old root's
`<orker-id>` directory yourself.

### Health checks

`ork --healthcheck` and `orker --healthcheck` ask the process's own admin
listener whether it is ready, and exit with the answer. They exist for a
container that has no shell: the `ork` and `orker` images are distroless, so a
Docker `HEALTHCHECK`, a Compose `healthcheck:` or an exec probe has no `curl`
or `wget` to run. The binary makes the request itself. It starts nothing: no
engine boot, no Temporal connection, no store.

- **What it asks.** `GET /readyz` on `ORK_ADMIN_ADDR` (`telemetry.admin_addr`),
  the listener of §7. It reads its configuration the way a boot does:
  `--config PATH`, `ORK_CONFIG_FILE` and `--no-config` mean what they mean for
  the daemon, and an environment variable wins over the file. Give the check
  the daemon's configuration, and the two cannot disagree about the address.
  A listener bound to every interface (`:9464`, `0.0.0.0:9464`, `[::]:9464`) is
  asked on loopback, `127.0.0.1` or `::1`, because a wildcard address says where
  to listen and is no place to connect to. Any other host is asked as written,
  since a listener bound to `10.1.2.3` does not answer on loopback.
- **What it answers.** Exit `0` and one line on stdout, `ork: ready (http://…)`,
  when `/readyz` answers `200`. Exit `1` and one line on stderr, with the
  reason, for everything else: `503 Service Unavailable: not ready` while the
  process boots or shuts down, `connection refused` when nothing listens,
  `no answer within 3s`, or any other status. An unset `ORK_ADMIN_ADDR` is exit
  `1` naming the variable, because a process with no admin listener has nothing
  to ask. A random port (`:0`) is refused for the same reason: a check cannot
  know it. A bad argument, and `--healthcheck` with `--check`, are exit `2`.
- **What ready means.** It is the process's own claim, not a probe of its
  dependencies. `ork` is ready once its API is serving, and `orker` once its
  task, control and presence workers are all polling. It flips once at boot
  and once at shutdown: a Temporal or object storage outage that begins after
  boot does not make either unready.
- **Wiring it.** Set `ORK_ADMIN_ADDR` inside the container, on loopback if
  nothing outside should reach it (`ORK_ADMIN_ADDR=127.0.0.1:9464`; it is never
  published), and run the same binary with the flag and the same environment:

  ```yaml
  healthcheck:
    test:
      - CMD
      - "/usr/local/bin/ork"   # orker: /usr/local/bin/orker
      - "--healthcheck"
    interval: 10s
    timeout: 5s
    start_period: 30s
    retries: 3
  ```

  `start_period` is the boot: a check that fails inside it does not count
  against `retries`. The check itself gives up after 3 seconds.
- **How long an Orker's boot can take.** An Orker is not ready until its boot
  checks pass, and one of them runs a container, built as a task's is, to
  prove the work root can be bound and that the runtime gives a task its
  posture, then cancels a second one as a task is cancelled. On a healthy
  daemon that takes seconds. On a daemon that is overloaded or wedged it can
  take up to seven times `orker.docker.bind_probe_timeout` plus 230 seconds
  for removing what it gave up on and the first container, and for that
  cancellation (17 minutes 50 seconds at the default), and longer by
  `orker.docker.pull_timeout` when the probe image is not local, before the
  Orker refuses to start with
  `BIND_PROBE_TIMED_OUT` ([REASONS.md](REASONS.md)). A supervisor that gives
  up sooner (a Compose check whose `start_period` plus `interval` times
  `retries` is shorter than that, a start-up timeout in an init system)
  reports the Orker unhealthy or failed before it can say why. Size the
  allowance to that bound, or lower the setting to the longest start you would
  wait for, and read the Orker's log for the reason. `make up` waits 60
  seconds for the Orker and then stops with a pointer to `.run/orker.log`,
  where the refusal appears when the probe ends.

### Running the published images

Each release publishes `ork`, `orker` and `orkctl` images to
`ghcr.io/orkstack`, for linux/amd64 and linux/arm64, beside the first-party
activity and source images ([UPGRADING.md](UPGRADING.md), "Release artifacts"):
eleven images in all. There is no UI image: `ork` serves the web UI itself (§0, "The
web UI"). The quickstart's [`compose.yaml`](../compose.yaml) runs the same
three services on one machine, built from a clone from the same stages
([`deploy/source/Dockerfile`](../deploy/source/Dockerfile)), and is the worked
example of what follows. It is checked by `internal/dist`'s tests, and run end
to end on a release's own images, by digest, by
`scripts/quickstart-smoke.sh --release` before the release publishes
anything.

| Image | Runs | User | Settings it needs in a container |
|---|---|---|---|
| `ork` | `/usr/local/bin/ork`, which serves the web UI at `/` on its API port | non-root | the API on `ORK_HTTP_ADDR` (default `:8080`, every interface), Temporal (`ORK_TEMPORAL_ADDRESS`), the store (`ORK_ARTIFACT_BACKEND=s3`, `ORK_S3_*`), and `ORK_ADMIN_ADDR` for a health check. The UI it serves needs no setting |
| `orker` | `/usr/local/bin/orker`, with the `docker` CLI | root | the Docker socket (or Podman's Docker-compatible one, [Running on Podman](#running-on-podman)) and a work directory, below; Temporal and the store as for `ork` |
| `orkctl` | `/usr/local/bin/orkctl` | non-root | `ORK_SERVER`; its working directory is `/work` |

**The Orker in a container.** The Orker starts each task's container through
the host's Docker daemon, so its container needs that daemon's socket
(`/var/run/docker.sock`). On Kubernetes, an Orker pod has an engine of its own
instead ("Orkers on Kubernetes", below). Whoever can use the socket can start
a privileged container: the Orker container is as trusted as root on its host
([SECURITY_MODEL.md](SECURITY_MODEL.md), "The Orker's own access to the
host"). Give the socket to the Orker and to nothing else. Four more rules
follow from the daemon reading paths on the host:

- **The work directory is the same path inside and out.** The daemon
  bind-mounts each task's workspace from `ORK_ORKER_WORKDIR` as a host path,
  so mount the host directory at that same path in the container
  (`-v /var/lib/orkstack/work:/var/lib/orkstack/work`). On a machine whose
  daemon runs in a virtual machine (colima, for example), the directory
  must also be one the virtual machine shares; the Orker's boot check refuses
  one it cannot bind (`WORKDIR_NOT_BINDABLE`).
- **Tasks' secrets are on memory the daemon sees at the same path.** The Orker
  writes them only to tmpfs (`orker.secrets.dir`, §1), by default
  `/dev/shm/orkstack-secrets-<uid>`, and the daemon binds them from there, so
  mount the host's `/dev/shm` at `/dev/shm` in the container
  (`-v /dev/shm:/dev/shm`, as `compose.yaml` does), or set
  `ORK_ORKER_SECRETS_DIR` to a tmpfs directory of the Orker's own at `0700`
  mounted at the same path inside and out. Otherwise the Orker refuses to
  start: `tasks' secrets storage: orker.secrets.dir, … a container could not
  read a file put there`.
- **One `ORK_ORKER_ID` per Orker, set explicitly.** The default id is derived
  from the container's host name and work directory, and the identity lock
  lives in the container's own `/tmp`: two Orker containers on one daemon
  must each be given a distinct id.
- **A stop timeout that covers the Orker's stop grace.** A stopped Orker lets
  its running tasks finish for `ORK_ORKER_STOP_GRACE` (24h by default), then
  hands back what remains; give its container the grace plus about 12 minutes
  (`stop_grace_period: 24h15m`, or `ORK_ORKER_STOP_GRACE: 60s` with
  `stop_grace_period: 15m`, "Stop timeouts") and run it with an init
  (`init: true`), so a signal reaches the process.

**The activity catalog.** A release's `ork` resolves `uses: shell` and the
other first-party names by the tag of its release line, for example
`ghcr.io/orkstack/activity-shell:0.4` for every 0.4 release; that tag moves to
each patch release of the line. To pin the exact release instead, set
`ORK_ACTIVITY_CATALOG` to the images by tag and digest. (The quickstart's
catalog names the activities it built and pushed to its own registry, by tag;
each Orkflow created pins the digest the tag names then.)

### Running on Podman

Podman is a second engine of the one runtime the Orker ships
([OCI_ACTIVITY_CONTRACT.md](OCI_ACTIVITY_CONTRACT.md), "§9"). Two shapes are
supported, each with the Orker as root inside the runtime:

- **The podman CLI**: `orker.docker.cli: podman` (`ORK_DOCKER_CLI=podman`),
  which also makes `podman` on `PATH` the default `orker.docker.bin`.
- **The release image on a Podman socket**: the `orker` image's docker CLI
  against Podman's Docker-compatible socket (`podman system service`, or
  `podman.socket`), mounted where the Docker socket would be. Nothing is set:
  the CLI is `docker`, and the engine is asked.

Either way the Orker asks the engine at boot, logs it (`container runtime
engine=podman cli=… rootless=… seccomp=engine-default`), and runs its boot
probe, which refuses to start with `RUNTIME_POSTURE_REFUSED` on a host that
does not give a task's container its posture, or whose cancelled workload
never hears SIGTERM ([Rootful Podman under AppArmor](#rootful-podman-under-apparmor)).
The probe is what makes the host requirements below checked rather than
assumed.

What differs from Docker, by design:

- **Seccomp.** The Podman engine has no name for its default profile and reads
  `seccomp=builtin` as a file path, so the Orker spells nothing and the engine
  applies its own default; the probe checks that a filter is active
  (`Seccomp: 2`), not that it is Docker's profile. DescribeOrker's security
  profile says `seccomp=engine-default`.
- **Proxy variables.** The podman CLI forwards its own process's
  `HTTP_PROXY`, `https_proxy` and `NO_PROXY`, credentials included, into every
  container unless told not to; the Orker passes `--http-proxy=false`, and the
  probe refuses any `*_proxy` variable it finds.
- **`/run` and `/var/tmp`.** Podman's `--read-only` leaves both writable, so
  each gets an empty read-only tmpfs. On an image whose `/var/tmp` is a
  symlink to `/tmp`, that turns `/tmp` read-only on Podman.
- **The escape hatch** (`run_as_orker_user`, `orker.resources.force_user`).
  On a rootless podman CLI it is rendered with `--userns=keep-id`, which lands
  as the Orker. The docker CLI cannot say that, so against a rootless Podman
  socket, run by a non-root Orker, the hatch lands as another host user, and
  the probe makes such tasks fail `RUN_AS_ORKER_UNAVAILABLE`.
- **The embedded image layout** (`orker.image_layout`) does not work on
  Podman: Podman does not find what it loaded by the pinned digest, so a task
  whose pull fails there fails `IMAGE_PULL_FAILED` rather than falling back.

Host requirements, each of which the probe or the first task finds when
missing:

- **cgroup v2 with the `cpu`, `memory` and `pids` controllers delegated** to
  the user a rootless Podman runs as, the systemd cgroup manager
  (`cgroup_manager = "systemd"` in `containers.conf`), and an OCI runtime
  built with systemd support (runc; a static crun without it failed). A limit
  that is not enforced refuses boot, naming it.
- **An init binary** for `--init`: `catatonit` where `containers.conf`'s
  `init_path` says.
- **A subordinate uid and gid range of at least 65536** for the Orker's user
  (`/etc/subuid`, `/etc/subgid`), for rootless Podman.
- **Qualified image references.** Podman's enforcing short-name mode refuses
  `alpine:3.24` where more than one search registry is configured; the boot
  probe's image is fully qualified and pinned, and an activity's reference
  is resolved before it reaches the runtime.
- **`insecure = true` for a plain-HTTP registry** in `registries.conf`, the
  local development registry included (`[[registry]] location =
  "localhost:5001"`). Docker trusts a loopback registry by itself; Podman does
  not, and a pull from it fails `IMAGE_PULL_FAILED`.
- **No SELinux or AppArmor relabelling yet.** Binds carry no relabel option,
  so on an enforcing SELinux host the boot probe's container cannot read its
  bind and boot refuses `WORKDIR_NOT_BINDABLE`; this has not been measured.
- **Rootful Podman under AppArmor 5 needs one rule added**, below.

#### Rootful Podman under AppArmor

On a host whose AppArmor stacks a container's processes with the OCI
runtime's own profile (AppArmor 5, Ubuntu 25.10 and later), rootful Podman
runs a container's init under its generated profile,
`containers-default-<version>`, and the workload the init starts under the
stacked label `containers-default-<version>//&crun`. That profile lets a
process signal only its own exact label, so the init cannot pass SIGTERM on
to the workload: a cancelled task is killed at the end of its grace without
its cleanup. The kernel log has one denial per cancelled container (measured
on ubuntu-26.04, Podman 5.7.0, `containers-default-0.66.0`):

```text
apparmor="DENIED" operation="signal" class="signal" profile="containers-default-0.66.0" comm="podman-init" requested_mask="send" denied_mask="send" signal=term peer="containers-default-0.66.0//&crun"
```

The boot probe finds it: its second container traps SIGTERM and is cancelled
as a task is, and an Orker whose workload never hears it refuses to start
with `RUNTIME_POSTURE_REFUSED`, quoting the stacked label. Rootless Podman
applies no AppArmor profile to its containers and is not affected.

Podman generates that profile and loads it into the kernel itself, so a file
under `/etc/apparmor.d/local/` does not reach it: those extend the `crun` and
`podman` profiles, and the denial is the container profile's. The rule
upstream proposes for the profile's template
([container-libs#919](https://github.com/podman-container-tools/container-libs/pull/919),
open as of 2026-10-29) can be added through the base abstraction, which the
generated profile includes:

1. Write the rule. Every profile that includes `abstractions/base` gets it,
   and in each it lets the profile signal only its own label stacked with
   another, so it allows nothing between two profiles:

   ```bash
   sudo mkdir -p /etc/apparmor.d/abstractions/base.d
   printf '%s\n' 'signal (send, receive) peer=@{profile_name}//&*,' | sudo tee /etc/apparmor.d/abstractions/base.d/orkstack-stacked-signals
   ```

2. Check that a profile that includes it still compiles. If it does not,
   remove the file: every profile that includes the base abstraction would
   fail to load, Podman's among them.

   ```bash
   printf 'include <tunables/global>\nprofile orkstack-check {\n  include <abstractions/base>\n}\n' | sudo apparmor_parser -QK
   ```

3. With no container of the engine running (stop the Orker first), unload the
   copy of the profile Podman loaded without the rule. Podman loads it again,
   with the rule, for its next container. A reboot does the same.

   ```bash
   sudo grep -o '^containers-default[^ ]*' /sys/kernel/security/apparmor/profiles |
     while read -r profile; do printf '%s' "$profile" | sudo tee /sys/kernel/security/apparmor/.remove >/dev/null; done
   ```

4. Start the Orker. Its boot probe checks that SIGTERM now reaches the
   workload.

Running Podman rootless avoids the denial altogether. Remove the file once a
containers-common whose profile carries the rule is installed. Neither
passing `--security-opt apparmor=unconfined` nor dropping `--init` is a fix:
the first removes the container's confinement, and without an init a shell
as PID 1 never hears SIGTERM at all. `podman.yml`'s rootful jobs show the
probe refusing the unfixed profile, then apply these steps and run every
suite on the fixed one.

`podman system reset` writes under `~/.config/containers` and
`~/.local/share/containers` even with storage configured elsewhere.
`podman.yml` runs the runtime-facing suites on Podman, rootless and rootful
([PROOFS.md](PROOFS.md), "§5").

### Orkers on Kubernetes

The Orker starts each task as a container on a Docker engine. On Kubernetes,
give each Orker pod an engine of its own, in a sidecar. Do not drive the
node's own container runtime: its containers would run behind the kubelet's
back, invisible to scheduling, accounting and eviction. Do not mount the
node's Docker socket either: that is root on the node, and outside the pod's
limits. [`deploy/kubernetes/`](../deploy/kubernetes/) holds the two supported
shapes as kustomize bases, and
[`scripts/kind-orker.sh`](../scripts/kind-orker.sh) proves both on a
throwaway kind cluster.

| Shape | Base | Privileged on the node | Needs |
|---|---|---|---|
| Engine in a user-namespaced pod | `orker-userns/` | nothing: the engine is root of the pod's user namespace, an unprivileged uid range on the node | user namespaces (`hostUsers: false`) and the `orkstack-engine` RuntimeClass, below |
| Engine in a privileged sidecar | `orker-privileged/` | the engine container. It is root on the node, and so is anything that escapes from a task's container to the engine | a namespace that admits privileged pods |

Prefer the first. Both need the `privileged` level of Pod Security Admission in
their namespace: the first gives the engine an unmasked `/proc` and no seccomp
or AppArmor confinement inside its user namespace, and the second is
privileged outright. The activity containers are the same in both: each task
runs under the Orker's own profile, with `no-new-privileges`, a seccomp filter,
no capabilities and a read-only root ([SECURITY_MODEL.md](SECURITY_MODEL.md),
"The mandatory profile").

Each base is used from an overlay of your own. The overlay names the release's
`orker` image by digest (the bases call it `orker`). It also creates the
settings the Orker reads in the same namespace: the `orkstack` ConfigMap
(`ORK_TEMPORAL_ADDRESS`, `ORK_ARTIFACT_BACKEND=s3`, `ORK_S3_ENDPOINT`,
`ORK_S3_BUCKET`, and the other settings of §1) and the `orkstack-s3` Secret
(`ORK_S3_ACCESS_KEY`, `ORK_S3_SECRET_KEY`, or no keys when a role signs: "The
object store's credentials"), and, when tasks read secrets, the
`orkstack-task-secrets` Secret (below). Each base's `kustomization.yaml`
shows the overlay.

**What a pod holds.**

- `engine` runs `docker:29.10.2-dind` by digest, the Docker release whose CLI the
  `orker` image carries. It is a native sidecar, an init container with
  `restartPolicy: Always`. It starts, and answers `docker info`, before the
  Orker boots. It stops only after the Orker has exited, so deleting a pod
  stops the Orker first. The Orker cancels each running task with that task's
  own grace (`SIGTERM`, then `SIGKILL`), and the engine is still there to
  deliver both signals.
- `orker` runs the release's `orker` image. Its `ORK_ORKER_ID` is
  `$(POD_NAME).$(POD_NAMESPACE)`, unique in the cluster and new for each pod.
- Three `emptyDir` volumes. `work` is the Orker's work root at
  `/var/lib/orkstack/work`. `engine-socket` holds the engine's API, a Unix
  socket and nothing else, and both containers' `DOCKER_HOST` points at it.
  `engine-data` is the engine's image cache and container layers at
  `/var/lib/docker`: a disposable cache, so a new pod pulls its images again.
- One Secret volume, `task-secrets`: the optional `orkstack-task-secrets`
  Secret, mounted read-only in the `orker` container alone, at
  `/etc/orkstack/task-secrets`. The pod starts without it.
- No service-account token. The pod sets
  `automountServiceAccountToken: false`: the Orker drives its engine over the
  shared socket, and neither container calls the Kubernetes API.

**A task's secrets come from `orkstack-task-secrets`.** The bases set the
Orker's secret floor ("Secrets on a shared pool", below) to
`ORK_ORKER_SECRET_ALLOW=file:/etc/orkstack/task-secrets/*`. A task may name a
key of that Secret as `file:/etc/orkstack/task-secrets/<key>`, and the Orker
resolves no other source. Every other source fails the task with
`SECRET_NOT_PERMITTED` before its image is pulled. That includes every
variable of the Orker's own environment, which holds its settings and the
`orkstack-s3` keys, and every other file of its container. Put the values
your tasks read in that Secret, one key each:

```bash
kubectl create secret generic orkstack-task-secrets --from-file=db-password=./db-password
```

Kubernetes updates a mounted Secret after its Secret changes, with a delay,
so a task that starts after the update reads the new value. A task names its
secret by that path:

```yaml
tasks:
  - id: migrate
    uses: ghcr.io/acme/migrate@sha256:<digest>
    secrets:
      - name: db-password
        source: file:/etc/orkstack/task-secrets/db-password
```

On a pool several namespaces share, every key of that Secret is open to each
of them unless a namespace's own list narrows it. Prefix the keys by
namespace, and give each namespace its own:
`orkctl namespace update payments --allow-secret 'file:/etc/orkstack/task-secrets/payments-*'`.

Name your other task-secret sources in the floor too: an overlay that admits
another directory or an `env:` prefix patches `ORK_ORKER_SECRET_ALLOW` on the
`orker` container, and mounts what that entry names. The base's own value
overrides one in the `orkstack` ConfigMap, because a container's `env` takes
precedence over its `envFrom`. The floor names the `file` scheme, so
`ORK_ORKER_SECRET_SCHEMES`, if you set it, must keep `file`, or the Orker
refuses to boot. A test holds both bases to this floor and checks that it
admits none of the Orker's own credentials
(`internal/dist/kubernetes_test.go`), and the cluster check below runs a task
through it on a live cluster.

**The work root is one path in both containers.** The engine bind-mounts each
task's workspace from the path the Orker gives it, so the `work` volume must be
mounted at the same path in `engine` and in `orker`. The Orker's boot check
catches a mismatch. With the engine's mount moved to `/srv/work`, the Orker
refuses to start and the pod never becomes ready:

```text
orker boot checks failed: WORKDIR_NOT_BINDABLE: path is not bind-mountable by the container runtime: probe bind of /var/lib/orkstack/work: docker exited 125: docker: Error response from daemon: invalid mount config for type "bind": bind source path does not exist: /var/lib/orkstack/work/ork-bindprobe-…
```

**`/dev/shm` is one volume in both containers.** Tasks' secrets are written
only to memory, under `/dev/shm/orkstack-secrets-<uid>` (`orker.secrets.dir`,
§1), and the engine binds them by that path, so both bases mount one
`emptyDir` of `medium: Memory` (`shm`, 64Mi) at `/dev/shm` in `engine` and in
`orker`. Without it the Orker refuses to start, as it does for the work root.

**Every task runs inside the pod's cgroup.** The engine's start-up puts the
daemon in `engine/` and each task's container under `docker/` of its own
container's cgroup, the parent the Orker's usage reading looks for. The pod's limits therefore bound all its tasks together,
and the kubelet accounts for what they use. The start-up does not use the
image's own `dind` wrapper. containerd gives a privileged container no cgroup
namespace, so that wrapper rearranges the node's root cgroup, and its daemon
puts each task in `/docker/<id>` at the node's root, outside the pod's limits
and the kubelet's accounting. That was measured on containerd 2.3.4. The
start-up also enables the cgroup controllers below the engine before the
daemon starts. Without them, the daemon warns about swap limits on every
`docker create --memory`, and today's Orker reads that warning as part of the
container's id and fails the task (`InfrastructureError`).

**Measured usage.** The Orker reads each task's CPU and memory from its
container's cgroup (`orker.usage_sample_interval`, §1). In a pod, the engine's
processes and cgroups are not the Orker's to see. The privileged base therefore
has its engine bind its tasks' cgroup parent, `docker/`, into the
`engine-cgroup` volume it shares with the Orker. The engine mounts that volume
with `mountPropagation: Bidirectional`, and the Orker mounts it read-only with
`HostToContainer`. The Orker reads each task's cgroup there by its id
(`orker.usage_engine_cgroup`, §1), each attempt records `CGROUP_V2`, and the
base pins `ORK_ORKER_USAGE_SOURCE=cgroup`, so a broken bind still shows
`CGROUP_NOT_VISIBLE` instead of silently falling back.

The engine makes the bind read-only before attaching it, because a later
remount would not reach the Orker's copy. Kubernetes does not finish deleting
a pod while a propagated mount remains, so the bind is unmounted:
- first, on TERM, before the daemon is stopped, which also covers a short
  grace period, since a sidecar always gets its TERM;
- when the daemon exits;
- by a restarted engine container, before it binds again. A daemon that
  crashes or is killed is restarted, and its tasks are measured again.

The start-up's shell holds `oom_score_adj` -1000, so a memory kill takes the
daemon or a task, never the shell that unmounts.

One case is left. If the engine container's own PID 1 is killed from outside,
by `SIGKILL` from the node or `crictl stop -t 0`, and the pod is deleted
before the kubelet restarts the container, the deletion waits. Unmount the
bind on the node to release it:

```bash
umount /var/lib/kubelet/pods/<pod uid>/volumes/kubernetes.io~empty-dir/engine-cgroup/docker
```

On kind, an engine stopped by its pod's deletion (a 1-second grace
included), a killed daemon, a killed PID 1 that was restarted, and a memory
kill each left no mount, and each pod was deleted within its grace. The check
below kills the daemon and requires its next task to be measured again.

The bind lets the Orker read its tasks' cgroup files, never write them: the
mount is read-only and the Orker holds no `CAP_SYS_ADMIN` to remount it. The
Orker can read every task container's counters and process ids. It can
already do more through the engine's socket, so the bind is hygiene, not a
boundary against a compromised Orker. Node root also sees the bind, under the
pod's volume.

The user-namespaced base uses neither a mount propagation nor a shared PID
namespace. It sets `ORK_ORKER_USAGE_SOURCE=engine`, and each attempt reads the
engine's own stats API through the CLI's `docker system dial-stdio`, the one
socket the Orker already drives; the attempt records `ENGINE_STATS`. No shared
PID namespace is needed, so the engine cannot read the Orker's credentials from
`/proc`, and nothing escapes a task into a second container. Engine stats has
no final reading after the container exits, so its peak is not exact and its
CPU is a lower bound; it still counts as measured, while its peaks stay out of
the memory-utilisation buckets. The route is proven at boot; the boot line says
whether engine stats is available, and a failed proof is retried on a bounded
back-off (30 s doubling to 10 min). Over `ssh://`, each read is one SSH
handshake, so set a longer `orker.usage_sample_interval` or `cgroup` there.

**Size the engine to the Orker's capacity.** Every task's container is inside
the engine container, so its limits cover them all. The bases declare the
Orker's capacity ([Declaring an Orker's capacity](#declaring-an-orkers-capacity)),
`ORK_ORKER_CAPACITY_CPU=4` and `ORK_ORKER_CAPACITY_MEMORY=8Gi`, and give the
engine that plus the daemon's own share: 5 cpu and 9Gi, with its requests
equal to its limits. A task's reservation is its limit, and the Orker admits
no task that would take its reservations above its capacity, so its tasks
together stay within the engine's limits whatever `ORK_ORKER_MAX_CONCURRENT`
allows. Change the capacity and the engine's resources together; a test
refuses a base whose engine does not cover its capacity, or whose capacity
does not hold one task at the per-task cap (`internal/dist/kubernetes_test.go`).
The bases' cap is 1 cpu and 2Gi (`ORK_ORKER_MAX_CPU`, `ORK_ORKER_MAX_MEMORY`),
and `orkctl orker list` shows each Orker's `CAPACITY` and `RESERVED`. Within
that, the Orker enforces each task's own limit as it does on a host. A submit
whose task asks for more than the cap of every Orker of its pool is refused
with `RESOURCES_UNSATISFIABLE`, before a run exists. A task that uses more
memory than it asked for is killed by the kernel in its own cgroup and fails
`CONTAINER_OOM_KILLED`, naming its limit; the rest of the pod carries on.
The `emptyDir` volumes have `sizeLimit`s and the engine an `ephemeral-storage`
limit. A pod that exceeds either is evicted, and its running tasks end as any
stopped Orker's do.

**The `orkstack-engine` RuntimeClass.** A pod with its own user namespace
gets a cgroup that belongs to a uid outside that namespace, so its engine
cannot create the cgroups that enforce each task's limits, and does not start.
containerd's `cgroup_writable` option gives the pod's root its own cgroup.
Declare a runtime handler with it on each node that runs these Orkers. In
containerd 2's own configuration (version 3):

```toml
[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.orkstack-engine]
  runtime_type = 'io.containerd.runc.v2'
  cgroup_writable = true
  [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.orkstack-engine.options]
    SystemdCgroup = true
```

In a version 2 file, which kind writes, the table is
`plugins."io.containerd.grpc.v1.cri".containerd.runtimes.orkstack-engine`
([`deploy/kubernetes/kind/kind.yaml`](../deploy/kubernetes/kind/kind.yaml)).
Restart containerd, then apply the base: it declares the RuntimeClass
`orkstack-engine` with that handler. The proof ran on Kubernetes 1.37,
containerd 2.3.4, cgroup v2 and Linux 7.2. The node there had no AppArmor; on
a node that enforces it, the default profile denies the engine's mounts, which
is why the base sets the engine's AppArmor profile to `Unconfined`.

**Networks.** `network: none` gives a task only its loopback interface.
`network: default` is the engine's bridge, which leaves through the pod's own
network namespace, so a task reaches what the pod reaches, cluster Services
included. Both were measured in both shapes. The bridge's default subnet is
`172.17.0.0/16`. Where the cluster routes that range, add `--bip` with a free
range to the engine's `dockerd` command.

**Registries.** The engine pulls every task's image itself. For a registry
with a private certificate authority, mount the authority's certificate in the
engine at `/etc/docker/certs.d/<host>:<port>/ca.crt`, as the proof does.

**Before deleting a pod**, cordon and drain its Orker, as for any Orker ("Removing an
Orker safely" below): `SIGTERM` cancels in-flight work. A task of a deleted pod
ends `ORKER_HEARTBEAT_TIMEOUT` unless its `retry:` runs it again on another
Orker.

**Not supported, and why.**

- Docker's rootless engine (`docker:dind-rootless`). It has no systemd, and a
  rootless daemon needs systemd for cgroups. It accepts `--memory`, `--cpus` and
  `--pids-limit` and applies none of them: under `--memory 64m` a container
  reads `memory.max` as `max`. Today's Orker cannot tell, so every task would
  run without its limits.
- The node's own container runtime, or its Docker socket, for the reasons
  above.
- Sysbox, which installs onto the nodes, was not measured: kind's nodes are
  containers. Podman in the Orker container is not released yet.

**Check your cluster before you trust it.** Run
[`scripts/k8s-orker-check.sh`](../scripts/k8s-orker-check.sh) against your
own cluster first, from a clone of the release you deploy:

```bash
scripts/k8s-orker-check.sh --context prod-eu \
  --server https://orkstack.internal.example \
  --orker-image ghcr.io/orkstack/orker:X.Y.Z@sha256:<the release's orker digest> \
  --settings-from orkstack
```

It needs `kubectl`, `jq` and Go (for `orkctl`), an `ork` engine at `--server`
whose catalog resolves the `shell` and `file` activities, and the `orkstack`
ConfigMap and `orkstack-s3` Secret your Orkers read, in the namespace
`--settings-from` names. It refuses, with exit `77` and the reason, a missing
prerequisite:

- Kubernetes before 1.33, or no `orkstack-engine` RuntimeClass, for the
  user-namespaced shape (`--shapes privileged` checks the fallback alone);
- the settings, or an engine that does not answer;
- Temporal, the object store or `--registry-host`, unreachable from a pod;
- a user-namespaced pod in that RuntimeClass that cannot make cgroups of its
  own, which means its handler lacks `cgroup_writable`;
- Pod Security, or any admission policy, refusing either shape. The check
  asks the API server with a dry-run of the shape's pod.

Then it deploys each base as it ships into a namespace of its own
(`orkstack-check` unless `--namespace` names another). It changes only what
[`deploy/kubernetes/check/common`](../deploy/kubernetes/check/common/)
changes: one replica in the pool `k8s_check`, the per-task cap its limits run
measures, and a smaller pod with a capacity to match. For each shape it
checks:

- a run that passes artifacts between tasks;
- tasks with no network, and one on the default network, which must reach
  the Kubernetes API's own Service;
- each task's limits and security profile;
- that each task's cgroup is under the engine container's, and, for the
  privileged shape, that the engine's is under its pod's;
- that the engine's root is a user-namespace range, or the node's root for
  the fallback;
- that the Orker reports the capacity its pod declares;
- that a task reads a key of `orkstack-task-secrets`, which the bases' floor
  lists, and that the floor refuses what it does not list: the Orker's own
  `ORK_S3_SECRET_KEY`, and `POD_NAME`, a variable of the Orker's
  environment. The key's value is the check's own, random, and appears in no
  log or record;
- that a task's CPU and memory are measured from its cgroup (`CGROUP_V2`,
  above zero) under the privileged shape, again after the engine's daemon is
  killed and its container restarted, and that the user-namespaced shape
  measures through the engine (`ENGINE_STATS`, above zero);
- a cancel; a task above the per-task cap, refused at submit by the cap the
  Orker reported, with no run left behind; a task at the cap, with the cap as
  its limit; an out-of-memory task (`CONTAINER_OOM_KILLED`); and a pod
  deletion;
- drain-first: with a 3-minute stop grace, a pod deleted while a task runs
  lets the task finish and the run succeed on its one attempt, and the pod is
  gone once its Orker is idle; a pod deleted at once (`--grace-period=0`)
  interrupts its task, handed back or lost, and the task, with no `retry:`,
  runs again on the replacement pod without spending an attempt; only one
  the engine container's daemon stops before the Orker sees its signal ends,
  explicitly, `CONTAINER_STOPPED_BY_RUNTIME`;
- interruptions: two tasks with no `retry:` whose pod is deleted mid-run are
  handed back, run again on the replacement pod, and are then cancelled.

Then it checks that the Orker refuses a mismatched work root, and that the
user-namespaced engine does not start without its RuntimeClass. It deletes its
namespace at the end (`KEEP=1` leaves it), the `orkstack-task-secrets` Secret
it makes there with it, and creates nothing cluster-wide: the RuntimeClass
must exist already. In OrkStack it leaves seven Orkflows (`k8s_orker_proof`,
`k8s_orker_secrets`, `k8s_orker_cancel`, `k8s_orker_limits`,
`k8s_orker_too_big`, `k8s_orker_usage`, `k8s_orker_drain`) in
`--ork-namespace` (`default` unless named) and their runs, kept by that
namespace's retention. Its Orkers serve only the pool `k8s_check`, which that
namespace must allow, so they take no other run's tasks. Exit `0` means every
check held. Exit `1` names the check that failed, and the namespace's state
then is in its evidence (`.data/k8s-orker-check/<stamp>/`, or `--out`).

**On kind, in CI.** [`scripts/kind-orker.sh`](../scripts/kind-orker.sh) makes
a throwaway kind cluster that meets those prerequisites
([`deploy/kubernetes/kind/`](../deploy/kubernetes/kind/)): the containerd
handler on its nodes, the RuntimeClass, Temporal, SeaweedFS, a registry
served over TLS, and one `ork`, with `ork`, `orker` and two activities built
from the tree. Its API server signs service-account tokens as an issuer of
its own. It runs the check against that cluster with both shapes. It then
boots an attested Orker, whose engine credential is a projected token the
kubelet rotates, against an engine in `observe` mode with an attesting entry
for that issuer, and holds its checks accepted past the first token's life,
while an Orker given a token for another audience refuses to boot ("Attested
Orkers"). Then it measures that the rootless engine drops a container's
limits, and deletes the
cluster (`KEEP=1` leaves it). It needs Docker, Go, curl, openssl and jq, and
installs nothing system-wide. kind and kubectl are their release binaries,
checked against pinned SHA-256s, and crane comes from an image pinned by
digest. Its log and evidence go under `.data/kind-orker/<stamp>/`, with the
cluster's state when a step fails. CI runs it as `kind-orker.yml` on a change
to what the bases run, every day, and by dispatch
([PROOFS.md](PROOFS.md) §5). It is not a required check and is part of no
proof tier.

### Orkers on ECS (EC2): not proven on ECS

OrkStack ships no ECS deployment shape and no AWS lane; this shape is not
proven on ECS. It follows the same rules as the Kubernetes bases and is proven
only locally by the nested-daemon test
(`TestIntegration_Usage_EngineStatsWhenTheEngineIsNested`) and the
user-namespaced Kubernetes check (`scripts/k8s-orker-check.sh`).

The shape is one ECS task on **EC2** (Fargate refuses privileged containers)
with an Orker container and a Docker-in-Docker sidecar. They share only the
Docker socket volume and the work-root volume, and the Orker measures each
task through the engine's own stats API:

- The sidecar must be `privileged`, because it runs the Docker daemon and every
  task's containers. A task that escapes to that engine is root on the EC2
  instance: it can reach the instance's other tasks, the ECS agent's
  credentials and the instance role. This is no boundary over the instance.
- Set `ORK_ORKER_METADATA_PROBE=refuse` on the Orker so its boot probe refuses
  to start tasks that can reach an instance-metadata endpoint, and require
  IMDSv2 with a hop limit of 1 on the instance
  (`aws ec2 modify-instance-metadata-options --instance-id <id> --http-tokens required --http-put-response-hop-limit 1`).
- Drop `169.254.0.0/16` (the instance metadata service and the ECS endpoints
  `169.254.170.2` and `169.254.170.23`) in the **sidecar daemon's own**
  `DOCKER-USER` chain, for example from its entrypoint. Under `awsvpc` the
  task's bridge lives in the sidecar's network namespace on the task ENI, so
  the instance's `DOCKER-USER` chain never sees that traffic. The metadata probe
  on `refuse` is what proves the rule took effect.
- Point `DOCKER_HOST` at the shared socket, put `ORK_ORKER_WORKDIR` on the
  volume the sidecar mounts at the same path, and set
  `ORK_ORKER_USAGE_SOURCE=engine` so a failed boot proof refuses the boot
  rather than reading nothing. Do not share the task's PID namespace; the
  sidecar is privileged, the Orker is not.

Mounting the EC2 instance's own Docker socket instead is root-equivalent to the
instance and is not recommended; that shape gives no exact cgroup readings.
See [Keeping tasks away from the host's identity](#keeping-tasks-away-from-the-hosts-identity)
for why the metadata probe and the drop rule are required.

### The admin surface: what a deployment is made of, and who is serving it

Every operational read is available from the CLI, over Connect and in the
UI's Admin pages. All but two are answered from the cluster or the bucket, so
**any replica answers them and they all answer the same** (`AGENTS.md` §7).
System information and the activity catalog deliberately describe the replica
that answered.

| read | CLI | where the answer comes from |
|---|---|---|
| system information | `orkctl admin info` | **this replica's own build and configuration** |
| activity catalog | `orkctl activity list` | **this replica's own configuration** (`ORK_ACTIVITY_CATALOG`), resolved to pinned digests when the Orkflow is created |
| maximum run retention | `orkctl admin retention get \| set` | `metadata/settings/retention-policy.json`; writable |
| image policy | `orkctl admin image-policy get \| set` | `metadata/settings/image-policy.json`; writable |
| namespaces | `orkctl namespace list [-F F…] \| get \| create \| update \| delete` | the registry in the bucket, including each namespace's retention, admission, budget and policies; Admin → Namespaces pages and filters it, and a page filtered by name alone reads only the documents on screen |
| pool health | `orkctl pool list -n <ns>` | the cluster's poller information, plus the Orkers themselves |
| Orker inventory | `orkctl orker list \| get \| cordon \| uncordon \| drain` | the cluster's poller information, plus each Orker itself; nothing stores an Orker |
| releases | `orkctl release status \| ramp \| promote \| rollback \| wait` | the cluster's routing, drain verdict and run index, plus the Orker inventory; writable (ramp, promote, rollback). Needs the worker-deployment permissions (§4, "Underneath") |
| audit trail | `orkctl admin audit` | `metadata/audit/` |
| webhook deliveries | `orkctl webhook deliveries \| delivery \| redeliver` | `metadata/deliveries/` |
| usage | `orkctl stats usage` | the run archive and attempt records (`docs/STATS.md` §8) |

`orkctl admin info` describes **the replica that answered**, and it says so in
its own output. Behind a load balancer that is whichever replica took the
request:

```
engine:       a1b2c3d
go:           go1.27.1
deployment:   orkstack
versioning:   off
artifacts:    s3://orkstack-artifacts (s3)
temporal:     localhost:7233
server time:  2026-01-02T03:04:05Z
```

Every line except `server time` is configuration- or build-derived — read from
the process, never measured. That is the point of it: replicas of one release
answer identically by construction, so a field that DIFFERS between two
addresses is information. Mid-rollout the field that differs is the build id,
which is why `versioning:` prints the state rather than the raw value:
`off` when no `ORK_BUILD_ID` is set (the documented off switch, §1), and
`on (build <id>)` when one is. `engine:` is stamped at build time by the
Makefile's `-ldflags`; a plain `go build ./cmd/ork` reports `dev`.

Deliberately **not** in it: whether the cluster is reachable. Pool health is
that read — it cannot answer at all without the cluster — and a connectivity
flag would be stale the moment it was sent, while looking like a measurement.
Deliberately not in it either: any credential. The artifact line names the
bucket or directory, never the key that opens it.

`orkctl pool list` is the health read, and it distinguishes two states a
single number cannot:

```
NAME     ORKERS                 DEFAULT  LAST SEEN
cold     0 (no live orkers)     -        -
gpu      1                      yes      2026-01-02T03:04:05Z
remote   unknown (unreachable)  -        -

A task naming no pool runs on gpu.

1 pool could not be reached, so its Orkers are unknown rather than zero:
  remote: could not check pool "remote" for live Orkers: asking the cluster failed (context deadline exceeded); retry the request
```

Three states, and the column keeps them apart because they need three different
actions:

| ORKERS | what it says | what to do |
|---|---|---|
| `1`, `2`, … | that many Orkers are polling for this pool's work right now | nothing |
| `0 (no live orkers)` | **measured**: nobody is serving this pool, and a task sent there waits | start an Orker with `ORK_ORKER_POOL=<pool>` |
| `unknown (unreachable)` | **not measured**: the cluster did not answer for this pool | ask again; the pool may be perfectly healthy |

A pool with no Orkers is **listed**, because "nobody is serving this" is the
answer the question was asked for. A pool that could not be asked about is
listed too, and never as a zero: reporting "not measured" as "measured zero"
sends an operator to scale a pool that may need nothing.

**Pool health answers as much as it can.** A source that cannot be reached
costs the answer the part that source held, is logged with the pool or the
store it lost, and costs nothing else. The partial-source rules are:

| what is lost | what the answer loses | where it is recorded |
|---|---|---|
| the cluster, for one pool | that pool's count and `LAST SEEN` | `Pool.unavailable_reason` on the wire, printed under the table, and a warning log |
| the orkflow store, for one namespace | the pools only that namespace's stored definitions name | the log |
| the namespace registry | every non-default pool | the log |

That rule is not a preference: an operator opens pool health when something is
already wrong, and an `Unavailable` there hides every pool that IS healthy in
order to report one that is not.

The one refusal left is the one that leaves nothing to report: `orkctl pool
list` on a namespace that cannot be resolved or whose default pool this
deployment cannot route (under which no task of it could run at all).

What that costs, stated so nobody has to discover it:

- **There is no per-pool inventory of what a pool can run.** An activity is an
  OCI image, and which images a deployment can run is engine configuration
  (`orkctl activity list`), not something an Orker reports. The count and
  `LAST SEEN` come from the pool's channel and from the Orker inventory: the
  larger of the channel's live pollers and the pool's uncordoned Orkers that
  answer on their own channels, so a pool whose every Orker is busy, and so
  polls nothing on its channel, still reports them. An Orker waiting out a store
  outage alone counts as uncordoned here ("When object storage goes away").
- **`LAST SEEN` never dates a dead pool.** Temporal remembers a poller for
  minutes after its worker died, so a record older than the freshness window is
  dropped before anything is counted or timestamped. A pool whose Orkers have
  all gone quiet shows `-`, not the moment the last one was heard. The column
  says how fresh the number beside it is, and nothing else.

The pool scope of that read is the durable state the replica can read: the
deployment's default route, namespace allow-lists, and pools named by any
stored orkflow version. A pool that no namespace or stored version names cannot
be inferred from this API. The pools a namespace's stored versions name are
remembered by each replica for 30 seconds, because collecting them reads every
stored orkflow's version catalog: a create or delete through a replica is seen
by that replica at once, and a pool named only by an orkflow created through
ANOTHER replica appears in this replica's pool list (and its stats scope) within
30 seconds. A namespace whose catalog could not be read is asked again on the
next call, never remembered. Temporal's task-queue description call requires a
queue name; it has no read that lists every task queue, and those names stay
below this user-facing pool surface.

The whole surface, answered by a second replica that started nothing — no
namespace registered, no orkflow applied, no run — is proven live in
`TestIntegration_AReplicaThatStartedNothingAnswersTheAdminSurface`
(`cmd/orkctl/admin_surface_integration_test.go`).

### Removing an Orker safely: cordon and drain

A pin never moves (`AGENTS.md` §5): stopping a pin host fails every run whose
pin it holds with `PIN_HOST_LOST`, and restarting it loses the pin just the
same. `orkctl orker` is the supported way to take one host out of service
without inflicting that:

```bash
orkctl orker list -F pool=build
orkctl orker cordon orker-7f3a --reason "CVE-2026-1234 runtime patch"
orkctl orker drain  orker-7f3a --timeout 4h -w
```

```text
$ orkctl orker drain orker-7f3a --timeout 4h -w
cordoned orker-7f3a: "orkctl orker drain"
waiting for 2 tasks and 1 pin to finish…
  09:15:40  2 tasks, 1 pin     pin "build" of run ork-01m6qt8v…  expires in 2h11m
  10:02:18  0 tasks, 1 pin     pin "build" of run ork-01m6qt8v…  expires in 1h24m
  11:26:51  0 tasks, 0 pins
orker-7f3a is drained; it is safe to stop this process.
```

Stop the process when `drain` exits `0`: the Orker runs no task, holds no open
pin and hosts no event-source instance, since the cordon moves each instance to
another source host of its pool where one has room. Exit `4` means `--timeout`
passed with work still on the host, printed; stopping the process then fails the
open pins' runs with `PIN_HOST_LOST`, and moves the instances still on it, as the
output says. A cordon or drain of a source host whose instances would have no
room on its pool's other fit source hosts, less the instances already waiting
for a host there, is refused unless `--force`, naming the sources that would
wait and each one's delivery class: an at-most-once source loses what is
published meanwhile. The check reads slots, not the hosts' cpu and memory, so
a refusal is certain and an acceptance is not a promise. Exit `1` means the Orker
stopped answering, or was uncordoned or restarted — a cordon is a flag in the
Orker **process** and nowhere else, so a restarted Orker comes back ready.

What a cordon does, precisely:

- **New tasks.** The Orker's activity slot supplier stops reserving slots, so
  its pool pollers stop polling. A poller already inside a long poll when the
  cordon lands may still be handed one task; with the SDK's two activity
  pollers, at most two tasks can land on an Orker after `CordonOrker`
  returned, each within about a minute. They are ordinary in-flight tasks:
  `running_tasks` counts them and drain waits for them.
- **New pins.** The SDK's session creation activity is refused with a
  retryable `ORKER_CORDONED`, and the SDK retries the creation on another
  host. When **every** pin host of the pool is cordoned, the refusal turns
  non-retryable after 45 attempts — about five minutes — and the triggering
  task fails `PIN_UNAVAILABLE`, its message naming the cordon and its reason.
  That bound is the Orker's own, so it does not follow
  `engine.pin_creation_timeout`: a pool whose pin hosts are all cordoned fails
  a pin after about five minutes whatever that is set to.
- **Everything in flight** is untouched: running containers finish, and open
  pins keep executing their remaining members, their release, and their
  completion on this host. The one thing that is not left alone is an
  instance of an event source, which never ends by itself: an operator's
  cordon moves it to another source host ("Source hosts", below).
- **The pool probe.** A cordoned Orker stops polling its pool's channel but
  still answers on its own control channel, where submit's probes and the
  inventory read it as an Orker that takes no new task. So a pool whose every
  Orker is cordoned reports its poller-derived count for the freshness window
  and zero after it, and a cordoned Orker never keeps a pool live or speaks for
  what it can run.

An Orker also cordons itself, with these same effects on tasks and pins, while
object storage does not answer it. That cordon does keep its pool live ("When
object storage goes away", below).

An Orker cordons itself for a third cause, "credential refused", when the
engine refuses its credential at its pool. At each periodic check the Orker
reads the engine's answer to `GetSignin`. Three refused checks in a row cordon
it, and three good checks in a row lift the cordon. A refusal is an
`unauthenticated` answer to the credential, or an answer that refuses the
Orker's pool, or every pool (a disabled principal, or an attested credential
that `ORKER_NOT_ATTESTED` refuses). An outage counts for nothing, and neither
does an answer that says the engine's access document is unavailable. Unlike
the store cordon, this one does not keep its pool live, so a pool whose every
Orker is refused takes no new run ([TROUBLESHOOTING.md](./TROUBLESHOOTING.md),
"A pool's Orkers are cordoned `credential refused`"). A run already accepted
waits `PENDING`. `orkctl orker list` and `orkctl orker get` show `cordoned
(credential refused)` with the engine's reason. `orkctl orker uncordon` does
not lift it: the Orker takes work again by itself once the engine accepts its
credential.

`SIGTERM` (or `SIGINT`) stops the Orker **drain-first**, in two phases.

**At the first signal (t0)** the Orker sets a cordon of its own, `stopping`, so
it asks for no new task and opens no new pin, and it lets what runs carry on:

- running tasks, and pins it opened before the signal, finish on it for up to
  its stop grace, `orker.stop.grace` (`ORK_ORKER_STOP_GRACE`, `24h` by default,
  `0s` to `744h`: 31 days, written in hours). Heartbeats, completions and the
  task's own `timeout:` carry on unchanged;
- a task that an open poll still delivers in the first minute or so after the
  signal (at most two, as for any cordon) runs on it, in flight, like the tasks
  it already ran. Handing it back would spend one of the task's own attempts,
  and fail a task with no `retry:`, for no gain: running it costs one task's
  share of the grace. Once the grace has ended, a task that still reaches the
  Orker starts nothing and is handed back, `ORKER_STOPPED`;
- a pin asked of it is refused retryably, so the SDK opens it on another pin
  host that takes work. Its creation is refused finally, failing the triggering
  task `PIN_UNAVAILABLE` "the pin host is stopping", once five minutes have
  passed since the creation was scheduled, once the grace has ended (counting
  at least 15 seconds), or after 45 refusals, whichever comes first;
- every running unpinned task sends one heartbeat at once carrying the instant
  of the stop, which every later heartbeat carries too, so a loss after it
  reads as one with a stop behind it;
- `orkctl orker list` and `get`, and Admin → Pools, show it **stopping**,
  apart from an operator's cordon, with when its stop began and when its grace
  ends (`OrkerStopping.since`, `grace_ends_at`; a second signal ends the grace
  sooner and leaves that time as it was). A stopping Orker keeps its pool live until it exits: a run
  sent to its pool is accepted and waits, as for a store outage.

An Orker with nothing running and no open pin exits at once, so scaling in an
idle Orker costs nothing. Before any stop exits, the Orker waits, for at most
15 s, until the cluster has taken the result of every task that finished on it,
so a task that ended just before the exit never runs again for want of its
report. A second signal ends the grace early, and a third exits at
once; platforms that send one `SIGTERM` need the signals sent by hand (`kubectl exec <pod> -- kill -TERM 1`,
`docker kill --signal TERM <container>`, `systemctl kill -s TERM <unit>`).

**At the grace's end (t1)**, or at the second signal, the Orker stops what
remains, before it exits:

- an attempt with a result of its own finishes and reports it as usual: one
  adopting a commit or writing a memo hit's commit, and one whose container
  ended by itself, whatever its exit;
- every other unpinned attempt is handed back. Its container gets the
  cancellation sequence — `SIGTERM`, then `SIGKILL` once the task's
  `cancellation_grace_period_seconds` (30 by default) has passed — while the
  attempt keeps heartbeating, and nothing it left is committed. The Orker then
  reports the attempt `ORKER_STOPPED` itself, so the task runs again at once,
  not after a heartbeat timeout, and without spending its own attempts while
  its run's hand-back budget lasts (`engine.interruptions.handed_back`, below);
  past it, under its `retry:` policy, and a task with no `retry:` then fails
  `ORKER_STOPPED`. Its record says `FAILED` with
  `ORKER_STOPPED` (`orkctl run attempts`), and its log keeps every line the
  workload printed, the ones after `SIGTERM` included (`orkctl run logs`). A
  report the cluster never takes within 10 minutes is recorded
  `REPORT_UNDELIVERED`, and the task then ends `ORKER_HEARTBEAT_TIMEOUT`, or
  runs again, as for an Orker that died;
- a pin it hosts fails `PIN_HOST_LOST`: a member still running is ended when
  the Orker stops its workers, and one not yet started is refused.

Before it stops polling, the Orker waits, at most 15 seconds, for the cluster
to take the result of every attempt that already finished: the result is sent
after its attempt returns, and stopping the worker mid-send would report a task
that succeeded as failed. A result still unsent after that is never reported as
a failure: the cluster times the attempt out, and an unpinned task within its
run's interruption budget runs again and adopts the result the attempt
committed; a pinned member fails `PIN_HOST_LOST`, and a task past its budget
spends its own attempts, as for an Orker that died. The Orker does not wait for
the hand-backs to report: a poll left open would deliver the retry of a task
it just handed back to this same Orker, only to be handed back again before it
starts. Each handed-back attempt reports itself
after that. With a grace longer than about a minute, no poll is open by then
anyway. With a shorter one, a task the cluster hands a poll at the very instant
the worker stops is never delivered: it ends on its heartbeat timeout and runs
again under its `retry:` policy, as for an Orker that died.

A hand-back now happens only to work that outlives the grace, so it is rarer,
and each one may discard up to the grace's worth of compute: size the grace to
the work. A pin host whose runs pause holds its paused pins for the whole
grace, and they fail `PIN_HOST_LOST` at its end, which the run meets when it
resumes; drain a pin host (`orkctl orker drain`) before stopping it, or give
it a shorter grace.

On a versioned fleet (`ORK_BUILD_ID` set) a handed-back task runs again only
on an Orker of its run's own release that serves its pool, and waits, still
`PENDING`, until one takes work: the cluster sends a run's task to the run's
own release on every pool that release has served, whether or not any of its
Orkers polls now (§3, "Rolling a release forward", step 5). Nothing is lost
while it waits.

#### Interruption budgets

An interrupted attempt — handed back by a stopping Orker, returned before it
started, or lost with its Orker — runs again without spending the task's own
attempts, within budgets each run pins when it is submitted
(`engine.interruptions.*`, §1). A lost attempt runs again only after its
cancellation grace plus the heartbeat timeout, so its container cannot still
be running beside the next one. A task still waiting to run again when its
run fails is not run again, and fails with its interruption's reason.

- Losses are counted per run as lost-Orker events: losses of one Orker within
  that wait are one event. Events never decay within a run, so a long run on
  a spot-heavy pool can spend its `engine.interruptions.lost_run_cap` and then
  spend own attempts on each further loss.
- A loss whose attempt never reported its Orker (lost before its first
  heartbeat) counts as an event of its own, so a burst of them spends the cap
  faster than one Orker's losses do.
- A never-started fault (object storage refusing the attempt's record, a
  drifted profile, a profile contract the Orker does not serve or defines
  differently, a runtime that could not say whether the container started) runs again at once the first time and then waits, at least 45 s
  (the store-outage cordon's detection time at the Orker's defaults) and
  doubling up to 60 s, so a one-attempt task outlives a store blip until the
  cordon trips. `RUNTIME_STATE_UNKNOWN` means a container's start failed and
  its runtime could not then say whether it started. The Orker stops and
  removes the container, holding its resources until the removal succeeds,
  but the container may have run: the re-run can repeat an external side
  effect, so a task with one keys it on `idempotencyKey`. If the stop also
  fails on that daemon, the container may still be running while the task
  runs again, at most for the fault's budget of five. It spends that budget
  even when the Orker was stopping, because a hand-back would claim to know
  whether the container ran.

#### The Orker's load, as metrics

With metrics on, every Orker exports what `orkctl orker list` shows of its
load, read when the meter collects. Each series carries `ork.orker_id` and
`ork.pool`; sum them by pool (`sum by (ork_pool)`) for a pool's figure:

| Metric | Labels | What it reads |
|---|---|---|
| `ork.orker.running_tasks` | `ork.orker_id`, `ork.pool` | the tasks it runs now, `TASKS` in `orkctl orker list` |
| `ork.orker.open_pins` | `ork.orker_id`, `ork.pool` | the pins it holds open, `PINS` in `orkctl orker list` |
| `ork.orker.max_concurrent` | `ork.orker_id`, `ork.pool` | how many tasks it runs at once (`orker.max_concurrent`) |
| `ork.orker.cordoned` | `ork.orker_id`, `ork.pool`, `ork.cordon.cause` | 1 while that cause of a cordon holds, else 0: one series each for `operator`, `store_outage` and `stopping` |
| `ork.orker.present` | `ork.orker_id`, `ork.pool` | 1 while it exports: `sum by (ork_pool)` counts a pool's Orkers |
| `ork.orker.task_log.export_enabled` | `ork.orker_id`, `ork.pool` | 1 when it exports task logs unless a namespace says otherwise (`ORK_ORKER_TASK_LOG_EXPORT`), else 0 |

In Prometheus they are `ork_orker_running_tasks`, `ork_orker_open_pins`,
`ork_orker_max_concurrent` and `ork_orker_cordoned{ork_cordon_cause=...}`. A
stopping Orker reads `stopping` 1 until it exits. Scraped from `/metrics`, its
series then go stale and disappear, so alert on a missing series with
`absent()`, never by reading it as 0. Pushed over OTLP, the backend may keep
the last value, `stopping` 1 included, until it expires the series.

#### A pool's backlog, as metrics

With the default sink exporting metrics, every engine replica reads each
measured pool from the cluster every `engine.pool_metrics.interval` (15 s by
default): the default pool, and each pool `engine.pool_metrics.pools` names.
Each series carries `ork.pool` and nothing else, except the breakdown by
release, which adds `ork.release`; the pool's channel is never exported.

| Metric | Prometheus | What it reads |
|---|---|---|
| `ork.pool.backlog.tasks` | `ork_pool_backlog_tasks` | the cluster's approximate count of the pool's tasks waiting for an Orker |
| `ork.pool.backlog.age` | `ork_pool_backlog_age_seconds` | how long the oldest of them has waited |
| `ork.pool.tasks.add_rate` | `ork_pool_tasks_add_rate_per_second` | tasks the pool received per second, the cluster's own recent rate (about 30 s) |
| `ork.pool.tasks.dispatch_rate` | `ork_pool_tasks_dispatch_rate_per_second` | tasks handed to its Orkers per second, likewise |
| `ork.pool.pollers` | `ork_pool_pollers` | the Orkers that asked the pool for work within the last 90 seconds, one per process |
| `ork.pool.release.backlog.tasks` | `ork_pool_release_backlog_tasks` | with versioning on, the pool's waiting tasks by release (`ork.release`, a build id): each current, ramping or draining release's own count, and `unversioned`, what the total holds beyond them. The two are read moments apart, so `unversioned` is clamped at 0 and the releases may not sum to the total exactly |
| `ork.pool.release.backlog.age` | `ork_pool_release_backlog_age_seconds` | how long each release's oldest waiting task has waited; none for `unversioned`, whose age is not measured |

- **Aggregate with `max by (ork_pool)`**, never `sum`: every replica reads the
  same pool. The Orker's own gauges above are summed by pool.
- **Absent is never 0.** A pool is reported from its last good read, and
  dropped once that read is three intervals old, so alert on a missing
  series with `absent()`, never `or vector(0)`. `ork.census.last_success`
  and `ork.census.failed` with `ork.census="pool_backlog"` show the reads.
- **Pollers are not the pool's Orkers.** A saturated, cordoned or stopping
  Orker asks for no work, so `ork_pool_pollers` 0 beside a backlog is a
  signal to add Orkers. `sum by (ork_pool) (ork_orker_present)` counts them.
- **What waits inside a run is not in the backlog:** tasks its in-flight cap
  or history hold keeps back, the wait after a lost Orker or a hand-back,
  retry back-off, and members of an open pin.
- **The backlog counts every release's tasks.** On a versioned fleet, a run
  keeps its release, and its tasks wait for that release's Orkers. A backlog
  with pollers present that grows, or whose oldest task never clears
  (`min_over_time(ork_pool_backlog_age_seconds[30m]) > 900`), may be a
  stranded release rather than demand: `orkctl release status` names it
  (the autoscaling paragraph under "Stop timeouts"), and
  `ork_pool_release_backlog_tasks` shows which release's tasks wait. A
  breakdown that cannot be read leaves the total reported and its release
  series absent for that pass, and counts in `ork.census.failed`.

#### Stop timeouts

A process manager kills an Orker some time after its first signal. Killed
before the grace and what follows it have passed, its running tasks are
**lost**, not handed back: the cluster times them out once their heartbeats
stop, and they run again under their policy, as for an Orker that died. So the
stop timeout must be at least the grace plus the stop's tail: the longest task
cancellation grace (30 s by default), a hand-back's report (at most 10
minutes), the longest poll the cluster holds open (75 s), the wait for the
cluster to take the results of tasks that finished (at most 15 s) and 10 s.
With the
24h default that is **24h15m (87,300 s)**, which the shipped bases set.

The 75 s is the cluster holding the Orker's open polls after it asks to stop.
A Temporal cluster whose namespace-level dynamic config
`frontend.enableCancelWorkerPollsOnShutdown` is `true` cancels those polls
when the worker shuts down, and that part of the tail then takes no time. It
is off in the Temporal 1.32 the development stack runs, and its default
differs between Temporal releases, so check your cluster's. It is a setting of
your Temporal cluster: OrkStack cannot tell whether it is on, so the tail
above keeps the 75 s either way.

| Platform | Setting | Shipped or documented figure | What can cut it short |
|---|---|---|---|
| Kubernetes | `terminationGracePeriodSeconds` | 87300 in the bases | Cluster Autoscaler scale-down (`--max-graceful-termination-sec`, 600 s by default), kubelet graceful node shutdown (`shutdownGracePeriod`), Karpenter's NodePool `terminationGracePeriod`, spot or preemptible notice (about 2 minutes on AWS, 30 s on Google Cloud) |
| systemd | `TimeoutStopSec=24h15min`, `KillMode=mixed` | the unit you write | systemd's default `TimeoutStopSec` (90 s) |
| Docker, Compose | `docker stop -t 87300`; `stop_grace_period: 24h15m` | the quickstart and `make up` run their Orker with `ORK_ORKER_STOP_GRACE=60s` and a 15-minute stop timeout | Docker's default 10 s |
| ECS | the container's `stopTimeout` | on Fargate set `ORK_ORKER_STOP_GRACE=0s`; on EC2 a `stopTimeout` of the grace plus the tail | Fargate (and Fargate Spot): at most 120 s, 30 s by default; EC2: the task definition's `stopTimeout`, else the agent's `ECS_CONTAINER_STOP_TIMEOUT`, 30 s by default |
| Nomad | `kill_timeout` | 24h15m | the client's `max_kill_timeout` (30 s by default) |

On a platform whose stop timeout cannot reach the grace plus the tail, lower
the grace to fit, or accept that what runs past it is lost. A grace that fits
gives a clean hand-back; one that does not gives a loss. On Kubernetes, raise
`--max-graceful-termination-sec`, Karpenter's `terminationGracePeriod` and your
node-upgrade drain timeout to the grace, or set a grace that fits them; give
spot capacity a grace that fits its notice.

The Orker reads its stop timeout where it can without new credentials, and
only warns, at boot and again when a stop begins: under systemd it finds its
unit from `/proc/self/cgroup` and warns when `TimeoutStopSec` is below the
grace plus the tail or `KillMode` is not `mixed`; on ECS
(`ECS_CONTAINER_METADATA_URI_V4` set), where the timeout cannot be read, it
warns when the grace is above Fargate's 120 s cap. Every stop also logs when
its grace ends and the stop timeout it needs. A short timeout never changes
what the Orker does.

**Autoscaling.** A stopping Orker is never capacity. An autoscaler scales a
pool from `max by (ork_pool) (ork_pool_backlog_tasks)` and
`ork_pool_backlog_age_seconds`, and must also act when the oldest task's age
never clears even with a flat count
(`min_over_time(ork_pool_backlog_age_seconds[30m]) > 900`). On a versioned
fleet, autoscale only the current release's Orkers: never let an autoscaler or
a rolling update stop the last Orkers of an older release on a pool before
`orkctl release wait` exits 0 (§3 step 5). Scale-in picks its victim: a busy
Orker may sit stopping for its grace. The platform's own levers choose
better (Kubernetes `controller.kubernetes.io/pod-deletion-cost` from
`ork_orker_running_tasks`, ECS task scale-in protection); OrkStack sets none.

Every container-runtime CLI the Orker starts runs in a process group of its
own, so a signal sent to the Orker's whole process group — a terminal's
Ctrl-C, `make down`, a process manager that signals the group — reaches the
Orker alone and never a task's container. That holds under Docker and under
rootless and rootful Podman alike, with no `--sig-proxy` flag
(`TestIntegration_AGroupSignalNeverReachesTheContainer`, which the Podman lane
runs on both). Under rootless Podman the
container's monitor (`conmon`) may still run inside the Orker's own service
cgroup, where a process manager that signals the whole cgroup (systemd's
default `KillMode=control-group`) signals the container directly; run such an
Orker with `KillMode=mixed`. A second `SIGTERM` or `SIGINT` ends the grace, and
signals within a second of each other count as one. A third exits at once, killing every runtime CLI the Orker started, and leaves
what a crash leaves: the attempts `UNREPORTED`, and a container still inside
its grace running until this Orker's next boot reaps it. However an Orker ends,
a crash or a `SIGKILL` included, the runtime CLIs it started end with it on
Linux: none is left running after it, while the containers they drove are the
daemon's and run on until that reap, as does a container a create or probe
left half made.

**Why the cordon lives only in the process.** An Orker is stateless and
disposable (`AGENTS.md` §5): a stored cordon would be durable state about a
process that may no longer exist, and a replacement reusing its id would
inherit a stale refusal. So nothing stores an Orker or its cordon — no
registry, no drain state, no server-side drain (`drain` is a loop in
`orkctl`). The inventory is read from the cluster: every Orker also polls a
**presence** channel nothing is dispatched to, so a cordoned Orker that has
stopped polling its pool stays listed for the whole drain, and a **control**
channel of its own, so a cordon or a describe reaches exactly one host rather
than whichever Orker of a pool picks it up. Both are internal names, two idle
long polls per Orker.

`ORK_ORKER_ID` must therefore be unique across the **whole deployment**: it
is the Orker's worker identity and names its control channel. Two Orkers
sharing one show as a single row whose `unavailable_reason` names the
collision, and a cordon could land on either; the derived default
(`<host>-<hash of the work root>`) is unique by construction. An Orker of a
release that predates the inventory polls neither channel: `orkctl pool list`
still counts it, `orkctl orker list` does not list it, and `orkctl orker
cordon` answers `NotFound`.

Every cordon and uncordon is an audit record (`orker.cordon`,
`orker.uncordon`, target the Orker id, the reason in its detail, no
namespace).

### Source hosts

A **source host** is an Orker that runs event-source instances: one whose
`orker.event_sources.max_instances` is above zero, as it is by default (2) on an Orker with an engine to call. From v0.4.0 a source
host runs those instances; this section is what a source host is made of, so
that a pool can be prepared for one. The settings are §1's `orker.event_sources.*` and
`orker.services.*`, and the contract its containers keep is
[ORKER_SERVICE_CONTRACT.md](ORKER_SERVICE_CONTRACT.md).

**What makes an Orker fit.** An Orker with `max_instances` above zero
reports to the engine the contract and profile versions it hosts, whether it
is fit to host services, and every reason it is not. It is fit only when
none of these holds:

| It is unfit when | What to do |
|---|---|
| it cannot make a service's bounded answer filesystem on this runtime | run Docker or Podman with tmpfs mounts that take a size, an inode count, a uid and a gid |
| it has no memory-backed directory for a service's secrets and conversation | give it a writable `$XDG_RUNTIME_DIR` or `/dev/shm`, or set `orker.identity.dir` to a memory-backed directory of its own |
| no reach probe has run, or the reach probe is not clean | see below |
| it runs in a container with a network or process namespace of its own | run it on the host, or give its container the host's network and process namespace (the quickstart's `compose.yaml` does): it opens a service's answer filesystem through the service's process, and its reach probe dials a container on a service's network. The containers it starts get neither |
| a service container it stopped is not gone | the stuck-service cordon, below |
| it has no engine to call | set `orker.engine.url`: an Orker that set `max_instances` without it refuses to boot, naming both settings; one left at the default hosts none and logs why |
| the engine refused it `SOURCE_HOST_NOT_PERMITTED` three attempts in a row | bind its principal to the `orker` role at its pool, with a credential that names its Orker. It keeps what it hosts, asks the engine every two minutes what its credential holds, and is fit again when that is everything hosting asks |

An Orker asks for no instance until a reach probe has let it host: from
its boot until its first probe answers clean, which can take a minute or more,
an instance waits for another source host of the pool, or for this one, with no
attempt spent and no failure recorded. That first probe says how long each of
its stages took at INFO (`reach probe: stage ended`); later probes say it at
DEBUG. Once it has been fit, an Orker that becomes unfit takes no instance: one
that reaches it is handed back `SERVICE_HOST_UNFIT` and offered to another
source host a second later.

**What moves an instance.** A cordon leaves everything in flight alone, but
an instance takes new work for as long as it runs, so three things stop the
instances an Orker hosts, by their stop sequence, and hand them back to
another source host of the pool: an operator's cordon (`ORKER_CORDONED`), the
Orker's own first stop signal, not its grace's end (`ORKER_STOPPED`), and a
reach probe found open twice, or with no clean answer for a day
(`SERVICE_HOST_UNFIT`). A store outage and a
stuck service move none: in an outage an instance writes no poll, and goes on
when it ends. A stopping Orker waits for the instances it evicted for at most
a minute, beside its tasks, then exits; what is left of one is removed at
its next boot. With no other source host to go to, an instance waits for one,
and an at-most-once source loses what is published meanwhile: keep one
instance slot of a pool that hosts sources spare.

**How long an instance goes on without the engine.** An instance is confirmed
with the engine before its image is pulled, again if the pull took longer than
a confirmation holds, and then every five minutes. The first is waited for at
most `orker.event_sources.confirm_wait_max`. A running one that has not been
accepted for ten minutes takes nothing more until it is, keeping its
container; one whose engine has answered nothing for fifteen is handed on,
`ENGINE_UNAVAILABLE`. A call answered by a replica that cannot serve it is
made again on up to eight new connections, after its own, within the one bound
of that call.

A misconfigured `orker.event_sources.*` or `orker.services.*` value refuses
the boot, naming the setting. Every Orker of a pool that hosts sources has
the same values, as for every other pool-wide setting.

**What a service container runs as.** Every service container runs as the
Orker's own non-root uid, whatever its image declares, with no swap of its
own (its memory-and-swap limit is its memory limit), no core dumps,
`no-new-privileges` and the default seccomp profile. Its answer filesystem is
a memory filesystem the runtime makes with a size, an inode count and the
Orker's uid, so it is charged to the container's memory and cannot reach a
disk. An image that needs root fails `SERVICE_RUNS_AS_ROOT`. On a host with
swap, use encrypted swap or none: memory the host swaps out can reach the
swap device. A source host whose host swaps, or that cannot tell, warns so at
its boot; it cannot tell a swap device in memory, or an encrypted one, from any
other.

**The network.** A service that needs a network gets one of its own, never
the runtime's default: a bridge, IPv4 only, which no other container joins
and which routes out through the host's address translation, so a source
reaches its broker wherever the host can route. It is cut off from the
runtime's other networks: Docker keeps its bridges apart by itself and is
told to keep containers on one network apart too
(`com.docker.network.bridge.enable_icc=false`), and Podman is told
`isolate=strict`. The docker CLI against the Podman engine hosts no service:
that engine's Docker-compatible API does not keep a network apart, so such
an Orker reports itself unfit and says to set `orker.docker.cli: podman`.
On Podman two things differ. Its `isolate=strict` also keeps a service from a
port another network's container publishes on the host, so a broker on the
same host is reached at an address of its own, not at a published port.
And its CLI takes no inode count for a service's answer filesystem, so there
the container's memory limit, which the kernel charges a memory
filesystem's inodes to, bounds them where Docker states the count.
A rootless Podman gives a container the host's own address, which leads
nowhere from inside it, so the host is reached, and asked about, at
`host.containers.internal`; the probe asks questions 2 and 3 there too.
A name the probe cannot resolve on a service network, or that leads only to
the container itself, was not asked, so that probe counts as one that could
not be run, naming the target, unless it found something open. The same holds
for a name in `orker.services.probe_addresses` that resolves to an address
question 1 does not list: list the address. Three names are excepted: a
metadata endpoint's own, which resolves only inside its cloud; one of a
question the operator accepted (question 2 never is, nor a membership port);
and the cluster's, once the probe has asked every address the Orker itself
resolves it to, its service ports both under the cluster's name and under
none, since a container may show a server either. A cluster's name that
resolves to nothing from the Orker either (one only a proxy resolves, say), or
to more than 16 addresses, is a probe that could not be run: give the cluster
by its address. On Podman `host.containers.internal` must lead to the host:
where Podman sets none, set `host_containers_internal_ip` in
`containers.conf`.
Rootless networking passes a container's traffic out through the host
itself, instance-metadata endpoints included: on such a host, question 1
finds the metadata endpoint reachable unless the host blocks it. The Orker reads each network back after making it and
refuses one the runtime did not make so. A broker on the same host is
reached at the port it publishes on the host's address, never at its
container's own. The Orker names its networks with the
`ork.service` label and removes them with their containers, and at boot it
removes every labelled network left by an earlier process of its own. That a
network of its own keeps other containers out is the runtime's packet rules'
doing: a daemon started without them, or a host firewall that was flushed,
routes between such networks freely, which is why the reach probe asks.

**The host's own listeners.** A service network reaches whatever the host
routes to, and that includes the host itself: every listener bound to all
of the host's addresses, the Orker's admin listener, a development stack and
any other local daemon among them, unless the host's firewall closes them.
That is a property of the host, not something the Orker sets, and the
reach probe's second and third questions report what the host answers at a
service network's gateway; an Orker that finds it open logs a warning at
boot. Every service network's bridge is named `orksvc` and nine hex digits,
so one rule closes the host to service networks and to nothing else:

```bash
iptables -I INPUT 1 -i orksvc+ -m conntrack --ctstate NEW -j DROP
iptables -I INPUT 1 -i orksvc+ -p udp --dport 53 -j ACCEPT
iptables -I INPUT 1 -i orksvc+ -p tcp --dport 53 -j ACCEPT
```

or, with nftables, in the host's input chain:

```bash
nft add rule inet filter input iifname "orksvc*" udp dport 53 accept
nft add rule inet filter input iifname "orksvc*" tcp dport 53 accept
nft add rule inet filter input iifname "orksvc*" ct state new drop
```

The two port-53 lines let Podman's resolver, which listens on each
network's gateway, answer; Docker's resolver is inside the container, so a
Docker-only host may leave them out. Make the rules persist with the host's
own firewall tooling: a rule that a reload removes is one the probe finds
missing within the hour.

**The reach probe.** Before an Orker reports itself fit, and every hour, it
runs a probe from a container on a network made as a service's is, and needs
four clean answers:

1. no instance-metadata endpoint answers, and none of the operator's
   `orker.services.probe_addresses`;
2. nothing bound to the host's loopback can be opened;
3. the cluster serves no caller that presents no credential, in plaintext or
   over TLS without a client certificate, on any service port the probe can
   find, and none of its membership ports accepts a connection. Only a
   refused or timed-out connection, a handshake that demands a client
   certificate, or an `Unauthenticated` or `PermissionDenied` answer counts
   as closed. The probe asks the ports a Temporal server has by default; a
   development server (`temporal server start-dev`) picks its membership
   ports at random, which the probe cannot list, so there it is question 4's
   keeping networks apart that protects them;
4. no other container can be reached from it, and none can reach it.

A deployment whose cluster asks its clients for no credential is unfit for
sources on every host: whoever reaches it can take any tenant's tasks
([Temporal over TLS](#temporal-over-tls)). Three settings accept a failed
question on purpose — `orker.services.allow_metadata_reach`,
`allow_open_cluster` and `allow_container_reach` — and each is logged at
every boot. `allow_open_cluster` accepts the cluster's service ports only: a
membership port that accepts a connection leaves the Orker unfit whatever it
is set to. The probe and its canaries run the Orker's own image, as the
device probes do ("Running a device Orker"): by default a release Orker uses
`ghcr.io/orkstack/orker:<version>`, resolved to a digest, its cosign
signature verified against the release key and its `org.orkstack.build`
label held to the Orker's commit. A deployment that mirrors its images sets
`orker.services.probe_image` to its copy, by digest (an Orker built from
source must set it, to the orker image of its own build). Its containers run
`orker probe reach`, a subcommand of the Orker's for its probe containers
only, which an operator never runs. The probe's image is also held to the
deployment's image policy (`require_digest` and `allowed_registries`; not its
signers, which a namespace adds), which the Orker asks the engine for before
each probe: an image it does not permit is not run, and leaves the Orker unfit
for a new service, naming the image and the rule. What it hosts is kept, as while
a probe cannot be run, for a day from its last clean answer. A policy or an image
that is put right clears it at the next probe, two minutes later at most. While
the engine does not answer, the image is judged by the policy last known, and
before one was ever known by its signature and digest alone.

A probe makes its networks and containers together; it is cut off after four
minutes, and each dialling container is waited for only as long as its
targets take plus 30 seconds. A probe that could not
run, for any reason, is asked again two minutes later. The Orker logs each
probe's start (`reach probe started`) and its end (`reach probe finished`, or
`reach probe did not run to an answer` with the last stage it began,
`last_stage`, and the time taken); each stage's duration is a debug line. An
Orker that stops, or fails to start, waits up to 65 seconds for a probe in
progress to remove its containers and networks.

**The stuck-service cordon.** A service container not gone a minute after
its SIGKILL ends its attempt `SERVICE_STOP_STUCK`, and cordons its Orker with
a cause of its own: the Orker keeps the container's reservation, keeps trying
to remove it, and takes no new task until it is gone. The cause holds only
while such a container exists; clearing it touches no other cause, and the
next boot sets it again if its reap cannot remove one. A stuck service keeps
its pool live for no submission: like an operator's cordon, it is a host to
look at.

**A provider image's volumes and holders.** An Orker that runs provider
images (`docs/PROVIDER_CONTRACT.md`) makes, for each login, a state volume
and the small holder container that keeps it mounted, and, for each
operation, an answer volume and its holder, all labelled with the Orker's
id. Each is removed by whatever made it, on every path its attempt ends by:
an operation's answer volume and holder when the operation ends, answered or
not, and a login's state volume and holder when the login closes, which
the attempt's end does whether the task succeeded, failed or was cancelled. A
holder the runtime would not remove is retried as any container removal is,
and keeps its volume until it goes. What a crash or a `SIGKILL` of the Orker
leaves is removed at its next boot, before it takes work, as a pin's
directory is (`AGENTS.md` §5); nothing reaps them while the Orker runs. The
same boot removes the operations' working directories (each holding its
attempt's token) that an earlier process under the Orker's id left in its
memory-backed storage, whether or not this boot hosts services.

### Event sources across releases

What keeps a source's instances runs, and replays, only on the release that
started it, as a run's does. A source therefore moves to another release by
ending there and starting here with the record it kept, and event sources
need a versioned deployment (`ORK_BUILD_ID`).

When a source's release is no longer one new work is sent to, an engine of
the current release hands the source over: its instances are stopped, and
started again on the current release a second later, on the revision that
last worked. So **a promotion and a rollback restart each source's instances
once**: an at-least-once source's messages wait at the broker meanwhile, and
an at-most-once source loses what is published in that gap. A ramp moves no
source, and while one stands nothing is handed over.

A source is handed over only into room the current release has. For each
pool an engine counts the instance slots of its release's live, fit and
uncordoned source hosts, less what they are spoken for: every instance a
source of the current release wants, and every replacement it has scheduled;
what a closed source will ask for; what of another release already came here
or has nowhere else to go; and what a source with no document asks for. It
spends the rest on the waiting sources in the order of their ids, ten at a
time; the first that does not fit ends its pool's turn. The others go on
running where they are, and their release is not drained. Provide a spare
slot a pool: a pool filled to its last slot has none to roll a change into.

A source stays where it is when the current release cannot carry it: its
record, its document or its service spec was written by a newer release, or
no source host of its pool on the current release hosts the contract and
profile its image implements. Promote the newer release again, or change the
source from the current one.

#### A source its release cannot run

A source is **blocked** when its workflow's task has been tried three times
without completing, or no engine of its release polls. Nothing can tell such a
workflow anything, and no other release can take it over; its instances go on
for as long as they live. OrkStack ends no workflow. What to do is an
operator's, with the cluster's own tooling, on the workflow whose id is the
source's id (`evs-…`):

```bash
temporal workflow terminate --namespace ork-main --workflow-id evs-0123456789abcdef --reason "its release cannot run it"
```

| The source is blocked on | Do |
|---|---|
| a release the deployment routes to | roll it back or turn its ramp down, or deploy one that fixes it. **Never end the execution here**: it would start on the same release, and instances that still consume would stop |
| a release no longer routed to, that the current release cannot carry | nothing yet: it keeps consuming. Promote a release that can run it and read it |
| a release no longer routed to, that the current release can carry, with no ramp | terminate that one execution. An engine starts the source again within one pass, on the current release, from the record it kept |
| the same, and its pool has no room | add a slot first, or accept that it waits with no instance |
| any release, and the source is being deleted | terminate that one execution, where the current release can read its record: the pass starts it, and it removes what the source kept and ends |

End blocked sources one at a time, in the order of their ids, while what has
been ended still fits the pool's room, and never a release's source workflows
as a batch: the ones that are not blocked wait their turn, and a batch ends
them with no regard to room. A cancel or a reset does not help: a cancel is a
task the workflow must run, and a reset replays the same history.

#### A source with no document

A document removed from the store by something other than OrkStack is not
acted on: the source's workflow stops nothing and does not end, its load says
`missing`, and an engine logs `EVENT_SOURCE_DOCUMENT_MISSING` when a load
first finds it so and once a day after. A workflow whose last load succeeded
loads again only when it is signalled, when an instance ends, or a day later,
so until one of those it may not yet say so. The engines refuse its
instances' calls (`EVENT_SOURCE_DOCUMENT_MISSING`), so they wait, consume
nothing and keep their slots. Restore the bucket to a point in
time, with engines and Orkers stopped, to have it back as it was. Otherwise,
after checking that `orkctl event-source get` of the name says not found or
shows another id, and that the engines read the right store, terminate that
one execution. Never write a document into the store by hand.

#### Hand-overs are withheld

An engine that cannot tell what a pool's slots are spoken for hands nothing
over in that walk, and logs at error with the cause and the ids:

| Cause | Do |
|---|---|
| `index` | the cluster's own list of what runs cannot be read. Hand-overs resume by themselves once it answers |
| `describe` | the cluster does not answer for the source whose id is logged, or its document or tombstone cannot be read. If it goes on and the source has no document, end it as above |
| `count` | more sources have no document than `event_sources.max_sources`. End them, as above; it does not clear by itself |

### A proxy between the engines and the cluster

A resume is sent to the cluster with a deadline, and the cluster applies none
after it. That is what makes it safe to send a resume whose answer was lost
again, 60 s after its deadline, and still resume the run once. A proxy between
the engines and the cluster must therefore pass on a request's deadline (gRPC's
`grpc-timeout` header) and its cancellation, and must not hold a request back or
send one again by itself.

**The engine cannot detect a proxy that does not.** It looks at the run right
before every send, so a resume that landed by then is found and no second one is
sent; but a first send that such a proxy delivers more than 60 s after its
deadline, when a second has already been made, is applied too. The run is then
taken back to where the resume started. A task the second send had finished is
answered from its saved result and one still running runs again, as after any
lost attempt, possibly beside a container not yet stopped; but the run's events
are numbered from the same point again, so a client that followed the run misses
the new ones. Where that happens while the second send is being answered, the
engine counts `reset_run_mismatch` (`ork.run.resume.anomalies`); later, nothing
says so. Run the engines straight against the cluster, or through a proxy known
to keep deadlines.

### A container that outlived its run

An Orker that learns its attempt is over stops the container: within a
heartbeat timeout it knows, and within the task's cancellation grace the
container is gone. A resume waits for that (`STILL_STOPPING`,
`containers_stopping`). Past it, it asks the Orker of every attempt that was
claimed and never released:

- **The Orker still has it** (`container_still_running`). It did not act on
  the end of its attempt, or its container runtime does not remove the
  container. `orkctl orker cordon ID`, then restart that Orker: its boot
  removes its containers. If the Orker is gone and its container runtime is
  up, remove the containers labelled `ork.run=RUN` on that host yourself.
- **The Orker does not answer** (`ATTEMPT_OUTCOME_UNKNOWN`). The container may
  still run on a host that is lost or cut off. Make sure that it does not, or
  that running the task beside it is safe, and accept the attempt when you
  confirm the resume. An Orker that comes back under its own identity removes
  the container at boot, and nothing is left to accept.

### What removes a task's container

While an Orker lives, nothing stays. An attempt removes its container with
`rm --force --volumes` however it ended, and takes the container's anonymous
volumes with it. What can stay comes from a removal that failed and from an
Orker that died:

| What happened | What stays | For how long | What removes it |
|---|---|---|---|
| The task succeeded, exited non-zero, wrote malformed output, timed out, was cancelled, or ignored SIGTERM; its start was refused; it was pinned (the pin's shared directory stays, by design) | nothing | | the attempt |
| A commit or a memo answered the attempt | nothing: no container started | | |
| The daemon refused the removal | the stopped container | until the daemon allows it | this Orker, every 30 seconds |
| The daemon restarted under the task | the container, stopped; under `live-restore` still **running**. The attempt ends `CONTAINER_STOPPED_BY_RUNTIME` when the daemon stopped the container, and the task runs again within its run's hand-back budget, spending no attempt of its own, because the Orker saw the daemon go away; it ends `RUNTIME_REFUSED` when the daemon went away first, by a crash or under `live-restore`, retried under the task's `retry:`, since the container may still be running. On Podman, stopping the API service stops no container and `RUNTIME_REFUSED` is the only outcome | up to 30 seconds after the daemon answers | this Orker, every 30 seconds |
| The CLI gave up on a create the daemon then finished | a container in the `created` state, which holds no cpu or memory | up to 30 seconds after it appears, if that is within 10 minutes of the create; after that, until the next boot | this Orker, every 30 seconds for 10 minutes; then its next boot |
| The Orker was killed and restarted under the same `ORK_ORKER_ID` | the container, still **running** past its task's timeout, which is the Orker's own clock | until that boot | the replacement's boot, whatever its work root |
| The Orker was killed and came back under another identity, or never came back | the container, **running** until its workload exits, then stopped | until an operator removes it | **you** |

A removal this Orker owes is process-local: if it stops first, its next boot
under the same identity reaps by label instead. Each retry that fails is logged
with the container's id (`a container could not be removed`).

An Orker's boot removes only containers labelled with its own identity, because
nothing proves another identity is dead: an Orker on another host or in another
container may share this daemon, and its identity lock is not visible from
here. So keep the identity stable. The derived default is
`<host>-<hash of the work root>`, which changes with the work root and, for an
Orker in a container, whenever a recreated container gets a new host name. Set
`ORK_ORKER_ID` for an Orker that is replaced rather than restarted.

A boot does say what else it found. It lists the daemon's containers of other
identities, and when there are any it logs one warning (`containers of other orker
identities are on this container runtime`) with how many, how many are running,
the identities and up to 20 containers. It never stops or removes one, and a
listing that fails is logged and does not stop the boot. A live Orker sharing the
daemon appears in the warning at every boot, so check it against `orkctl orker
list` rather than acting on it alone.

**What an operator cleans up.** When that warning names an identity `orkctl orker
list` does not, or a host's Orker will not return or returned under another
identity, list what its daemon holds:

```bash
docker ps --all --filter label=ork.orker --format '{{.ID}} {{.Status}} {{.Labels}}'
```

Then remove one dead identity's containers. Never run this for an identity of a
live Orker, whose running tasks it would kill:

```bash
docker ps --all --quiet --filter label=ork.orker=<id> | xargs --no-run-if-empty docker rm --force --volumes
```

On the podman CLI the commands are the same with `podman`. A container also
carries `ork.run`, `ork.task` and `ork.attempt`, to say what it was running.

**What a killed attempt leaves on disk.** A process that is killed takes no exit
path, so its attempt's directory, `ork-<run>-<task>-<attempt>-<owner>-*` under the
work root, stays with the secret values staged for it in plain files. `<owner>`
is sixteen hex digits of the SHA-256 of the identity that made the directory, and
an Orker's boot removes the directories that name its own identity, under its own
work root, once it holds that identity's lock and has reaped its containers. It
logs each (`attempt directory reaped`), with no operator step. Nothing else
removes them:

| Under the work root | What removes it |
|---|---|
| A directory naming this Orker's identity, found by its boot | the boot, secrets first; a removal that fails is logged, and the next boot tries again |
| A file in one that a workload left and the Orker cannot remove, because the workload ran as another user and made its directory writable only by itself | **you**. The boot removes everything else, secrets included, and logs what stayed. The Orker logged it when the attempt ended (`attempt cleanup: a directory could not be removed`), naming the directory that refused it, its mode and owner (`refused_by`). First-party images leave none ([OCI_ACTIVITY_CONTRACT.md](./OCI_ACTIVITY_CONTRACT.md), §10.1 rule 11) |
| A directory naming another identity, which may be a live Orker's on this work root | never the boot. It logs them (`attempt directories under this work root are not this identity's`); once that Orker is gone, **you** |
| A directory named `ork-<run>-<task>-<attempt>-<digits>`, with no owner, from a release before 0.3.0 | **you**: nothing says whose it is |
| A pin directory, `ork-pin-*`, whose `lease.json` names this Orker's identity, found by its boot | the boot |
| A pin directory whose lease names another identity, or nobody (a release before 0.3.0, or a torn lease) | never the boot. Any Orker on this work root removes it when its lease expires, the pin's lifetime plus 6 minutes after it opened, or for a torn lease 6 minutes after it last changed |
| `ork-spool/<owner>/` and `ork-stage/<owner>/`, this Orker's identity's upload spool and input staging | the boot |
| `ork-spool/<owner>/` and `ork-stage/<owner>/` of another identity | never the boot. **You**, once that Orker is gone for good: the owner is computed as below, and these two directories are all there is to remove |
| A file directly under `ork-spool/` or `ork-stage/`, from a release before 0.3.0 | **you**, once no Orker of that release uses this work root. The boot logs them, because nothing says whose they are |
| Anything under another work root, when an Orker came back under the same id on a new one | **you**: a boot looks under its own work root only |

So when an Orker will not return, or returned under another identity or work
root, remove the directories naming its identity under its old work root. Check
first with `orkctl orker list` that no live Orker holds that identity. It takes
root, for the sealed input trees and for what a workload left as root:

```bash
owner="$(printf '%s' 'ORKER_ID' | sha256sum | cut -c1-16)"
```

```bash
sudo find "/path/to/work-root" -mindepth 1 -maxdepth 1 -type d -name "ork-*-$owner-*" -exec rm -rf -- {} +
```

A directory from before 0.3.0 names no identity, so nothing but its age and the
work root says whose it is: remove it by name, once no Orker of that release runs
on that work root.

**An identity must have one holder.** A boot removes containers and attempt
directories by its identity, and what says no live Orker answers to it is a lock
in the temp directory. Two processes that do not share a temp directory, such as
Orkers in containers of their own or units with `PrivateTmp=true`, do not see each
other's lock, so given one `ORK_ORKER_ID` each boot would remove the other's running
work, secrets included. The derived default cannot collide this way; an explicit
id is yours to keep unique across everything that shares a daemon or a work root.

### When object storage goes away

An Orker that cannot reach object storage cannot finish a task: an attempt
handed to it fails `InfrastructureError` and uses one of the task's retries, so
a long outage would fail runs that only had to wait. So every Orker checks the
store on a cadence, and while the checks keep failing it **cordons itself**,
with the same effects as an operator's cordon (above). Tasks stay queued for
the pool with no attempt started, and everything in flight is left alone. Good
checks end it, with no operator step.

With the defaults (`orker.store_check`, §1), an Orker cordons itself 30 to 45
seconds into an outage, or up to about 50 when a stalled store makes each check
run out its timeout, and a blip shorter than 30 seconds cordons nothing. It
resumes 15 to 30 seconds after the store answers again.

**Two independent causes.** An operator's cordon and a store outage are
separate, and the Orker is cordoned while either holds:

- Recovery never clears an operator's cordon.
- `orkctl orker uncordon` clears only the operator's. An Orker whose store is
  still failing stays cordoned, and the command says so.
- `orkctl orker drain` sets an operator's cordon on an Orker only an outage
  holds, so a recovery in the middle of a drain cannot put it back to work. An
  operator's uncordon during a drain ends the drain with exit `1`, even while
  the outage still holds.

Neither is stored: a restart clears both. While the store is out, though, a
restarted Orker refuses to boot, because its boot probe needs the store
(`COMMIT_STORE_UNAVAILABLE`), and whatever restarts it keeps trying.

**Reading it.** The inventory carries the cause: `cordoned` is true for either,
`cordon_reason` and `cordoned_at` are the operator's alone, and `store_outage`
(`reason`, `since`) is set while an outage holds. An Orker of a release without
this check sends no `store_outage`, and reads as it always has.

```text
$ orkctl orker list
ORKER       POOL   BUILD  STATE                                  TASKS  PINS  PROFILES  CAPACITY  RESERVED  LAST SEEN
orker-7f3a  build  -      cordoned (object storage unreachable)  0      -     -         -         -         2026-11-04T09:14:02Z

1 orker cordoned itself because object storage does not answer; tasks wait, and it resumes by itself once it does:
  orker-7f3a: object storage unreachable: the last check failed; this Orker's log has the error, since 2026-11-04T09:13:10Z
```

Admin → Pools stamps the row `Object Storage Unreachable`, apart from an
operator's `Cordoned`, and offers no Uncordon for it, because none would help.
The reason is plain words on purpose: the store's own error names endpoints
and keys, so it goes to the Orker's log, never to the inventory. The log lines
are `object storage check failed`, `orker cordoned itself: object storage
unreachable` on entering and `object storage answers again` on leaving; they are
always on, whatever the telemetry settings, and the metrics below are not. Nothing audits a store
outage's cordon, because no one asked for it. With metrics on:

| Metric | Labels | What it reads |
|---|---|---|
| `ork.orker.store_outage.active` | `ork.orker_id` | 1 while this Orker holds its cordon for a store outage, else 0 |
| `ork.orker.store_outage.transitions` | `ork.orker_id`, `ork.transition` | each entry (`entered`) and exit (`left`) |

Telemetry can never fail a task or change what the check does.

**What a check is.** One conditional write of the fixed object the boot probe
already wrote, which a live store refuses, and one read of it, with the Orker's
own store credentials and its own client. So it exercises writing and reading a
completion record, and adds no object: if that one object has gone, the write
puts it back, as the next boot would. A failure that spares that one key, such
as credentials scoped to some prefixes, goes unseen, and attempts fail as they
always did. Anything that keeps the
Orker from getting an answer fails it, revoked credentials included. Each check
is bounded by `orker.store_check.timeout`, and one that does not answer in time
counts as failed even when it cannot be interrupted, as on a hung mount, and no
second check starts behind it.

**The local backend** (`ORK_ARTIFACT_BACKEND=local`) runs the same check on its
directory: a temporary file written there, a refused link, and a read. It fires
when that directory cannot be written or read, such as a full or read-only
disk, or a mount gone away. A check that hangs on a hung mount counts as failed
as above.

**What it does not cover:**

- **Runs that finished before the outage.** No Orker work is left in them to
  pause, and what the engine still has to write for them, such as an archive,
  is the engine's to retry.
- **Runs that close without an Orker,** such as an operator's cancel or an
  await whose deadline passes. The engine closes those by itself, and an
  Orker's cordon does not hold them back.
- **A task that starts a pin during the outage.** It still fails
  `PIN_UNAVAILABLE` once every pin host of its pool has refused for about five
  minutes, as for any cordon ("Removing an Orker safely", above).
- **The window before the cordon.** An attempt that reaches the store during
  those seconds fails as it always did, and uses an attempt. So can
  the at most two tasks a cordon can still be handed (above), per Orker.
- **Work already in flight.** A running container is left to finish, and a
  member of an open pin still runs. If either still cannot write its outputs
  when it ends, that attempt fails `InfrastructureError` and uses an attempt;
  its retry then waits with everything else.

**Submitting while every Orker of a pool holds it.** A pool whose Orkers are
waiting out an outage has paused, and is not absent. Such an Orker still keeps
its pool live, so `SubmitRun` accepts the run, the run waits, and it starts once
the store answers. `orkctl pool list` keeps counting it, and submit's capability
probes still ask it. A submit needs the store itself, so during a whole outage it
fails on the engine's own reads; this acceptance shows when only the Orkers have
lost the store, and in the seconds after a recovery while they resume.

An operator's cordon says the opposite, that the Orker is leaving, so an Orker
that holds one does not keep its pool live, whatever else it holds. A pool that
has only such Orkers refuses a submit `has no live Orkers`, as ever.

While a task waits on such a pool, `orkctl run inspect` prints `waiting for
object storage` with the pool and since when, and the run page says the same in
place of `Waiting for capacity`. That wait is said only when no Orker of the
pool takes new tasks, at least one is cordoned for the outage alone, and every
live Orker answered when asked; otherwise it reads as any other wait for an
Orker. So a pool whose only Orkers an operator has cordoned too does not say it:
those would not resume when the store answers. A pinned task never reads it: it
is covered by the pin's own wait, above. A waiting run has no deadline of its
own, because a task's `timeout_seconds` starts with its container, so if the store
never returns, cancel the runs you no longer want.

A release is a different decision. `orkctl release` counts such an Orker as
cordoned, so a ramp or promote that needs it reports `POOL_NOT_SERVED`, naming
the outage's reason: moving new runs onto Orkers that cannot run them can wait
until the store is back.

### Fair dispatch across namespaces

When tasks of several namespaces wait for the same pool's Orkers, the cluster
can dispatch them fairly rather than first in, first out. Every task activity
of a run carries its namespace as a fairness key, and the namespace's
`fair_share_weight` (`orkctl namespace update NS --fair-share-weight 3`; 0, the
default, is a weight of 1, otherwise from 0.001 to 1000) as its weight. Both are decided at
submit and pinned in the run, so a changed weight moves only the runs
submitted after it. A namespace name longer than 64 bytes is keyed by a
readable prefix and a SHA-256 suffix.

The key reaches everything a run hands an Orker: each task, each item of a
fan-out, each member of a pin, and each pin's request for a pin host, which
waits for a free pin slot beside other namespaces' requests. A run that
carries on into a new history keeps its key and weight, and a composed
task's child run takes its parent's. A pin's request carries the key only
through the engine's own run worker (`ork` builds it so), and only in a run
submitted from v0.2.0 on: the submit marks it in the run, and a run submitted
before opens every pin unkeyed to its end, whatever release carries it on.

It is Temporal's own task-queue fairness, never an OrkStack queue, and it takes
effect only where the operator enables it on the Temporal cluster:
`matching.enableFairness=true` in the server's dynamic configuration, for the
Temporal namespace OrkStack uses, or globally. That is a setting of the
deployment's Temporal, not an OrkStack dependency; OrkStack cannot detect it.
Without it the keys are ignored and dispatch stays first in, first out.

What fairness does and does not do:

- it orders the tasks waiting on one pool's channel, per partition of that
  channel, so the effect is real but moderate, and it never moves a task to
  another pool;
- a pin's members wait on their pin host's own channel, so their keys order
  them only among that host's work; across namespaces it is the pin requests
  that compete for the pool's pin hosts;
- a weight pinned at submit never reorders a backlog already queued;
- during a release rollout it holds among the tasks queued for one worker
  version;
- the cluster keeps the state of at most its top 100 keys across a server
  restart.

### Namespace admission: `hold` and `max_running`

Two fields of a namespace's own document decide whether it admits a new run.
Both are checked at one place — `SubmitRun`'s preparation, the gate every door
goes through (`orkctl run submit`, `run again`, the UI's submit dialog, a
trigger invoke, a schedule fire) — after the namespace and orkflow resolve
and before any pool is looked at, so `--allow-empty-pool` does not bypass them. A refusal is
`failed_precondition`, synchronous, and leaves nothing behind: no run id, no
idempotency claim head, no recorded run. Nothing is queued; releasing a hold starts
nothing that was refused while it was set.

- **`orkctl namespace update NS --hold "REASON"`** closes the namespace to new
  runs; `--release-hold` reopens it. The reason is required (at most 512
  bytes, one printable line); the registry stamps `since` on the write that set
  the hold and keeps it across a reason edit. Runs already accepted are never
  touched — a hold is an admission decision, never a cancellation. The hold is
  read from the registry on every submit, so a hold written through one
  replica is enforced by every other on its next request.
- **`--max-running N`** caps how many runs of the namespace may be in flight
  (accepted and not finished — the population `GetStats.running` reports); `0`
  is unlimited and costs nothing. The count is read from the cluster's
  execution index at each submit, never from a counter OrkStack keeps, so any
  replica counts runs the others started. An index that cannot be read refuses
  the submit `unavailable` rather than admitting it.
- **The cap can overshoot, by design.** Each submit reads the count and then
  starts, with no lock between replicas (a lock is exactly what `AGENTS.md`
  §2.1 forbids building). Submits racing through the window between one
  replica's read and the cluster indexing another's start can each be
  admitted, so a burst against several replicas can land a few runs over the
  cap. It is a guard, not a semaphore; a guard that is occasionally one over
  is worth far more than a lock service.
- **A run that carries on into a fresh history is one run.** Admission counts
  it once even while the cluster's index briefly shows both of its executions,
  or only the one that just closed (§2, "Runs that span several executions").
  Below the cap two index counts answer; at or above it the submit walks the
  namespace's live runs, deduplicated by run id, so a switching run never
  refuses a submit at `max_running − 1` and is never counted as gone.
- **Queued runs count.** A run waiting in a concurrency limit's line is in
  flight, so it counts toward `max_running`. When the cluster indexes the
  limit's attributes, a refusal at the cap counts the namespace's queued runs:
  when some are queued it is `resource_exhausted`, names how many ("2 of them
  queued on concurrency limits"), and a trigger answers it as busy rather than
  refused. A refusal with none queued reads as before.
- **A keyed repeat is answered even while held or at the cap.** The read-only
  key look runs before admission, so repeating an `idempotency_key` whose
  first submission was accepted returns that run instead of the refusal while
  the namespace is held or full; a retry it cannot answer goes through
  admission unchanged. The run the key names is unaffected and readable by id
  and in `run list`.
- **Rolling upgrade.** A release that predates admission discards both
  fields and admits, so during a rollout a hold is enforced only by replicas
  that know it; an older `orkctl` writing a held namespace back through
  `namespace update` drops the hold — run the `orkctl` of the release. The
  same holds for every later namespace field (budget, `allowed_secrets`,
  `require_signed_by`).
- **A hold is a namespace write**, so it is audited as `namespace.update`
  with `hold=`/`max_running=` in the detail; a refused submit writes no audit
  record (its count is the metric below).
- **Refusals are counted** on `ork.runs.refused` (§7, "Lifecycle metrics") and
  logged once per refusal at Info as `run refused`, with `namespace`,
  `orkflow`, `reason` (`NAMESPACE_HELD` or `MAX_RUNNING_REACHED`) and
  `hold_since` or `running`/`max_running`. `GetStats` does not report them:
  a refused submission is in neither record it derives from.

### Attributing control-plane writes

Every call of a control-plane **write** RPC writes one immutable record,
succeeded or refused, to `metadata/audit/{yyyy}/{mm}/{dd}/{id}.json` before
the response leaves the engine. One Connect interceptor over every handler
does it, so no handler can forget; the classification table is
`auditedProcedures` (`internal/api/audit.go`), and the recorded actions are
listed in [UI_CLI_PARITY.md](UI_CLI_PARITY.md), "Control-plane audit trail"
(webhook writes are recorded over the legacy `/v1/webhooks` routes too).
A request refused for the type its body declares (`415`: a Connect call in a
codec the API does not serve, or a `POST /v1/webhooks` body not declared
`application/json`) is refused before any write is attempted and is not
recorded.
Reads are never recorded, and neither is `SubmitRun` nor a trigger or await
callback invocation: a run's own record and origin are already the durable
fact, and an object per submit would make the trail a log pipeline.
Deployment-wide writes carry no namespace. `orkctl admin audit` and Admin →
Audit read the trail back, newest first, from any replica:

```
WHEN                  PRINCIPAL        ACTION            NAMESPACE      TARGET         RESULT
2026-03-14T11:02:44Z  svc-platform-ci  retention.update  -              deployment     ok
2026-02-28T16:44:58Z  unattributed     namespace.delete  staging        staging        refused: failed_precondition

Window: 2026-03-07T11:02:44Z to 2026-03-14T11:02:44Z (exclusive), newest first.
Every namespace unless a namespace filter narrows it.
principal is the identity the deployment's gateway asserted in Ork-Principal;
OrkStack records it and does not authenticate it.
```

- **With `auth.mode` `observe` or `enforce` the principal is verified.** A
  record then carries the identity OrkStack verified, says so
  (`principal_verified`), and is schema version 2: it also names the method,
  the issuer, the permission, the scope, the decision and the binding that
  admitted it, and denials of reads are recorded too
  ([ACCESS.md](./ACCESS.md), "Denials and the audit trail"). The header is read
  nowhere. The bullets below are `asserted` mode, the default.
- **`principal` is an assertion, not an identity.** It is the value of the
  `Ork-Principal` request header, recorded verbatim (bounded, control
  characters replaced). OrkStack does not verify it. A request without the
  header is recorded with an empty principal, which both clients render as
  `unattributed`.
- **A gateway that authenticates callers must OVERWRITE `Ork-Principal`**
  with the identity it established, never pass a client's value through —
  otherwise any caller can claim any name. The UI's calls go from the
  browser through the gateway to the engine like any other caller's, so the
  gateway sets the header on them the same way.
- **`ORK_PRINCIPAL` makes `orkctl` assert one.** Set in `orkctl`'s
  environment, every request it sends carries `Ork-Principal:
  $ORK_PRINCIPAL`. It is an assertion like any other: useful on a `make up`
  deployment started with `IDENTITY=0` (asserted, no sign-in), where nothing
  else authenticates callers; never proof of who typed the command. An
  engine that authenticates its callers (`auth.mode` `observe` or
  `enforce`) reads the header nowhere, and `orkctl` asks the engine's mode
  once and warns on stderr that `ORK_PRINCIPAL` is not used.
- **A canceled run records the same assertion** as `Run.canceled_by`, which
  `orkctl run get` and `orkctl run list` render as asserted; an engine that
  authenticates records the verified principal instead and sets
  `Run.canceled_by_verified`, and they render it as verified. The
  engine carries it in the cancellation it asks Temporal for: the request's
  reason is `{"format":1,"principal":"…"}`, with `"principalVerified":true`
  for a verified one (`RunCancelRequest`, as protojson, whose spacing may
  vary; the mark rides the cluster's own record, so whoever can cancel a
  workflow through the cluster directly can write it too, and the audit
  trail's `run.cancel` record is the one OrkStack wrote itself), which the cluster keeps as the `cause`
  of the run's `WorkflowExecutionCancelRequested` event, and the reader takes
  the name from there and from the archived run, never from the audit trail.
  Only the first request, recorded before the run published its end, counts,
  and only on a run that ended `RUN_CANCELED`. A cancel with no header, a
  run canceled with its parent, one canceled from the cluster directly (any
  other reason text) and a terminated run name nobody. On SDK 1.47 that
  request is sent to the frontend directly, so the engine asks again itself
  on `Unavailable`, `ResourceExhausted` and `Aborted`, as the SDK does:
  200 ms apart, doubling to 1 s, for at most 10 s (shorter than the SDK's
  60 s; a `CancelRun` refused so answers `UNAVAILABLE` or
  `RESOURCE_EXHAUSTED`, and may be asked again)
  (`TemporalStarter.CancelRun`); a cancel with no principal goes through the
  SDK as before. During a rollout, a run canceled through an engine of an
  earlier release names nobody, and one whose end an earlier release's
  projection worker archived names its canceller until it is retired, then
  nobody: the archived run is written once.
- **`source_address` is the TCP peer the engine accepted the request from.**
  Behind a gateway that is the gateway's address; no `X-Forwarded-For` or
  other proxy header is consulted. The client's address is in the gateway's
  own access log.
- **No secret is ever recorded.** The extractors never read a webhook
  signing secret or a trigger token.
- **The write is best-effort.** An audit store that refuses the write never
  changes what the write RPC returns — an audit outage must not stop an
  operator holding a namespace mid-incident: the engine logs `audit record
  dropped` at warn (action, target, principal, error) and counts
  `ork.audit.records{outcome="dropped"}` (§7 "Metrics").
- **It is a record, not a mechanism.** Nothing in OrkStack reads an audit
  record to decide anything, and nothing is notified when one lands. There is
  no hash chain: immutability comes from create-only writes plus the bucket's
  own object-lock or versioning policy, which is the operator's.
- **Nothing reclaims the trail.** The cleanup worker never touches
  `metadata/audit/`; a bucket lifecycle rule on that prefix is the operator's
  retention for it. There is no setting: a deployment that upgrades gets
  records, unattributed until something asserts a principal.
- **A listing is bounded.** The default window is the seven days before now;
  `at>=`/`at<` filters choose another, and `action^`, `principal=` and
  `namespace=` filters narrow it (`namespace=` alone selects the
  deployment-wide writes; docs/UI_CLI_PARITY.md "Filtering lists"). Pages hold
  50 records by default, 200 at most. A page that
  would examine more than 5000 records before filling is refused
  (`resource_exhausted`) rather than answered from the subset it read —
  narrow the window, and page a long compliance range month by month.

### Namespace budgets: reserved consumption, soft or enforced

A namespace can carry a **budget** (`Namespace.budget`): a bound on reserved
cpu-seconds and/or GiB-seconds over a rolling `period` (1h–744h). The units
are each attempt's reservation — the cpu and memory the Orker granted it, its
defaults and caps applied (`TaskAttempt.resources`) — multiplied by how long
the Orker held it. They are reservations, never measured utilization
(`docs/STATS.md` §8).

```bash
orkctl stats usage -s 720h -g namespace          # who reserved what, this month
orkctl namespace update analytics --budget-cpu-seconds 5000000 --budget-period 720h          # soft: reported only
orkctl -n analytics stats usage -s 720h                  # the gate's own question: does it answer?
orkctl namespace update analytics --budget-enforce            # now it refuses
orkctl namespace update analytics --budget-enforce=false      # back to reporting
orkctl namespace update analytics --clear-budget              # unbounded
```

- **Soft (the default) costs nothing at submit.** It is reported on every
  read — `orkctl stats usage -s <period>`, the dashboard Usage section, Admin
  → Usage — and never refuses anything.
- **Enforced** is the third reason inside the one admission gate, after the
  hold and the cap: a submit measures the namespace's usage over the trailing
  period (shared with `GetUsage`, cached for `ORK_USAGE_CACHE_TTL`) and is
  refused `FailedPrecondition` with `BUDGET_EXCEEDED` once a bounded dimension
  is at or above its bound, naming the usage, the budget, the period and both
  fixes. An accepted run is never touched. A trigger invoke is `412`, a
  schedule fire is refused, `run again` is refused, exactly as for a hold.
- **An enforced budget that cannot be measured refuses** with
  `BUDGET_UNMEASURABLE` — the period holds more finished runs than a usage read
  is bounded to (10000), or no archive or attempt store is configured. Admitting
  on a measurement nobody took would be the recovery magic `AGENTS.md` §14
  ranks below explicit failure. Before `--budget-enforce`, check that `orkctl
  stats usage --since <period>` answers; shorten the period if it does not. A
  read that merely failed (the bucket wobbled) is `Unavailable`, ask again.
- **The margin, stated.** Enforcement is a read-then-act with no lock, so it is
  best-effort by the sum of: consumption of runs that finished within one
  `ORK_USAGE_CACHE_TTL` of the measurement; every run still in flight (counted
  when it finishes); submits admitted between one measurement and the next;
  and, when records are missing, the consumption they would have shown. A lock
  would remove it, and `AGENTS.md` §2.1 forbids building one.
- **Runs archived without their task rows count as zero.** A run whose archive
  dropped its task rows (`docs/STORAGE.md`, "Read ceilings") contributes no
  usage: the measurement counts how many such runs the period holds
  (`runs_reduced`), a soft budget's usage report and `orkctl stats usage` print
  that count, and an enforced refusal names how many runs of the period were
  archived without their task rows and that their usage is not counted.
- **Missing evidence only understates.** A period longer than a namespace's run
  retention, with `ORK_CLEANUP_ENABLED=true`, measures only what cleanup has not
  reclaimed — `coverage begins …` shows where — so an enforced budget can admit
  where a complete count would refuse, never the reverse.
- **No alert, no dollar figure.** A soft budget is visible on every read
  and notifies nothing: "already warned" would be stored state. Alerting
  ahead of a threshold belongs to the telemetry pipeline
  (`ork.orker.task.duration`, labelled by namespace and pool). OrkStack knows
  what it reserved, never what it cost.
- **Rolling upgrade.** An Orker that predates reservations writes records
  without one (counted in task-seconds, reported as `attempts carry no
  reservation`). An `ork` that predates budgets discards `budget`, admits,
  and answers `GetUsage` with `Unimplemented`, so during a rollout an
  enforced budget is enforced only by replicas that know it.
- **Refusals are counted** on `ork.runs.refused` with
  `ork.refusal.reason="budget_exceeded"` or `"budget_unmeasurable"`, and logged
  once as `run refused` with `period`, `cpu_seconds_used`,
  `cpu_seconds_budget`, `gib_seconds_used`, `gib_seconds_budget` and
  `measured_at` (or `period` and `error`).

### Run retention: a deployment maximum, a value per namespace

OrkStack keeps Temporal as an implementation detail an operator never has to
think about (AGENTS.md §7) — including here. What an operator sets is **run
retention**: how long a finished run stays readable before OrkStack retires
it and reclaims its run-scoped storage (logs, attempt records, snapshots,
completion commits; the archived run record itself is kept).
There are two knobs, and they compose:

- **A deployment maximum** (`orkctl admin retention get|set <duration>`,
  `SystemService.GetRetentionPolicy`/`UpdateRetentionPolicy`): the ceiling no
  namespace may exceed, and what a namespace that sets nothing inherits.
  Stored at `metadata/settings/retention-policy.json` (not a live cluster
  read), so any replica answers the same.
- **A run retention per namespace**
  (`orkctl namespace create|update --run-retention <duration>`,
  `orkstack.v1.Namespace.run_retention`): how long THAT namespace's finished
  runs are kept. Unset inherits the deployment maximum. Setting one above the
  current maximum is refused with `INVALID_ARGUMENT`, naming both values;
  lowering the maximum below a namespace's explicit value is refused with
  `FAILED_PRECONDITION`, naming that namespace — lower it first.

Retention counts from when a run **finished**, never from when it was
submitted: a run that executed for two days under a 72h retention is readable
for 72h after it ended, not 72h after it started.

**Enforcement needs `ORK_CLEANUP_ENABLED=true`** (§1, "Retention cleanup and
bucket lifecycle rules"): the cleanup worker is what actually retires a run at its
namespace's own retention. A deployment that never enables it keeps every run
for the deployment maximum plus the enforcement margin
(`ORK_CLEANUP_RETENTION_BUFFER`) regardless of what any namespace asks for —
`orkctl admin retention get` and the Admin UI both say so plainly
(`namespace retention: not enforced`).

Internally — never exposed to an operator — OrkStack keeps the single
Temporal namespace behind the deployment (`internal/engine/router.go`'s
`SingleRouter`) at a retention TTL of `maximum + margin`, strictly above every
namespace's own retention, so that TTL can never be what actually retires a
run. Where the maximum is shorter than an idempotency key's life
(`ORK_IDEMPOTENCY_TTL` plus five minutes), the key's life takes its place, so
a retry under a key always finds a finished run (§5, "Ops notes", idempotency keys). The cleanup worker retires runs itself, explicitly, ahead of that TTL;
the TTL is purely a backstop for worker downtime or a large backlog. See
`internal/archive/retention.go` (`RetentionController`) and the cleanup
worker's own doc comment (`internal/archive/cleanup.go`) for the mechanism.

`<duration>` uses Go's `time.ParseDuration` syntax (`168h`, `24h30m`, …), the
same flavour every `ORK_*_TTL`/`ORK_*_INTERVAL` variable in the table above
uses. A zero or negative duration is refused locally, before any request
leaves the process. Lowering the maximum first reads the one in force, states
what the next cleanup pass removes (every finished run older than the new
maximum, in a namespace without its own run retention, loses its logs,
attempt records, snapshots and commits) and asks for confirmation; a script
passes `--yes`. Raising it asks nothing:

```
$ orkctl admin retention get
maximum run retention:  72h0m0s
namespace retention:    not enforced (ORK_CLEANUP_ENABLED=false: every run is kept
                        for the maximum plus the enforcement margin)

Each namespace may keep runs for less — see `orkctl namespace update
--run-retention`.

$ orkctl admin retention set 168h
maximum run retention:  168h0m0s
namespace retention:    not enforced (ORK_CLEANUP_ENABLED=false: every run is kept
                        for the maximum plus the enforcement margin)

Each namespace may keep runs for less — see `orkctl namespace update
--run-retention`.

$ orkctl namespace update payments --run-retention 24h
Updated namespace payments
Name:           payments
...
Run retention:  24h0m0s
```

The same reads and writes are the UI's Admin → Retention page
(`ui/src/routes/admin/retention`) for the deployment maximum, and the Admin →
Namespaces page for each namespace's own value — the ceiling sits apart from
`/admin/namespaces` because it bounds all of them, not because it belongs to
one. The page's field starts at the maximum in force. Raising it applies at
once; lowering it opens a confirmation that names the current and the new
maximum and what the next cleanup pass reclaims (the logs, attempt records,
snapshots and commits of finished runs older than the new value, in every
namespace without a run retention of its own), and it applies only once the
new value is typed into it. Cancel sends nothing.

**First boot.** With no stored policy, the engine stores the cluster's
current retention TTL (72h on a fresh cluster) as the maximum, unchanged —
nobody is opted into shorter retention by upgrading — then raises the
underlying TTL by the margin. It must store the value rather than re-derive
it each boot, or every restart would raise the TTL by another margin.
Enabling `ORK_CLEANUP_ENABLED` for the first time moves retirement from the
backstop TTL to the moment each run crosses its own namespace's retention:
sooner, by up to the margin.

### Secrets on a shared pool

A task names a secret by its `source:` (`env:NAME` or `file:/path`), and the
Orker that runs it resolves that name from its own environment or
filesystem. On a pool several namespaces share, bound those names in two
places; a source must pass **both**:

- **The operator's floor, per Orker:** `orker.secret_allow` /
  `ORK_ORKER_SECRET_ALLOW`, comma-separated `scheme:pattern` entries such as
  `env:SANDBOX_*,file:/etc/orkstack/secrets/sandbox/*`. It is checked by the
  process that reads the value, at dispatch, before the image is pulled; a
  source outside it fails the task `SECRET_NOT_PERMITTED` (a
  `ContractViolation`, never retried). Empty resolves every source of an
  allowed scheme except the Orker's own (below), and the Orker logs a warning
  at boot that says so. A malformed entry, one naming a scheme outside
  `orker.secret_schemes`, or one that can match only the Orker's own sources
  stops the Orker at boot.
- **The tenant's list, per namespace:** `orkctl namespace update NAME
  --allow-secret 'env:SANDBOX_*'` (or Admin → Namespaces). It is enforced by
  the engine at validate and create, as an issue on
  `tasks[i].secrets[j].source`, and again at every submit — `run submit`,
  `run again`, the UI, a trigger invoke, a schedule fire — before a run id is
  minted, so a definition created before the list existed is refused at its
  next submit. It is never retroactive: a run already accepted finishes on
  the definition it pinned; stop one with `orkctl run cancel`. Empty (or
  `--clear-allowed-secrets`) means unrestricted. The list never travels to
  the Orker: a list handed to the Orker by its caller would be no check on
  the caller, and the engine's submit gate is the one no client bypasses.

**The Orker's own sources are never admitted.** Whatever the floor says, empty
or `env:*`, an Orker refuses as a task's source what belongs to it: its
`ORK_*` and `OTEL_*` settings, its proxy settings and the container CLI's
(registry credential helpers' `AWS_*`, `AZURE_*`, `CLOUDSDK_*` and
`GOOGLE_APPLICATION_CREDENTIALS` among them), `/proc`, `/dev`, its container's
credentials under `/run/secrets` and `/var/run/secrets`, its work root, its
configuration file and each file that reads, its telemetry sinks' header
sources, the container engine's state (wherever the engine reports keeping it
at boot), and the credential files its settings name. The work root is the
temp directory when `orker.workdir` is unset, so there a `file:/tmp/…` source
is refused and a floor entry under `/tmp` stops the Orker at boot, as one
under a data root the engine reports does. A `file:` source must also be a
plain absolute path, with no `..`, `.` or empty segment, of at most 4096
bytes, under any floor. A task that names one fails `SECRET_NOT_PERMITTED`
where the floor is checked: after the commit check and a cached task's memo
step, so a result already committed or a memo hit is still reused, and before
its image is pulled. A value a task needs goes under a source of the task's
own, such as a file in a directory the floor names, or a variable the floor
names. [SECURITY_MODEL.md](SECURITY_MODEL.md), "The Orker's own sources",
lists each one and why.

A namespace can therefore only ever narrow what its Orkers permit. The grammar
is deliberately small: a literal scheme, and `*` as the one wildcard, which
never crosses `/`; `?`, `[…]` and `\` are ordinary characters. A `file:`
source with a `..`, `.` or empty segment is refused outright rather than
normalized, so `file:/etc/orkstack/secrets/sandbox/../payments/db` never sits
inside `file:/etc/orkstack/secrets/sandbox/*`. The policy bounds the NAME a
tenant may write. A symbolic link under a tenant's directory is a grant the
operator made, and the Orker reads it where it leads, unless it leads to or
through one of the Orker's own files or directories, which is refused as the
Orker's own name is — judged against what those are when the task's secret is
resolved, so a Kubernetes update of the Orker's own mounted configuration is
seen at once. Nothing here stores, logs or compares a secret value; a refusal
carries the source string and what refused it, never a value.

During a rolling upgrade the namespace list is enforced only by engine
replicas that know it; the Orker floor is unaffected by the rollout.

### Trust zones: a deployment per zone

Every Orker of a deployment holds an object-storage credential that writes
results: commits, memos, artifacts and committed values. A credential that
writes one namespace's results writes every namespace's, because they share
one bucket. A stolen Orker of any pool can therefore plant a `commit.json`, a
memo or an artifact that a task of another namespace adopts or stages. An
Orker's Temporal credential can also poll any pool. Namespaces and pools are
how teams share one deployment. They are not a security boundary between
them.

**Give each trust zone a deployment of its own**: production and development,
or two tenants that must not reach each other. Each zone gets:

- its own bucket or object store, with its own credentials for engines and
  Orkers (`storage.s3.bucket`, and the credentials of "The object store's
  credentials", §1);
- its own Temporal namespace (`temporal.namespace`) and, where the cluster
  supports it, a Temporal credential limited to that namespace;
- its own engines and its own Orkers, which no other zone's runs reach.

One deployment always holds one bucket; OrkStack does not split a deployment
across stores.

**Inside a deployment, name what each Orker serves.** `orker.namespaces` /
`ORK_ORKER_NAMESPACES` lists the namespaces an Orker runs tasks of, e.g.
`ORK_ORKER_NAMESPACES=payments,billing`. A task of any other namespace fails
`NAMESPACE_NOT_SERVED`, a `ContractViolation` that is never retried, before
the Orker writes a log line, claims an attempt or reads anything of it, an
existing commit included. A commit or a memo of a namespace the list does not
name is never read or written, whatever the task's input says, and a memo whose
source is not a commit of the task's own namespace, by its key, is a miss
before the source is read. Such a miss is `MEMO_MISMATCH` or
`SOURCE_COMMIT_MISMATCH`, and its detail names the guard. A fan-out over an
artifact's lines of such a namespace fails `EACH_EXPANSION_FAILED`, naming
`NAMESPACE_NOT_SERVED`, before its source is read, and an item reads only the
line index its own run and task wrote. (A source is an artifact, which, like
every artifact, belongs to no namespace.) Empty, the
default, serves every namespace, and the Orker logs that at boot. Every Orker of a pool sets the same list
("Every Orker of a pool has the same settings" in §1). Bound the namespaces
that may use the pool to the same list, with their `allowed_pools`, so a
refusal never reaches a run. Until submit asks Orkers about it, a run whose
pool's Orkers do not serve its namespace is accepted and its first task fails.

The list is a guard for honest Orkers, not a boundary. It keeps an Orker from
running another team's task when routing is wrong: a namespace allowed a pool
it should not use, or a pool shared by mistake. It does not stop a stolen
credential, whose holder does not run the guard. Artifacts, committed values,
task logs and attempt records carry no namespace in their keys, so the guard
cannot scope them, and a bucket policy cannot either. A deployment per zone
remains the boundary.

A pin of a run whose namespace its host does not serve still opens, because
opening a pin names no namespace, and its first member is then refused, which
fails the pin and its run. Until then the pin holds one of the host's pin
slots.

### Image supply-chain policy

By default any `uses:` a document names is pulled and run: the engine pins it
to a digest at create, which answers "did the image change under us?" and
never "should this image run here at all?". Two halves bound that, and an
image must pass both:

- **The deployment floor:** `orkctl admin image-policy set` (or Admin →
  Image policy), one document at `metadata/settings/image-policy.json`.
  `--require-digest` refuses a `uses:` written as a mutable tag — a catalog
  name (`uses: shell`) is exempt, because the catalog is the operator's own
  configuration; write the catalog's references with digests if that matters.
  `--allowed-registry PREFIX` (repeatable) bounds the resolved
  `{registry}/{repository}` to literal prefixes matched on `/` boundaries
  (`ghcr.io/acme/` matches `ghcr.io/acme/migrate`, never
  `ghcr.io/acmeevil/…`); a list that would exclude a catalog activity is
  refused. `--signing-key NAME=cosign.pub` registers a cosign PUBLIC key by
  name (ECDSA P-256; OrkStack never holds a private key). Empty — the state of
  every deployment until an operator writes one — permits everything.
- **The tenant's tightening, per namespace:** `orkctl namespace update NAME
  --require-signed-by cosign:KEY` requires every image executed in the
  namespace to carry a valid cosign signature by that key. A namespace can
  tighten the floor and has no field with which to loosen it. A key a
  namespace names cannot be removed from the floor until the namespace is
  cleared (`--clear-require-signed-by`).

The policy is checked at three doors: at validate and create (an issue on
`tasks[i].uses`), at every submit — `run submit`, `run again`, the UI, a
trigger invoke, a schedule fire — before a run id is minted (`failed_precondition`, so a
definition stored before the policy tightened is refused at its next
submit), and by the Orker before it builds a workspace or pulls, against the
policy the run pinned at submit. A run keeps the policy **and the key** it
was submitted under: tightening the floor, moving a namespace's signer or
rotating a key never reaches a run already accepted; stop one with `orkctl
run cancel`. A committed attempt is adopted without being judged again.

Verification is one fixed scheme — key-based cosign signatures, ECDSA P-256,
over the image's digest; no keyless signing, transparency log, attestation or
policy language. It reads both layouts cosign stores a key-based signature
in: the legacy one, a manifest tagged `sha256-<hex>.sig` whose layers are
simple-signing payloads (cosign 2's default, and how OrkStack v0.1.0's images
are signed), and cosign 3's default, a Sigstore bundle stored as an OCI
referrer of the image, whose DSSE envelope signs an in-toto statement naming
the digest. A referrer is found through the registry's referrers API, or,
on a registry without it (ghcr.io, `registry:3`), under the referrers tag
`sha256-<hex>`, as cosign looks. A bundle's transparency-log entries, if it
has any, are not read: the key is the trust root. The Orker verifies the
signature itself, never taking a caller's word that it was checked, with its
own registry client: `orker.registry_auth_file` /
`ORK_ORKER_REGISTRY_AUTH_FILE` is a docker `config.json` used only for the
signature's manifest, referrers and blob GETs (empty is anonymous, which
public registries allow); the engine uses `ORK_REGISTRY_AUTH_FILE` for the
same GETs at create. A registry that cannot
be asked is never a pass: `unavailable` at create and submit, and a retried
`IMAGE_SIGNATURE_UNAVAILABLE` at the Orker. A missing signature is
`IMAGE_NOT_SIGNED`, a signature by another key or over another digest
`IMAGE_SIGNATURE_INVALID`, an image outside the floor `IMAGE_NOT_PERMITTED`
— all three `ContractViolation`, never retried.

Signing an image with the `cosign` CLI. Any cosign signs in a layout OrkStack
reads: cosign 2 in the legacy one, cosign 3 in the bundle. Both also record
the signature in Sigstore's public transparency log by default, which
OrkStack never reads. cosign 3 keeps it out under a signing config that
names no service, which is how OrkStack's own release signs
([`deploy/cosign-signing-config.json`](../deploy/cosign-signing-config.json),
what `cosign signing-config create` writes with no flags); cosign 2 keeps it
out with `--tlog-upload=false`. Leave either out to record the signature in
the log. An engine or Orker of OrkStack v0.1.0 reads only the legacy layout
and finds no signature in a bundle (`IMAGE_NOT_SIGNED`).

```bash
cosign generate-key-pair                                  # cosign.key, cosign.pub
cosign signing-config create --out signing-config.json    # names no service
cosign sign --key cosign.key --signing-config signing-config.json ghcr.io/acme/migrate@sha256:<digest>
orkctl admin image-policy set --signing-key release=cosign.pub
orkctl namespace update prod_payments --require-signed-by cosign:release
```

**OrkStack's own images.** Each release signs every image it publishes to
`ghcr.io/orkstack`, by digest, and its `SHA256SUMS`, with one key. Its public
half is [`deploy/cosign.pub`](../deploy/cosign.pub), and each GitHub release
attaches the same file as `cosign.pub`; take it from the repository at the
release's tag rather than from the release it vouches for. Register it like
any other key:

```bash
orkctl admin image-policy set --signing-key orkstack=cosign.pub
orkctl namespace update ops --require-signed-by cosign:orkstack
```

A namespace names one signer, so `cosign:orkstack` suits a namespace whose
tasks use only the first-party activities. A namespace that also runs your own
images needs every image signed by one key: verify the first-party images you
use, copy them into your registry, and sign them with yours. To check an image
or the binaries by hand:

```bash
cosign verify --key cosign.pub --insecure-ignore-tlog=true ghcr.io/orkstack/ork@sha256:<digest>
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true --bundle SHA256SUMS.sigstore.json SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
```

Each release's page ends with these commands for each of its images, by
digest. The release records nothing in a public transparency log: the key is
the trust root, and `--insecure-ignore-tlog=true` tells cosign so (it prints a
warning). `SHA256SUMS.sigstore.json` is cosign's bundle of the checksum
signature; `SHA256SUMS.sig`, beside it, is the same signature alone, so
without cosign `openssl dgst -sha256 -verify cosign.pub -signature <(base64 -d
SHA256SUMS.sig) SHA256SUMS` checks it. v0.1.0 attaches only `SHA256SUMS.sig`:
verify its checksums with `--signature SHA256SUMS.sig` in place of `--bundle`
(cosign 3.1 warns that the flag is deprecated) or with openssl.

To rotate a key without a gap, add the new key under a new name, re-sign,
move each namespace's `--require-signed-by`, then `--remove-signing-key` the
old name. During a rolling upgrade the policy is enforced only by engine
replicas that know it, and a run submitted through an older replica carries
no policy for the Orker to check; the window is the rollout.
Every image digest that ever ran is already recorded per attempt
(`orkctl run attempts`, the `TaskAttempt.image` of each attempt record) —
that is the audit read, and nothing new is written for it.

---

### The paused-run index

A paused run (`orkctl run pause`) records its pause in the cluster's
`OrkflowRunPaused` keyword search attribute, which every engine registers at
boot (`task.EnsureRunPausedSearchAttribute`; the boot line reports
`run_paused_index=true`). A run records it only when submit found it usable
(the run's plan pins that answer), and with it a memo field holding when its
own pause ends. While it is set, `run list` shows the run as `PAUSED`, and
`--filter status=PAUSED` selects it: a visibility predicate over live runs
AND the attribute. `--filter status=RUNNING` then leaves paused runs out. A
run that ends while paused keeps the attribute on its closed record, so only a
live record reads as paused.

Where the cluster refuses the attribute, runs still pause, and `run get`, the
event stream and the run page show the pause exactly; but list rows show a
paused run as `RUNNING`, and `status=PAUSED` is refused
(`PAUSED_FILTER_UNAVAILABLE`) rather than answered with an empty list. Lists
are eventually consistent: a row can lag the run's `RUN_PAUSED` and
`RUN_UNPAUSED` events by the visibility store's delay. Removing the attribute
while runs are open is covered in `docs/LIMITATIONS.md` ("Paused-run index").

### A run that pauses new tasks

Two things make a run hold NEW tasks — never running ones — exactly as a
saturated pool would:

- **The in-flight cap** (`engine.run_max_in_flight`, 500 by default): a run
  keeps at most that many activities, fan-out items, child runs and pins
  pending, and starts more as they finish. It never holds while nothing is in
  flight, and an open pin's own needs are exempt below an absolute 1,900, so it
  can never stall a run. Without it, a run above the cluster's 2,000 pending
  activities per execution would fail every workflow task — stuck. A run that
  keeps more than 500 activities pending at once now waits at 500.

A run does not wait for each task's `TASK_SCHEDULED` and `TASK_STARTED`
publishes before dispatching the next task: it leaves at most 32 publishes
outstanding and sends at most 1 MiB of task input per workflow task (a
fan-out's items have their own 2 MiB, so one workflow task stays under 3 MiB),
both pinned in its plan at submit, and every publish is still awaited before
the run ends or carries on. An outstanding publish keeps 5 events back from
the history limit (its start, its completion and a workflow task to collect
it), pinned too, and a completed one keeps none. A stage of 300 tasks that start together reaches its
cap in seconds; it took about a minute when each publish was awaited, two
cluster round trips per task.
- **Carrying on into a fresh history** (`engine.continuation.*`, on by
  default). Past its budget (8,192 events or 8 MiB of growth)
  a run carries on at its next moment with nothing running — the usual case
  for chains, staged DAGs and runs parked on awaits, which never pause. A run
  with no such moment (a fan-out that keeps refilling) holds new tasks once its
  history plus what its failure path would still need reaches 60% of the
  cluster's limit, for as long as the running work takes — bounded by that
  work's own timeouts, never by a clock of its own — then carries on. An open
  pin whose remaining work waits on an await makes the hold give up (the run
  tries again after more growth). A run that can never reach such a moment
  stops `RUN_HISTORY_LIMIT` before the cluster's limit, its message naming the
  pin and the await or the size of its saved state.

A run's record says when it is holding work back: `Run.dispatch_hold` is
`RUN_DISPATCH_HOLD_IN_FLIGHT_CAP` while tasks wait `PENDING` behind its in-flight
cap and `RUN_DISPATCH_HOLD_CARRYING_ON` while it starts nothing new so it can
carry on, as of its last event, and unset while nothing waits, while it is
paused and once it has finished. Each task or item it holds back that could
otherwise start says so in its `pending_reason` (`held: the run is at its
in-flight limit`, `held: the run is carrying on`); one that still waits on
its needs does not. While a run is paused, by its own pause or its
parent's, a task or item an interruption put back says `held: the run is
paused`, with `(its wait to run again ends at <time>)` while that wait is
ahead, since it starts again only once the run is unpaused; every other task
keeps its own reason.

How to read it: the engine logs `run reached its in-flight cap`, `run will
carry on into a fresh history at its next idle point`, `run pausing new tasks
so it can carry on into a fresh history`, `run resumed new tasks: it cannot
reach a moment with nothing running`, `run carried on into a fresh history`
(with `hold_seconds`) and `run restored its saved state`, each once per
decision with `run_id`, `history_events`, `history_bytes` and `in_flight`
(the first also with `reserve_events` and `hold_line_events`: what the run's
failure path still needs and the line its history plus that reserve must
reach before it pauses, so a run that never pauses shows how far off it was);
the `ork.run.continuation*` metrics (§7); and `orkctl run inspect`, which
shows a held task with no attempt. A composed child that awaits for days holds
its parent's new tasks for that long if the parent pauses meanwhile.

### Task ceiling and the flat-stage bound

`engine.orkflow_max_tasks` (§1) is 4,000 by default: the largest size, of 4,000,
3,000 and 2,000, at which the task soak's every shape — a flat stage of long
and of short tasks, a staged DAG of 250 lanes and deep lanes of at most 380
tasks, all plain tasks with small outputs — met every threshold below. What
"measured" covers is exactly that list; nothing else is promised at 4,000:

- each generation's peak history under 80% of the cluster's limits, events
  and bytes; peak pending within the in-flight cap; snapshot bytes written
  under 1 GB per run; the archive identical to the stream;
- every generation replaying within 30 s with the deadlock detector on, and
  no live deadlock-detector trip;
- the closed form's per-task costs (below) and each generation's peak of
  history plus reserve within its prediction;
- `GetRun` p95 within 2 s live and from the archive, and the whole event
  stream (`Events(0)`) within 30 s, in every shape;
- the run page of a flat run at 4,000 tasks interactive within 7.5 s while it
  runs and within 5 s once it has finished.

These measurements come from the task soak, which runs in the nightly and
pre-release proofs, not in every merge proof (docs/PROOFS.md).

The read path measured is `GetRun`, the event stream and the run page. Two
other readers of the same snapshot are not thresholded: a `ListRuns` page of
archived runs reads one whole archive body per listed run (several MB at
4,000 tasks), and a webhook body carries every task row.

Above 4,000 a deployment runs unmeasured, and the boot warns (`engine.orkflow_max_tasks
(ORK_ORKFLOW_MAX_TASKS=…) is above the largest size measured (4,000): this
deployment runs unmeasured`): building a run's state, a pass's workflow code,
snapshot traffic, `GetRun` and the run page are then unmeasured. The first two
run under the 1 s deadlock detector, and a trip there is a stuck run; the last
two may be slow.

**The flat-stage bound.** Independently of the measured size, a run's shape
and the deployment's settings bound how many plain tasks it may declare
before its first history can reach the history guard (`RUN_HISTORY_LIMIT`,
§1 `engine.history.*`). A generation cannot carry on until it has grown by
its budget, and until its hold starts nothing stops it dispatching, so the
first generation is the worst. With L the cluster's event limit, F, p and f
the reserve's fixed, per-pending and per-in-flight terms (96, 8 and 16), G the
continuation budget's events (8,192), B a generation's base — the bootstrap's
worst case (`RestoreHistoryBound`, 1,478 at the defaults, because generation 0
too reads its definition from the store) plus 24 for generation 0's own start
— and d, c and u the measured events of one plain task's
dispatch, completion (12) and the part of a completion recorded when it
lands before the run collects it (5). A run publishes a plain task's
`TASK_SCHEDULED` and `TASK_STARTED` without waiting for them, at most P = 32
outstanding (the window a run pins). Each outstanding publish is reserved
e = 5 events, the history it can still append: its start and the event that
closes it, and a workflow task of its own to collect it. A publish that has
completed is no longer counted. A dispatch records
between d₀ = 8 events (the snapshot marker, the task's scheduling event and
its two publishes) and d₁ = 14 (each publish waking a workflow task of its
own, the cost before the detached path). X is the least over that range,
because a cheaper dispatch puts more tasks in flight before the budget is
due:

```
r₁ = d + f − p             a dispatch: history plus reserve (22 at d₁)
r₂ = d + c − p             a completion and the dispatch it unblocks
Δ(W) = (r₁ + u)·⌈G/d⌉ + P·e                          when d·W ≥ G
Δ(W) = r₁·W + r₂·⌈(G − d·W)/(d + c)⌉ + u·W + P·e     otherwise
X(W) = min over d₀ ≤ d ≤ d₁ of ⌊(L − 1 − B − F − Δ(W)) / p⌋
```

W is the most tasks the shape keeps in flight (at most `engine.run_max_in_flight`).
The u term is the landings: the run dispatches every ready task in one pass
and collects completions only afterwards, so with short tasks every running
task's completion can land, uncollected, during the last dispatch before the
budget is due. At the defaults:

| Shape | W | binding d | Δ(W) | X |
|---|---|---|---|---|
| flat: every task needs nothing | 500 | 14 | 14,488 | **4,389** |
| flat, `engine.run_max_in_flight` 1,000 | 1,000 | 8 | 21,280 | 3,540 |
| staged: 250 lanes | 250 | 14 | 10,168 | 4,929 |
| deep: lanes of at most 380 | 15 | 14 | 6,091 | 5,438 |
| one chain | 1 | 14 | 5,857 | 5,468 (but rule 44 and `INPUT_TOO_LARGE` bound a chain far sooner) |

X never rises with W, so the flat stage at the in-flight cap binds: X is 4,389
at the defaults. A wider cap lowers it: `engine.run_max_in_flight` above about
700 puts X below the 4,000 default of `engine.orkflow_max_tasks`, and the boot
warns. It moves with the other settings too: `engine.continuation.events` at
its maximum `max_events/4` (12,800) gives 3,988; `engine.run_max_in_flight`
300 gives 4,821; `engine.continuation.restore_timeout` at 8 h gives 3,207.
The boot computes X
for the configured settings and warns when `engine.orkflow_max_tasks` is above
it, naming `engine.history.max_events`, `engine.continuation.events`,
`engine.continuation.bytes`, `engine.continuation.restore_timeout` and
`engine.run_max_in_flight`.

A run whose results the engine records (docs/TASK_IDENTITY.md) has two terms
more, both of R = 32 events, what one read or write of a record that the store
does not answer can add to the run's history. F gains R, for the one record
a child run of this kind writes at its end, so its X(W) loses R/p, 4 tasks;
and each open await reserves 24 + 2R + 8 = 96 events in place of 24, its
deadline's two reads and the two timers they share. A read a run makes because it was told of an
answer is in neither: the guard is asked before it is made.

With payload encryption on (`payload_encryption.enabled`,
[PAYLOAD_ENCRYPTION.md](./PAYLOAD_ENCRYPTION.md)) each payload of a run's
history is up to 512 bytes larger, so the bytes form binds: every byte figure
of the reserve grows by 512 bytes for each payload it covers (a result, or a
failure sealed at each of four levels of its causes, is 2,560 bytes more),
and each dispatch's input by 512. The boot then quotes X as the lesser of the
events form and that bytes form: 2,706 for a flat stage at the defaults,
derived, not measured, so the default 4,000 warns. No encrypted run has been
measured yet: the reduced-ceiling run, at 2,500 tasks, is to measure one once
a namespace can encrypt its runs. Above 2,500 the boot warns that the
deployment runs unmeasured until the task soak has run encrypted.

What X does not cover: it counts plain tasks only — awaits (24 reserved each,
96 in a run whose results the engine records, outside the in-flight cap), pins,
fan-outs, composed tasks and failure handlers keep more back and trip the guard
far below X; and it is a bound in
events only. The bytes form of the same arithmetic is derived, not measured,
and above the events form at the defaults (about 5,990 for 16 KiB dispatches
in a flat stage, 8,350 for 256 KiB in a deep one, each dispatch charged its
run context's 512 B besides its input). A run within X can still stop,
explicitly, on history bytes, on its saved state's size (a saved state holds
every task's inline output: at 4,000 tasks it fits 8 MiB while tasks average
about 2,368 bytes of inline values or less), or on large inline outputs. X is a
size to stay within, never a promise that a run of that size completes.

### Engine capabilities and the fleet check

Some runs need an engine newer than the one that could otherwise decide
them: an `ork` process of an older release would compute that run's commands
differently, and the first newer process to replay its history would fail it
— a stuck run. Before such a run starts, the submit asks the cluster which
processes could decide it, and refuses while any of them is too old.

- **What each process advertises.** Every `ork` process polls Temporal with
  its SDK identity followed by ` ork-caps=<list>`, for example
  `48213@engine-2@ ork-caps=each-items-10k,definition-ref,snapshot-overlay,webhook-by-id,run-timeout,run-pause,concurrency-1`, as
  `temporal task-queue describe --task-queue ork-tasks` shows it. The run
  worker and the projection worker share the process's client, so both carry
  it. The releases page still counts one process per identity. After the
  capabilities come `key=value` tokens that describe the engine (its mode,
  claim life, deployment, build and configuration digests), which a
  capability check never matches; every process also polls `ork-engines`,
  the engines' presence channel, with the same identity
  ([AUTHENTICATION.md](AUTHENTICATION.md), "Every engine enforces").
- **Which pollers a submit checks.** The engine channel's fresh pollers of
  this deployment that a run started now can land on: under versioning, the
  current build's (the unversioned processes when no current version is set)
  and the ramping build's; on an unversioned fleet, every process. A build
  that keeps polling only to drain its pinned runs blocks nothing — it never
  decides a run started now. Another deployment's engine sharing the
  namespace is ignored.
- **Which capabilities exist.** `each-items-10k`: a run tree in which some
  run declares more than 1,000 fan-out items (`engine.each_max_items`, §1).
  `definition-ref`: a top-level run whose planned definition is over the
  256 KiB a start may carry, with `engine.definition_by_reference` on (§1).
  `snapshot-overlay`: a run tree in which some run declares more than 256
  rows, with `engine.snapshot_overlays` on (§1); it also checks every process
  polling `ork-engine-events`, and never refuses — a tree it cannot be sure of
  writes full snapshots (§5, "Snapshot overlays"). `run-timeout`: a run tree
  in which some run's Orkflow declares a run timeout (`timeout:`,
  `docs/DSL.md` "Run timeout"). `run-template-roots`: a run tree in which
  some run's Orkflow reads `.run` in a template the engine renders — a
  `condition:`, a composed task's `with:` or its `outputs:` (`docs/DSL.md`,
  "The run and the task"); a `.run` or `.task` read in a `with:` an Orker
  renders asks nothing. Only such a submit — a
  direct submit, a trigger or a schedule fire — reads the poller list, once,
  never cached. `webhook-by-id`: an engine that reads a webhook delivery's URL
  from the registry; it checks the same pollers as `snapshot-overlay` and
  never refuses — while a process lacks it, deliveries carry their URL in the
  cluster, as before ([WEBHOOKS.md](WEBHOOKS.md), "What the cluster holds").
  Queuing a delivery reads the poller list at most once every 30 s, and the
  answer decides every delivery queued meanwhile; until the list has been
  read once, each delivery reads it. A delivery queued without its URL
  whose attempts reach a process of an older release — one that joined
  within those 30 s, as in a rollback, or while the list could not be read —
  fails each attempt and settles failed: send it again with
  `orkctl webhook redeliver`. Before rolling back below the release that
  added `webhook-by-id`, wait for deliveries in flight to settle.
  `run-pause`: `orkctl run pause` and `run unpause` (`PauseRun`,
  `UnpauseRun`) read the same pollers a submit does, once per request, and
  refuse `FAILED_PRECONDITION` while any of them lacks it, because an older
  release would record the request and never apply it, or drop a pause at
  its next continuation.
  `concurrency-1`: a run whose Orkflow declares a concurrency limit
  (`concurrency:`, `docs/DSL.md` "Concurrency limits"); a submit refuses it
  `CONCURRENCY_UNSUPPORTED` (`cause=fleet`) while a process lacks it, and
  `cause=index` when the cluster does not index the limit's attributes.
- **What a refused submit says.** `FAILED_PRECONDITION`, naming the Orkflow,
  how many items it declares and how many engine processes run a release
  that cannot run them ("2 engine processes … finish the rollout first") —
  a count, never an identity, because identities carry host names; for a
  definition too large to start, today's 256 KiB refusal followed by "2
  engine processes run a release that cannot yet read a definition this
  large"; for a run timeout, "orkflow … declares a run timeout; 1 engine
  process runs a release that cannot enforce a run timeout; finish the
  rollout first". The identities are in the engine's own `missing_capability`
  warning (`identities`).
- **The reader side.** An older process can still serve API requests while
  a rollout drains, and cannot read a definition passed by reference. Roll
  out from a release that has the setting (it is on by default only in the
  release after the one that first had it), or turn
  `engine.definition_by_reference` off until every replica runs it (§1).
- **Fail closed.** A poller list that cannot be read refuses the submit
  `UNAVAILABLE`; ask again once the cluster answers.

### Snapshot overlays

With `engine.snapshot_overlays` on (§1), every event of a run that declares
more than 256 rows, except its last, names a `{seq}.ovl` overlay instead of a
full `{seq}.pb` snapshot (`docs/STORAGE.md`): the run's header and the rows
that differ from the last full snapshot it wrote, which the overlay names by
URI and by the SHA-256 of its bytes. A reader takes at most two reads — the
overlay and its base — and verifies the base against that digest.

- **The base cache.** Each `ork` process keeps the full snapshots overlays are
  written against in one cache, shared by the run worker that writes them,
  the projection worker and the read API: at most 8 bases or 128 MiB of
  snapshot bytes, least recently used first out. The writer caches every full
  snapshot it writes, so its own overlays read nothing. A process serving
  more large runs at once than the cache holds takes the miss path for each:
  every overlay write and every projection of an event re-reads its base
  (several MiB for a run of thousands of rows) besides the overlay, so the
  write traffic still drops while read traffic can rise above one full read
  per event. At the 4,000-task ceiling a saved state averages about 2,368 B
  per task, so a base is about 9.5 MB; the 8-entry cap therefore binds before
  the 128 MiB one, and at most eight large runs' bases stay cached per engine
  replica. The saving quoted for overlays — snapshot bytes written for a
  1,000-task run falling about tenfold — is for a cache that holds the run's
  base; plan engine memory for the decoded bases (a few times their bytes).
  That figure comes from the overlay bytes test at 1,000 tasks, which runs in
  the nightly and pre-release proofs, not in every merge proof
  (docs/PROOFS.md).
- **The fleet check.** Overlays are written only by runs whose submit found
  every `ork` process polling `ork-engine-events` — every one, whatever its
  build, because that channel is unversioned and any process may project any
  run's event — and every process of a build that new runs start on,
  advertising `snapshot-overlay` (§5, "Engine capabilities and the fleet
  check"). Otherwise new runs write full snapshots, never a refusal, and the
  engine logs "new runs write full snapshots, not overlays" with the
  `identities` lacking it, at most once a minute per process. Under
  versioning that keeps overlays off until the older build's processes are
  decommissioned, not merely drained. Only a submit whose run tree has a run
  over 256 rows reads the poller list, twice (the engine and projection
  channels).
- **The writer's base check.** Before every overlay, on a cache hit too, the
  writer asks the base's version in the store — `HeadObject`'s ETag on S3,
  the file's SHA-256 locally — under the smaller of 1 s and a quarter of the
  attempt's remaining deadline. A base whose version answers NotFound is
  dropped and a full snapshot written (`base_missing`); one whose version
  changed is dropped and a full snapshot written (`base_replaced`). Any
  other error, the bound included, or a cached entry with no version keeps
  today's overlay on the cached base, counted `base_check_failed{verdict}`
  (`timeout`, `no_version`, `store_refused`, `outage`) and logged at most
  once per run per 10 minutes. Run snapshots are marshalled deterministically
  (`proto.MarshalOptions{Deterministic: true}`), so a late write of the same
  state is byte-identical and keeps its version and digest. Plain `{seq}.pb`
  writes still overwrite, which a run reset on the cluster needs.
- **A lost or replaced base on read.** A live `GetRun` whose newest snapshot
  is missing or undecodable, or whose overlay base is gone or undecodable,
  falls back to the prior snapshot (or to no task rows), sets `read_losses`
  to say so, and counts `ork.engine.snapshot.degraded{cause, path}`. A base
  whose bytes changed under a live run (`base_changed`) degrades the same
  way and is logged at Error once per run; the writer's next overlay sees
  the new version and writes a full snapshot, so the run heals at its next
  event. Another run's base, or a base outside the run, stays fatal. A
  closed run tries its archive first, and only with no archive answers
  `RUN_STATE_UNREADABLE` (`Internal`) or, for a missing state, `Unavailable`
  ("this run has ended and its record is not archived yet; try again"). The
  run itself, its last snapshot and its archive are unaffected.
- **Never expire a `{seq}.pb` with a lifecycle rule while its run lives**:
  overlays name it (§1, "Retention cleanup and bucket lifecycle rules").

### Definitions passed by reference: the objects no run reads

With `engine.definition_by_reference` on (§1), a top-level run whose planned
definition is over the 256 KiB a start may carry has that definition written
under its own snapshot prefix (`continuations/000000-definition-{sha256}.pb.gz`,
`docs/STORAGE.md`) immediately before its start, and every history of the run
copies it in, sharing the one copy bound per history with the run's saved
state (`engine.continuation.bytes`; the definition takes at most a quarter of
it, compressed). Run cleanup reclaims it with the run's prefix. Three kinds of
such an object belong to no run that started, so no cleanup reaches them:

- the engine died between the write and the start;
- the cluster refused the run id as taken, and the submit started the run
  under a fresh id with its own copy;
- a schedule fire's preparation was retried after its write (only when the
  preparation's own result was lost), and minted a fresh id.

Each is at most a quarter of `engine.continuation.bytes` (2 MiB at the
default), never read, and immutable. A bucket lifecycle rule must never
expire `continuations/` (§1, "Retention cleanup and bucket lifecycle rules"),
so sweep them by hand when you want the space back: an object
`metadata/snapshots/{ns}/{run-id}/continuations/000000-definition-{sha256}.pb.gz`
whose run id `orkctl run get -n {ns} {run-id}` answers `NotFound` for, older
than the longest a submit takes (minutes), is one of these. The rule finds
the first and third kinds always, and the second when the run that held the
id belongs to another namespace. When that run belongs to the same
namespace, `orkctl run get` finds it, so the rule never names the object, and
none is needed: it lies under that run's own prefix, and that run's cleanup
reclaims it with the rest of the prefix. Never delete an object whose run id
`orkctl run get` finds — that run's own definition is stored the same way.

## 6. Replay safety across versions

A pinned run finishing on an old build is Temporal replaying an old history
against that build's code — fine by construction. The risk is the reverse:
current code meeting a history an older build wrote. That happens on a
rollback, on a versioning override, after any worker restart, and — the one
case a rollout cannot avoid — when a run that started unversioned upgrades onto
the first version (§3.5).

`internal/engine/replay_test.go` and `internal/engine/replay_payload_test.go`
guard it, together. Both read the same **committed** history
(`internal/engine/testdata/history/run-succeeded-v1.json`), recorded from a real
multi-task run by a versioned worker, and both run in `make test` with no
cluster.

**What the fixture is, exactly.** It was recorded by the commit that added it,
so on that day it was current code replaying its own command stream. It is a
frozen stream that AGES into a cross-version guard: every commit after that one
is measured against a build genuinely older than itself. It is not a recording
of any build you are running, and it cannot vouch for one (§3.5).

They catch different halves, and neither is enough alone:

| guard | what it compares | what it catches |
|---|---|---|
| `TestRunWorkflow_ReplaysCommittedV1History` | Temporal's own replayer: command types and their order | a reordered, added or deleted activity; a changed scheduling order |
| `TestCommittedHistory_CatchesAnEmitInsertedIntoTheStream` | the same replayer, run against a body with one extra emit — it must FAIL | the guard above going blind: it is the proof the fixture can reject an inserted command, on the day it is recorded rather than one change later |
| `TestGoldenHistory_ActivityPayloadsMatchWhatCurrentCodeSends` | the payloads, by re-executing the fixture's own input against the recorded ones | a changed `task.ExecuteTaskInput`, a renamed event type, a reworded message, a changed `Run` projection |
| `TestRunWorkflow_ReplaysCommittedJoinHistory` | the replayer against the join fixture (`run-join-v1.json`, `internal/dsl/testdata/orkflows/branch_and_recover.ork.yaml` with a failing `deploy`), plus the order the replay schedules tasks in | a changed join decision, a failure handler dispatched in a different place, a moved failing note or `RUN_FAILED` |
| `TestJoinHistory_ActivityPayloadsMatchWhatCurrentCodeSends` | the join fixture's payloads, re-executed from its own input | a changed `ExecuteTaskInput.join` or failed-need reference, a reworded skip, cancel or failing sentence |
| `TestJoinHistory_CatchesAHandlerOnTheRunContext` | the replayer, against a body that dispatches failure handlers on the run's own context — it must FAIL | the join guard going blind to where a handler's activities are scheduled |
| `TestCommittedFixtures_DeclareNoJoin` | every other fixture's `RunWorkflow` input | a fixture that declares `join:`, which would void the premise that no earlier history reaches a join branch |
| `TestCommittedHistory_LeanEventPathWithoutItsGateIsCaught` | the replayer, against `run-succeeded-v1.json` and `run-each-v1.json` with the lean event path forced on without its `lean-event-path` version check — it must FAIL | the gate going missing: those fixtures predate the version, so they replay only because it sends them down the old path |
| `TestRunWorkflow_ReplaysCommittedLeanHistories`, `TestLeanHistory_CatchesASnapshotWrittenForTaskStarted`, `TestLeanHistory_TaskStartedCarriesItsScheduledURI` | the lean-path fixtures (`run-succeeded-v2.json`, `run-each-v2.json`): the command stream, a body that writes `TASK_STARTED` its own snapshot again (it must FAIL), and the recorded URI reuse | a change to the lean event path itself (a missing fixture skips, and `ORK_REQUIRE_LEAN_FIXTURES=1` makes that a failure) |

**The lean event path is a versioned change.** A run that records the
`lean-event-path` version publishes a task's `TASK_STARTED` with the snapshot
its `TASK_SCHEDULED` just wrote (nothing changes between the two), and
publishes a fan-out's snapshot-less item events without waiting for each — at
most 32 outstanding, every one awaited before the run's terminal event. A run
started before that version carries no marker, so it keeps the old command
stream for its whole life, on any build. Events, their sequence numbers and
the stream a reader sees are the same on both paths.

The replayer never looks inside a payload: adding a field to
`task.ExecuteTaskInput` replays perfectly clean, and an Orker of the recorded
build would silently drop it. That is why the third guard exists.

**Continuing as new and the in-flight cap are versioned changes too.** A run
that crosses its continuation budget records the `continue-as-new` version
there, and a run the in-flight cap first holds records `run-in-flight-cap`;
both are asked lazily, so a history recorded before them replays their
`DefaultVersion` branch, and a later generation never asks a decision its
carry already holds. Every number that decides one of these commands — the
budget, the hold line, the chunk and batch sizes of the next history's read,
the restore policy, the cap, the publish window, what each outstanding
publish reserves and the per-workflow-task input budget — is pinned in the run's plan at submit, never read from a code
constant, so a release that changes a default moves only new runs. A run whose
plan pins the publish window records `task-publish-window` before its first
plain task's `TASK_SCHEDULED`; a plan from before it pins none and never asks.
A run records `emit-past-cancel` at its first event: from then on an
operator's cancel never stops the write or the publish of an event that
records what already happened (a task's outcome, the run's own end), and the
run announces no dispatch once it is canceled, so a task that finished as the
cancel arrived keeps its `TASK_SUCCEEDED` in the stream and the archive. A
history recorded before it has no marker and keeps its old commands.
The fixtures `run-continued-g0-v1.json` and `run-continued-g1-v1.json`
(one run recorded across a switch, with the three objects it wrote) and
`run-in-flight-cap-v1.json` guard them, each with its command, payload and
negative tests, and the `run-task-publish-window` and `run-emit-past-cancel`
pairs guard the publish window and the emit past a cancel with their command
and negative tests
(`internal/engine/testdata/history/README.md`); a carried
generation is replayed as the execution of the run's own workflow id, which
is where it reads its run id from.

**A definition passed by reference is a versioned change.** A run whose
plan names its definition by reference (§1, `engine.definition_by_reference`)
asks the `definition-by-reference` version once, in its first history, before
anything else, and every later history reads that decision from what the run
carried forward, never asking again; it then copies the definition into its
history in the pinned chunk and batch sizes of its continuation budget. A
history recorded by a build that ignored the plan field replays its
`DefaultVersion` branch: the start's stub has no tasks, and the run ends
`INVALID_ORKFLOW` as that build recorded. The fixture `run-definition-ref-v1.json`,
with the definition object its recording wrote, guards it with its command,
payload and negative tests (`internal/engine/testdata/history/README.md`).

**Snapshot overlays are a versioned change.** A run whose plan carries the
overlay policy (§1, `engine.snapshot_overlays`) and that declares more rows
than the policy's floor asks the `snapshot-overlay` version once, at its
first snapshot before its last event, and carries the decision forward; with
it, each such snapshot is written by the `WriteSnapshotOrOverlay` local
activity instead of `WriteSnapshot`, from either place a snapshot is written
(an event's own, and a fan-out's periodic item snapshot). Which of the two
runs is decided by the pinned floor, the run's declared rows and the event
type only; whether the activity wrote an overlay or a full snapshot is its
recorded result, which a replay reads, so a replay never diffs. A history
recorded before the gate replays its `DefaultVersion` branch, writing every
snapshot in full. The fixture `run-snapshot-overlay-v1.json`, with the
snapshots and overlays its recording wrote, guards it with its command,
payload and negative tests (`internal/engine/testdata/history/README.md`).

**The guard's lookahead at a dispatch is a versioned change.** Before each
dispatch the guard asks whether the run could still end cleanly once that
dispatch's own command — a task's input, up to the plan's values bound; a
child run's start; a pin's session — is recorded, not only as its history
stands; a run that could not stops `RUN_HISTORY_LIMIT` there instead of
dispatching and leaving its failure path less room than it keeps back. It
records the `run-history-guard-lookahead` version, asked only where the
lookahead decides otherwise; a history recorded before it replays its
`DefaultVersion` branch, which dispatched. The fixture
`run-history-guard-lookahead-v1.json` guards it.

**A cancel seen at a dispatch is a versioned change.** A run whose operator
cancel reaches it in the same workflow task as the completion — or the
refused switch — that made its next task ready ends canceled there, starting
nothing more, with no gap in its stream; it records the
`cancel-before-dispatch` version, asked only when its context is already
canceled at a dispatch point. A history recorded before the check replays its
`DefaultVersion` branch, which dispatched the task. The fixture
`run-cancel-before-dispatch-v1.json` guards it, with its command, payload and
negative tests.

**A refused route is a versioned change.** A task whose pool the run's plan
cannot route (`INVALID_POOL`, `RESERVED_QUEUE`) is now recorded `FAILED`, with
that code as its own reason and a `TASK_FAILED` event, so the stream and the
snapshot agree with the run's failure. It records the `refused-route-task-failed`
version, asked lazily where the first refusal happens: a run that never refuses
a route records no marker. A history recorded before the gate replays its
`DefaultVersion` branch, which returned the error alone and left the row as the
old failure path recorded it; version 1 is the new path. The fixtures
`run-refused-route-{plain,pinned,handler}-v1.json` (a plain dispatch, a pin's
opening, and a definition with an `any_failed` handler) and
`run-refused-route-legacy-{plain,pinned,handler}-v1.json` (the same three,
recorded with the gate off) guard it with command, behaviour and negative
tests (`internal/engine/testdata/history/README.md`); a missing fixture fails
those tests, it never skips them.

**An ending before start writes `RUN_CREATED` first.** A run whose definition,
passed by reference, cannot be used ends in its first generation with
`RUN_CREATED` at sequence 1 and its terminal event at 2. When object storage
refuses `RUN_CREATED`'s snapshot, it is written again under the same number,
so a store that is back for that write leaves both events. When that write
fails too, the number stays unused and the terminal event is still written at
2, under a key of its own. Its stream then starts at 2, and every read says so.
A live read from its start serves a `STREAM_GAP` event naming 1 and then the
terminal event; the archive records 1 as a gap line (`docs/STORAGE.md`), and a
read of the archive from its start fails `DataLoss` naming it, with nothing
sent, and the run page's socket closes with a shortened form of the same
sentence; a read from 1 serves the terminal event. Before this, the terminal
event was written at 2 the same way, and the stream silently began there. The
reader recognises the gap from the history alone, so a run recorded before the
gate, which wrote the terminal event after a single refused write, is read and
archived the same way. When `RUN_CREATED` is written and the terminal write
fails, the stream holds `RUN_CREATED` and the run's close is read as its
terminal event, at 2. When the terminal write fails as well as both of
`RUN_CREATED`'s, the run publishes nothing and its close is read as its one
event, at 1. In both of those it publishes no terminal event, so, like every run
that publishes none, its archive comes from the archive sweep (§1). It records the
`run-created-first` version, asked lazily where `RUN_CREATED`'s write first
fails: an ending whose writes take records no marker. A history recorded
before the gate replays its `DefaultVersion` branch, which wrote the terminal
event next; version 1 is the new path. The fixtures
`run-created-first-v1.json` (the second write takes),
`run-created-first-gap-v1.json` (neither does) and
`run-created-first-legacy-v1.json` (recorded with the gate off) guard it with
command, behaviour, reader and negative tests
(`internal/engine/testdata/history/README.md`).

**A number a run uses without an event is recorded wherever it falls.** When
object storage refuses an event's snapshot, the number stays used and no event
is published under it; the run's next event takes the next number. The workflow
is unchanged: the reader finds such numbers from the history alone, at the start
of the stream, inside an earlier part's event segment or at its end, so runs
recorded before this are read the same way. A live read of the stream serves a
`STREAM_GAP` event at the last of them, naming them all, and goes on to the
run's terminal event: `StreamEvents`, the run page's socket and `orkctl run
watch` agree, and a resume past that number does not see it again. `STREAM_GAP`
belongs to the read, and the run's archive holds no such event. It records the
numbers as a `gap` line with the reason `the run's history holds no event under
these numbers`, and a read of the archive over them ends `DataLoss`, as it does
over any gap, after the events below it; a resume past them serves what follows.
An archive written before this holds no line for such a number, and its stream
skips it silently.

**A pin's creation timeout is a versioned change.** A run's plan carries
`engine.pin_creation_timeout` in whole seconds, pinned at submit and copied
into each child run's start, and the engine uses it as the wait of every pin
the run opens. It asks the `pin-creation-timeout` version once, where the
run's first pin opens: a run that opens no pin records no marker, and a
generation that continues a run answers from what the run already decided. A
history recorded before the gate replays its `DefaultVersion` branch, the five
minutes every earlier build waited, whatever its plan says; version 1 is the
plan's number, or five minutes for a plan that carries none. Version 1 also
words a pin's `PIN_UNAVAILABLE` by its cause: "within" the timeout only when no
pin host picked the pin up in time, and that every pin host refused it because
it is cordoned when the Orkers did; the `DefaultVersion` branch keeps the
earlier sentence, which always said "within". A build that
predates the setting ignores the plan's number, so a rollback to one waits five
minutes again. The replayer compares no timeout, so the replay tests compare
the wait the replayed code sends with the one the history recorded, and the
version it was answered with the recorded marker. The fixtures
`run-pin-creation-timeout-v1.json` and `run-pin-creation-timeout-legacy-v1.json`
(the same plan, recorded with the gate on and off) guard it with command and
negative tests.

**A pin's fairness key is a versioned change.** A run whose plan's fairness
selection says `pin_requests` (set at submit since v0.2.0) asks the
`fairness-pin-creation` version once, where its first pin opens, and every pin
request it then makes carries the plan's key and weight; a run that opens no
pin, or whose plan carries no such selection — every run submitted before —
records no marker, and a generation that continues a run answers from what the
run already decided. A history recorded before the gate replays its
`DefaultVersion` branch, which keys no pin request. The SDK builds a pin
request's options itself, so the key reaches it through an interceptor of the
engine's run worker (`engine.RunWorkerInterceptors`, set by `cmd/ork`); a run
worker without it opens pins unkeyed and changes nothing else. The fixtures
`run-fairness-pin-creation-v1.json` and
`run-fairness-pin-creation-legacy-v1.json` guard it with command and negative
tests, one of which replays the gated fixture without the interceptor and must
see the key missing.

**A retry's default maximum interval is a versioned change.** A run's plan
carries the maximum wait between two attempts of a task whose `retry:` sets no
`maximum_interval_seconds` (60 seconds, `engine.DefaultRetryMaxInterval`),
pinned at submit and copied into each child run's start. The run asks the
`retry-max-interval` version once, where it first schedules such a task. A
history recorded before the gate replays its `DefaultVersion` branch, the
100 seconds every earlier build used, whatever its plan says; so does a run
whose plan carries no number. Either way the maximum is never below the task's
own initial interval: the cluster refuses that policy by failing the workflow
task over and over, so no recorded history holds one, and every earlier build
left such a run stuck. The same holds for an explicit maximum below the
initial interval and a backoff coefficient between 0 and 1, which a version
created before DSL rule 47 may carry: the task is scheduled with the maximum
raised to the initial interval and the coefficient raised to 1, with no gate,
because no recorded history holds the refused command
(`TestIntegration_AVersionStoredBeforeTheRetryRuleIsScheduled`). A stored
coefficient that is not a number is different: the cluster accepts it (the
same test sends one), so a run may already have scheduled it. It reads as the
default 2.0 only on the gate's new path, in a run whose plan carries the
number, and the run asks the gate where it first schedules such a task if it
has not already; a run submitted before v0.2.0, and a history recorded before
the gate, keep sending the NaN as every earlier build did, so its spacing never
changes partway through a run. A build that
predates the field ignores the plan's
number, so a rollback to one waits 100 seconds again. The fixtures
`run-retry-max-interval-v1.json` and `run-retry-max-interval-legacy-v1.json`
guard it with command and negative tests, and
`run-retry-long-initial-v1.json` and `run-retry-long-initial-legacy-v1.json`
record the raise to the initial interval on both branches.

The replayer compares neither a priority nor a retry policy: it matches a
scheduled activity by its id and type alone
(`TestSDKPremise_TheReplayerComparesNoPriorityAndNoRetryPolicy`). So a key or a
spacing added to a recorded command never breaks a replay; a version gate is
what keeps a recorded run on the values it was recorded with, and these tests
compare those values themselves.

If any of them fails, current code no longer produces what the recorded build
did. Either restore it (`workflow.GetVersion` for a deliberate command-stream
change), or — if the contract genuinely changed and no old run can still be in
flight — re-record the fixture and say so in the commit:

```bash
ORK_RECORD_GOLDEN_HISTORY=1 ORK_REQUIRE_INFRA=1 go test -tags=integration -p 1 ./internal/engine/ \
  -run TestIntegration_RecordGoldenRunHistory
```

Re-recording resets the guard to today. Do it deliberately, never to make a
red test green.

---

## 7. Telemetry

**Off by default.** With no `OTEL_*`, `ORK_ADMIN_ADDR`, or `ORK_LOG_*`
variable set, `ork` and `orker` behave byte-identically to a deployment that
has never heard of this section: text logs on stderr, no extra listener, no
exporters, nothing registered with the Temporal client. Turning telemetry on
is opt-in, one variable at a time, and never changes what a run does — an
exporter that cannot reach its collector is logged and counted, never waited
for, and a record that cannot be queued is dropped rather than blocking the
process that produced it. Telemetry cannot fail a task or a run.

**One mechanism.** OpenTelemetry plus OTLP and a couple of standard scrape
endpoints is the only way a signal leaves `ork` or `orker` — there is no
per-vendor code, and no other exporter to pick between. The exporter is
selected by the standard `OTEL_*` environment (`OTEL_METRICS_EXPORTER`,
`OTEL_TRACES_EXPORTER`, `OTEL_LOGS_EXPORTER`), honored verbatim, and where it
goes is the standard `OTEL_EXPORTER_OTLP_*` family — this document adds no
variables of its own for "which vendor," only for the handful of switches
OpenTelemetry has no opinion on (§1's table, above).

**The admin listener is separate from the API, on purpose.**
`ORK_ADMIN_ADDR` — empty by default, so nothing opens — serves `/healthz`
(200 once the listener is up), `/readyz` (503 until the binary serves, then
200), `/metrics` (only once the `prometheus` metrics exporter is asked for)
and `/debug/pprof/` (only with `ORK_PPROF_ENABLED=true`). It is never
`ORK_HTTP_ADDR`: the API port answers client traffic, the admin port answers
an operator's scraper, and conflating them would mean a scrape config error
or a slow `/debug/pprof/` request competing with a run's own requests. Bind it
to a private network — a metrics scraper and a pprof profiler are not
something to expose publicly, and `ORK_PPROF_ENABLED`'s own default reflects
that an Orker's heap holds resolved secret bytes. Suggested addresses for a
single-host deployment: `:9464` for `ork`, `:9465` for `orker`, so one host can
run both without a collision.

**The admin listener answers only names it knows.** It applies the API
listener's `Host` rule (§ "The API listener's bounds") under its own setting:
with nothing set it admits an IP address, `localhost` and every name under
it, a name without a dot, and the host `ORK_ADMIN_ADDR` names, and refuses
any other `Host` with `403`, logging `request refused: Host not allowed` with
`listener="admin listener"`. A scraper that dials a name with a dot — a
Prometheus static target such as `host.docker.internal`, a Kubernetes Service
FQDN such as `ork-admin.orkstack.svc.cluster.local` — is refused until that
name is listed in `ORK_ADMIN_ALLOWED_HOSTS` (`telemetry.admin_allowed_hosts`)
on the binary it scrapes. A deployment upgrading from 0.1.0 that scrapes by
such a name sets it before the upgrade. A scraper that dials an IP address,
such as Kubernetes pod discovery, needs nothing.

### Recipes

Point `OTEL_EXPORTER_OTLP_ENDPOINT` (and, where noted, the per-signal
`OTEL_EXPORTER_OTLP_{LOGS,METRICS,TRACES}_ENDPOINT`) at whatever you already
run. `OTEL_EXPORTER_OTLP_PROTOCOL` is `http/protobuf` — this is the only
protocol the SDK here is configured for.

- **Loki ≥ 3**, native OTLP ingestion: `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://loki:3100/otlp`.
- **Prometheus ≥ 2.47**, started with `--web.enable-otlp-receiver`:
  `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://prometheus:9090/api/v1/otlp`
  and `OTEL_METRICS_EXPORTER=otlp` — or skip OTLP for metrics entirely and
  have Prometheus scrape `ORK_ADMIN_ADDR`'s `/metrics` with
  `OTEL_METRICS_EXPORTER=prometheus`.
- **Tempo or Jaeger**, OTLP/http on 4318: point
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` there and set
  `OTEL_TRACES_EXPORTER=otlp`.
- **Datadog Agent**, OTLP ingest on 4318: point `OTEL_EXPORTER_OTLP_ENDPOINT`
  at the agent; no Datadog-specific variable exists, or is needed.
- **An OTel Collector in front of any of the above**: point every endpoint at
  the Collector instead and let its own pipelines fan out from there — this is
  what `deploy/docker-compose.yml`'s `observability` profile does
  (`deploy/observability/README.md`).
- **Pyroscope, Grafana Alloy, or the Datadog Agent**, scraping profiles:
  `ORK_PPROF_ENABLED=true` and point the scraper at
  `ORK_ADMIN_ADDR/debug/pprof/` — see "Profiles", below.
- **A second destination for one namespace's runs** — a tenant's own Datadog
  account, a dedicated Loki/Tempo pair — without touching the `OTEL_*`
  environment every other namespace uses: `ORK_TELEMETRY_SINKS` plus that
  namespace's `--telemetry-sink`, see "Named sinks" and "Per-namespace policy",
  below.

A local, disposable stack for trying all of this — a Collector, Loki, Tempo,
Prometheus and Grafana — is the `observability` compose profile:

```bash
make up-observability
```

That is `make up` with the profile: `ork` and `orker` push every signal to
its Collector, Prometheus scrapes nothing, and Grafana provisions the OrkStack
and OrkStack / Run dashboards. For the profile alone (`make
infra-up-observability`), point `ork`/`orker` at it with a config file
(§1), one file passed to both binaries with `--config`:

```yaml
telemetry:
  log_format: json
  exporters:
    logs: otlp
    metrics: otlp
    traces: otlp
  otlp:
    endpoint: http://localhost:4318
    protocol: http/protobuf
  sinks:
    laptop_collector:
      endpoint: http://localhost:4318
      headers:
        X-Scope-OrgID:
          source: env:LOKI_ORG_ID
orker:
  task_log_export: true   # ship task stdout/stderr as log records too
```

`service_name` needs no entry here: it defaults to `ork` / `orker` per
binary (§1), which is exactly what this profile wants. `deploy/observability/README.md`
has the file to save and the `--telemetry-sink laptop_collector` walkthrough
that goes with it — or, with environment variables instead of a file, see
the recipe there under "or, with environment variables". `make
proof-observability` is the evidence gate that proves the whole path —
Collector, Loki, Tempo, Prometheus — actually carries a real run's signals,
not just that the containers are up.

### Traces

`OTEL_TRACES_EXPORTER=otlp` turns on one trace that runs end to end through
both binaries, and through every child run of the tree: the engine starts a span for the run's own workflow processing,
`ork.task.attempt` is the Orker's span for one activity attempt, and
`ork.task.phase` (attribute `ork.phase`) is its child for one phase of that
attempt (image resolution, workspace setup, container run, artifact upload,
…). The parent-child link between the engine's span and the Orker's is carried
through Temporal's own headers by the tracing interceptor
(`internal/telemetry.TemporalInterceptors`), not by any OrkStack code stitching
the two together — see ARCHITECTURE.md, "Telemetry". Workflow code itself never
imports OpenTelemetry (replay must stay a pure function of history), so the
span the engine emits is started from the activity boundary, never from inside
`RunWorkflow`.

`OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` are the standard
OpenTelemetry sampler selector and argument, honored verbatim by the SDK — set
`traceidratio` with an argument below `1` to sample a fraction of runs on a
busy deployment. A trace travels as W3C trace context; `OTEL_PROPAGATORS` is
not read.

**Where a run's trace starts.** A submit or a trigger pins its request's span
on the run, and a schedule's fire pins its own; `Run.trace_id` is the trace, and
`Run.traceparent` the span, on a read of the run (an evidence export is one; a
submit's or a cancel's answer and a webhook body are not). By default a request starts a
trace of its own, sampled by this deployment's sampler, and links the context
its caller sent (`traceparent`, `tracestate`), so no caller decides what is
traced. `telemetry.trust_inbound_trace: true` joins the caller's trace instead,
with its sampling decision and its baggage: set it only where every caller, or
the gateway in front of them, is trusted. A trace state that does not parse, or
is over 32 members or 512 bytes, is not read, and a malformed `traceparent` is
ignored. A deployment that does not trace pins nothing.

**A run's own span** is `ork.run`, from the run's start to its end, made once
when it ends: under the span its submission was accepted in, or under its
parent's `ork.run` for a child run. Its attributes are `ork.run_id`,
`ork.namespace`, `ork.orkflow.name`, `ork.orkflow.version`,
`ork.orkflow.digest`, `ork.origin.kind`, `ork.origin.id`, `ork.run.status`,
`ork.failure.reason` and, for a child run, `ork.parent_run_id`,
`ork.parent_task_id` and `ork.root_run_id`; `ork.task.attempt` carries the
Orkflow's and the tree's too. Never the run's principal or reference. To find a
whole tree, match `ork.root_run_id` or `ork.run_id` with the root's id.

- It goes to the sink the run's namespace selected, as its attempts' spans do;
  the engine's workflow spans stay on the default sink. Give a namespace's sink
  and the default one the same trace store to see them joined.
- It appears only at the run's end, so read a run in flight from metrics, its
  status and its attempts' spans. A run ended outside OrkStack, or whose last
  publish failed, has none.
- It can be exported twice, with the same id: a publish made again on another
  replica, or a resumed run that ends again. The later end stands.

Every process log line this package emits carries `trace_id` (and `span_id`)
when one is live on the context it was logged from — the engine's structured
"run event" line ("Lifecycle metrics", below) included — so a trace found in
Tempo or Jaeger and a log line found in Loki are one click apart in either
direction: search the trace ID as a LogQL label, or read `trace_id` off a log
line and paste it into Tempo's search.

A task's `task.json` carries an optional `trace` key —
`{"traceparent": "...", "tracestate": "..."}` in the same shape the W3C
`traceparent`/`tracestate` HTTP headers use — so a workload that wants its own
work folded into the same trace can propagate it. It is the attempt's span, and
part of the OCI Activity Contract's ABI (`docs/OCI_ACTIVITY_CONTRACT.md` §3.2):
present only when tracing is on and the attempt has a span, absent otherwise,
with no baggage. No image needs to read it to run correctly.

### Profiles

`ORK_PPROF_ENABLED=true` mounts Go's `net/http/pprof` on the admin listener
(`ORK_ADMIN_ADDR`) — off by default because an Orker's heap holds resolved
secret bytes, and a profile endpoint is not something to expose beside it
without deciding to. With it on, point a continuous profiler at
`ORK_ADMIN_ADDR/debug/pprof/`:

- **Grafana Alloy**, with a `pyroscope.scrape` component:

  ```river
  pyroscope.scrape "ork" {
    targets = [{"__address__" = "ork:9464", "service_name" = "ork"}]
    forward_to = [pyroscope.write.default.receiver]
    profiling_config {
      profile.process_cpu { enabled = true }
      profile.memory { enabled = true }
      profile.goroutine { enabled = true }
    }
  }
  ```

- **Pyroscope's own agent-less scrape**, pointed directly at the same
  `/debug/pprof/` path with `application_name: ork` (or `orker`) and the
  matching `spy_name: gospy`.
- **Datadog**, which pushes rather than pulls: a small sidecar that scrapes
  `/debug/pprof/profile` and `/debug/pprof/heap` and forwards them.

None of this needs any code change: `net/http/pprof`'s handlers are the
standard library's, and every scraper above speaks pprof's wire format
natively.

### Metrics

`ork_build_info{service.version,ork.deployment,ork.build_id,...}` is a
constant `1`, reported at every collection, so its labels are the identity of
whatever answered the scrape — the same idea as `orkctl admin info` (§5), read
as a time series instead of a CLI call. `ork_orker_task_log_records_total{outcome=emitted|truncated}` and
`ork_orker_task_log_exports_total{outcome=ok|error}` account for the task-log
export path below. The Temporal SDK's own `temporal_*` metrics — activity and
workflow task latency, poll counts, failures — arrive via
`client.Options.MetricsHandler`. The Go runtime's metrics
(`go.memory.used`, `go.goroutine.count`, `go.memory.gc.goal` and the rest of
OpenTelemetry's runtime conventions) are reported by every exporter of the
default sink, OTLP and `/metrics` alike, and never by a named sink; `/metrics`
alone also carries the Prometheus process collector (`process_cpu_seconds_total`,
`process_resident_memory_bytes`, …). An Orker that declares a capacity adds
`ork.orker.capacity.*` and `ork.orker.admission.*` ("Declaring an Orker's
capacity", above). Every Orker adds `ork.orker.store_outage.*` ("When object
storage goes away", above) and its load gauges, `ork.orker.running_tasks`,
`open_pins`, `max_concurrent` and `cordoned` ("The Orker's load, as
metrics", above), and `ork.orker.interruption_emission{outcome=emitted|declined}`,
each typed interruption it emitted because an attempt's retry policy listed it
and each listed one it declined (docs/OCI_ACTIVITY_CONTRACT.md §8.3). Both binaries add `ork.tls.reload`,
`ork.tls.cert.not_after` and `ork.temporal.auth_failures` when Temporal is
dialed over TLS ("Temporal over TLS", §5).

`ork.audit.records{action,outcome}` (engine) counts every control-plane
audit write, once per audited write RPC: `outcome` is `written`, or `dropped`
when the audit store refused the write (the RPC itself still answered as it
would have — see §5 "Attributing control-plane writes"). A rising `dropped`
rate is an unwritable `metadata/audit/` prefix.

`ork.idempotency.legacy_pending` (engine) counts keyed submissions answered
with a pending run that was not found, under a key claimed by an earlier
release (§5 "Ops notes", idempotency keys). It should stay at zero once one
`engine.idempotency_ttl` has passed after the last engine was upgraded; a
rising count during a rollout names runs that may never start.

`ork.api.idempotency.peek_read_failures` (engine) counts the read-only key
look every keyed submission makes before anything that could refuse it, by
`stage` (`lookup`, `lookup_decode`, `first_start`, `claim_life`, `retention`,
`snapshot`, `source` or `run`) and `verdict` (the closed-set classification:
a wait cause, `STORE_REFUSED`, `CLUSTER_REFUSED`, `CLAIM_LIFE_UNREADABLE`,
`CLAIM_RESET`, `RUN_STATE_UNREADABLE` or `UNDECODABLE`). The key is never a
label; each failure is logged at Warn. Alert on an increase, since a persistent
verdict (`STORE_REFUSED`, `CLUSTER_REFUSED`, an undecodable record) makes
keyed submissions refuse until it is fixed.

The claim-head and activation metrics (engine; no key or principal label)
report keyed state: `ork.idempotency.head_cas_total{result}` for claim-head CAS
attempts by result (`applied`, `conflict` or `failed`),
`ork.idempotency.poisoned_slots_total{cause}` and
`ork.idempotency.retired_total{cause}`, `ork.idempotency.start_pending{outcome}`
(`admitted`, `started`, `refused`, `pending` or `unavailable`) with its age in
seconds as `ork.idempotency.start_pending_age`, `ork.idempotency.heads_created_total`
and `ork.idempotency.head_created_bytes_total` for permanent head growth
operators audit under `metadata/idempotency/keys/`, the one-time
`ork.idempotency.head_unscoped` when task identity is off, and the read-only
`ork.idempotency.stale_slots` gauge of active/legacy slots whose Temporal
execution is mismatch/reset/abnormal or legacy running (observing it never
mutates a head; the engine sweeps at boot and every five minutes). Logs carry hashed or digested key identifiers, slot, token,
workflow and execution ids, cause and operator guidance, never a raw key,
principal or input. Protocol activation and routing-reservation CAS/fence
activity logs the operation, target build and routing epoch, never a key or
principal.

`ork.identity.keys_copy_stale` (engine) counts each refresh, about once a
minute, after which the engine's copy of the published signing keys was
older than `identity.keys_copy_max_age`: it then signs nothing and verifies
nothing, so a force cancel is refused until the store answers
([TASK_IDENTITY.md](./TASK_IDENTITY.md#the-copy-on-disk)). Alert on any
increase.

`ork.identity.mints` (engine) counts each identity token mint by `reason`:
`granted`, or why it issued nothing, one of `IDENTITY_UNAVAILABLE`,
`IDENTITY_ENGINE_REFUSED`, `IDENTITY_NOT_ADMITTED`, `ATTEMPT_NOT_HELD`,
`TASK_NOT_AS_ADMITTED`, `IDENTITY_ATTEMPTS_EXHAUSTED`,
`IDENTITY_ATTEMPT_EXPIRED`, `IDENTITY_REVOKED`,
`REQUIRED_RESULT_NOT_RECORDED`, `permission_denied`, `invalid`, `resource_exhausted` or `other`: a closed set
([TASK_IDENTITY.md](./TASK_IDENTITY.md#the-mint)). `ork.identity.engine_refused`
(engine) counts the mints and commits refused `IDENTITY_ENGINE_REFUSED`,
which are the engine's fault and never the task's. Alert on any increase.
`ork.identity.commits` (engine) counts each task result an Orker asked the
engine to record (`CommitResult`) by `reason`: the same closed set as
`ork.identity.mints`, and `COMMIT_IDENTITY_MISMATCH`
([TASK_IDENTITY.md](./TASK_IDENTITY.md#results-the-engine-records)).

An Orker's own, on its default sink, each with its `ork.orker_id` and no
namespace, run, task or identity name: `ork.identity.refresh` counts each
refresh of an attempt's tokens after its first ones by `outcome`, `refreshed`,
`retried`, `ended` (the attempt) or `stopped` (a `best_effort` identity was
revoked); `ork.identity.token.margin` is a histogram of the seconds of life the
token nearest its end had left when a refresh replaced it, below zero for one
that had expired; `ork.identity.clock_skew` counts the tokens issued more than
30 s from the Orker's clock; `ork.identity.engine_refused` counts the engine's
answers that refused the Orker itself, to a mint or to a task's result, by
`ork.refused`, `refused` (its credential, its role or the engine is wrong) or
`invalid` (the engine could not read what it sent); `ork.result.commit.wait` is
a histogram of the seconds an attempt waited for an engine to record its result,
by `outcome`, `recorded`, `not_recorded` (the wait ran out and no record was
found) or `refused` (an engine's answer ended the attempt), and none for one
stopped while it waited; `ork.result.upstream_unrecorded`
counts the attempts that failed `UPSTREAM_RESULT_NOT_RECORDED`; and
`ork.provider.unrevoked` counts what a provider issued an attempt that it
should have revoked and could not, by `ork.provider` (its declared name) and
`ork.kind`: `pki`, a Vault certificate over `max_issue_ttl` or one
`revoke_issued` could not revoke, `ssh`, an SSH certificate over the bound,
which Vault cannot revoke, or `kubernetes`, a token over the bound whose lease
could not be revoked. Each is logged at error with its serial number or lease
id, so an operator can revoke it; alert on any increase
([PROVIDERS.md](./PROVIDERS.md#the-vault-type)).

A run whose results the engine records counts what only its own workflow code
decides, through the Temporal SDK's handler: so these leave on the default
sink, never while a history replays, and carry no namespace, run or task (the
run's own events and logs name them). `ork.run.record_reads_unanswered` counts
each read of a resolution's record the store did not answer, by `kind`
(`resolution`) and `reason` (`timeout`, `unavailable`, `denied`, `busy`,
`unsupported` or `internal`). `ork.run.resolutions_coalesced` counts each
telling of an await a run dropped unread, by `why`: `duplicate`, `confirming`,
`nones`, `history`, `ending`, or `stale`, one dropped while the run's reads
went unanswered. `ork.run.deadline_rereads` counts an await's deadline read
again by `outcome`, and `ork.run.resolutions_unrecorded` each telling whose
record was not there, which nothing through OrkStack produces: alert on any.
The record stays in each case, and the run takes it when it is told again or
at its deadline. After an outage, when either of the first two has risen, or
`stale` at all, find and tell what was not taken:

```bash
orkctl run records -n NS --not-applied --redeliver
```

and run it again a minute later without `--redeliver` to see what the runs
took ([TASK_IDENTITY.md](./TASK_IDENTITY.md#after-an-outage)).

#### Go runtime metrics

The Go runtime's metrics follow OpenTelemetry's semantic conventions, so a
dashboard or alert written against the Prometheus Go collector's names reads
these instead (their `/metrics` spelling):

| Before | Now |
|---|---|
| `go_goroutines` | `go_goroutine_count` |
| `go_memstats_sys_bytes` minus `go_memstats_heap_released_bytes` | `go_memory_used_bytes` |
| `go_memstats_alloc_bytes_total` | `go_memory_allocated_bytes_total` |
| `go_memstats_mallocs_total` | `go_memory_allocations_total` |
| `go_memstats_next_gc_bytes` | `go_memory_gc_goal_bytes` |
| `go_gc_gogc_percent` | `go_config_gogc_percent` |
| `go_gomaxprocs_threads` | `go_processor_limit` |
| `go_gc_gomemlimit_bytes` | `go_memory_limit_bytes`, only while a memory limit is set |
| `go_gc_duration_seconds`, `go_threads`, `go_info` and the other `go_memstats_*` | no counterpart; gone |

The `process_*` metrics are unchanged, and on `/metrics` only.

#### Process identity

Every process's resource carries `service.instance.id`, a UUIDv7 it mints at
boot, so two engine replicas are two series and a restarted process is a new
one; `ork.component` (`engine` or `orker`); and `ork.deployment`
(`ORK_DEPLOYMENT_NAME`); an Orker's also carries `ork.orker_id`, its
`orker.id`. These are merged after
`OTEL_RESOURCE_ATTRIBUTES`: an environment value for any of them is ignored,
even one the process does not set itself (an engine has no `ork.orker_id`),
and logged once at Warn at boot, while every other resource attribute the environment sets still wins
over the binary's. A query that sums a counter across a deployment aggregates
`service_instance_id` away. Each restart starts new series, so a deployment's
series count grows with the processes started per retention block, not only
with the processes running.

#### Export errors

`ork.telemetry.export_errors{ork.telemetry.signal}` counts every error the
OpenTelemetry SDK reports, whichever sink's exporter failed: `traces`,
`metrics` or `logs` for an export that failed, `other` for anything else the
SDK reported. It is counted on the default sink, so only when that sink
exports metrics; the log line below is written either way. The first failed
export of each sink and signal is logged at Warn at once (`telemetry export
failed`, naming the sink), then at most one line a minute for that sink and
signal, naming how many were suppressed, with any URL's user, password, query
and fragment removed; an error the SDK reports for no export is logged as
`telemetry error`. Nothing waits on an export: a collector that is down costs the
records the SDK's queues drop, never a task or a run.

#### Object store requests

With the S3 backend, every call a process makes to the bucket is counted on
the default sink when it exports metrics:
`ork.store.requests{ork.store.operation, ork.store.family, outcome}`,
`ork.store.request.duration{ork.store.operation, ork.store.family}` (seconds,
a call's retries included, until the store's answer arrives: a get's body,
read afterwards, is not in it) and `ork.store.bytes` (a put's or upload
part's declared length, failed ones included, or the length a get's answer
declares, not what a reader went on to read). Minting a presigned download
URL sends nothing to the store and is not counted. `ork.store.operation` is `get`,
`put`, `head`, `list`, `delete`, `delete_batch`, `multipart` or `other`;
`outcome` is `ok`, `not_found`, `conflict` (a conditional write that lost,
which a store expects), `canceled` or `error`. `ork.store.family` is the kind
of record (`runs`, `attempts`, `audit`, `objects`, `orkflows`, …), from a
fixed list, `metadata` for another key under `metadata/`, or `other`; a key,
run id or bucket name is never a label. The local backend is not observed.

#### API calls and streams

When metrics are exported, every API call is recorded on the default sink as
`rpc.server.call.duration{rpc.service, rpc.method, rpc.code}`. That includes a
call that authorization refuses. `rpc.code` is `ok` or the Connect code
(`not_found`, `permission_denied`, …), and a server stream's duration is its
whole life. `ork.api.streams{ork.stream.kind}` is the number of streams open
now: `connect` for a Connect server stream, and `websocket_events` and
`websocket_task_logs` for the WebSocket bridge's two sockets.

#### The Orkflow label

`ork.runs`, `ork.tasks`, `ork.run.duration` and `ork.runs.refused` carry
`ork.orkflow.name` by default (`telemetry.orkflow_label`), so a dashboard can
break a namespace's runs down by Orkflow. A task's duration and every Orker
instrument never carry it. Each series is one Orkflow of one namespace, so the
series grow with the Orkflows a deployment stores; set the label off to
return to one series per namespace. Every instrument keeps at most
`telemetry.metric_cardinality_limit` series (2000 by default); past it, new
series fold into one marked `otel.metric.overflow="true"`, so an overflow is
visible rather than silently dropped.

#### Censuses

When any sink exports metrics, each engine replica runs periodic reads,
called censuses, that feed gauges. Each census runs once a minute, starting at a
random point in its first minute so that replicas do not ask together, and
all of a replica's censuses but `pool_backlog` share one budget of
`telemetry.census_requests_per_minute` requests (60 by default). A pass
the budget cannot pay for is skipped and counted, never retried in line, and
no census touches a submit. `ork.census.requests{ork.census}` counts the
requests each spent, `ork.census.skipped{ork.census}` the skipped passes, and
`ork.census.last_success{ork.census}` (unix seconds) when each last read its
source, 0 until it first does; a stale value there means its gauge is stale
too. `ork.census.failed{ork.census}` counts passes that ran and could not
read their source, and the first of a run of failures is logged at Warn. A
pass is admitted for its usual cost and charged afterwards for what it really
made; one that made more puts the budget in debt, and later passes are
skipped until it is repaid, so over any minute a replica's censuses spend at
most the budget plus one pass. A pass that costs more than the whole budget still
runs whenever the budget is full, and the debt it leaves delays the next
passes. A census skipped five times in a row is logged at Warn: raise
`telemetry.census_requests_per_minute`.

| Census | Gauge | Reads |
|---|---|---|
| `runs_open` | `ork.runs.open`: runs open in the deployment, each run counted once however many times it has carried on, and never as zero while it carries on | two counts of the cluster's run index a pass, plus a listing of the runs that carried on within the hour when there are any, each charged |
| `pool_backlog` | `ork.pool.*`, each pool's backlog ("A pool's backlog, as metrics") | one read of each measured pool's channel every `engine.pool_metrics.interval` (15 s by default) instead of once a minute, outside the budget: its cost is what those settings choose, and a skipped pass would leave an autoscaler without its signal. With versioning on, one more read of the deployment's releases and one of each current, ramping or draining release a pass, for every pool at once |
| `runs_paused` | `ork.runs.paused{ork.namespace}`: live runs paused (`orkctl run pause`), and `ork.runs.paused.soonest_expiry{ork.namespace}`: seconds until the soonest own pause of them ends, absent for a namespace whose paused runs are all held by a parent run's pause. Only where the cluster indexes paused runs ("The paused-run index"); a namespace once seen reads 0 when none is paused | one listing of the cluster's live paused runs a pass, each page charged |
| `telemetry_policy` | `ork.telemetry.namespaces{routing}`: the namespaces the engine's policy cache holds, by where their records go (`default`, `named`, `named_without_metrics`, `sink_unknown`); it refreshes the cache ("Where a namespace's records go") | one listing of the namespace names and at most half the budget of namespace documents a pass (30 by default): a namespace never read first, then the others in turn, so every namespace is read again within ⌈N / 30⌉ minutes and the refresh never takes the other censuses' share |
| `webhook_pending` | `ork.webhook.deliveries.pending{ork.age_over}`: webhook deliveries not yet settled that were queued more than `5m` and more than `1h` ago, in the deployment | two counts of the cluster's running delivery workflows a pass |
| `schedules` | `ork.schedules{ork.namespace, state}` (`active`, `paused`), `ork.schedule.next_fire{ork.namespace}` (unix seconds: the soonest active schedule's next fire; by `ork.schedule` too with `telemetry.object_labels`), the counter `ork.schedule.actions.skipped{ork.namespace, ork.schedule.skip_reason}` (`overlap`, `catchup_window`), and on the default sink `ork.schedule.census.coverage` (the share of schedules described this pass) and `ork.schedule.census.unavailable` (1 when the list failed) | one listing of every schedule, which gives each one's state and next fire, and at most half the budget of describes a pass (30 by default, never more than 200), in turn, for the skipped-fire totals; a pass's schedule gauges report nothing after a list that failed, and a namespace whose records are dropped loses the skips seen meanwhile: below 1, `coverage` says those counts lag. A schedule's first describe is its baseline, so fires skipped before this engine watched are never counted. The cluster does not expose fires dropped from its buffer, so no `buffer` reason is reported |

A gauge reports its last good reading, and nothing after a pass that failed. A pause shorter than about two census intervals may never show in
`ork.runs.paused`; `ork.runs.pauses` counts every one.
Every replica reports the deployment's whole count, so aggregate
`ork.runs.open` across replicas with `max`, never `sum`. `ork.runs.open` is
counted only when the default sink exports metrics.

#### The concurrency census

The concurrency census is an internal Temporal Schedule (`ork-conc-census`,
every `engine.concurrency.census_interval`), which each boot creates if absent
and updates only when its settings changed. Each fire reads every concurrency
gate's state, at most `engine.concurrency.census_parallel` at once and
`engine.concurrency.census_max_gates` in all, and counts the runs queued for a
slot. The replica that ran a pass reports it on the default sink; every
replica reports its own snapshot while it is newer than twice the interval
plus `engine.concurrency.census_timeout`, and its age always, so read these
gauges across replicas with `max`. It decides nothing. A key's gate exists
only while runs hold or wait for it, so a deployment where no Orkflow declares
a limit has none: every pass reads none, and the gauges report no slots, keys
or queues.

| Gauge | Labels | Means |
|---|---|---|
| `ork.concurrency.slots.used`, `.slots.limit` | `ork.namespace`, `ork.concurrency.limit`, `ork.concurrency.level` | slots held, and slots the active keys admit |
| `ork.concurrency.keys.active`, `.keys.full` | `ork.namespace`, `ork.concurrency.limit` | keys holding or queueing anything, and those with every slot held |
| `ork.concurrency.queue.depth`, `.queue.oldest_age`, `.queue.oldest_timeout_fraction` | `ork.namespace`, `ork.concurrency.limit`, `ork.concurrency.level` | entries queued, how long the oldest has waited, and that as a share of its bound |
| `ork.concurrency.stalled_holders`, `.fence_degraded` | `ork.namespace`, `ork.concurrency.limit` | holders whose runs keep failing their workflow tasks, and gates checking new holders because they dropped a live fence |
| `ork.concurrency.rebuilding` | `ork.namespace`, `ork.concurrency.state` (`running`, `failing`) | gates rebuilding their record |
| `ork.concurrency.resets_incomplete` | — | resets of a limit that have run longer than `engine.concurrency.reset_incomplete_after` |
| `ork.concurrency.queued_runs` | `ork.namespace` | runs queued for a slot; absent, not zero, when the pass could not count them. Counted per namespace that has a running concurrency gate, with no `GROUP BY` on an attribute of OrkStack's own, which SQL visibility (the dev server's SQLite among it) does not offer; runs queued in a namespace whose gate is gone (terminated, or failing, while they wait to ask again) are counted under `ork.namespace="_unknown"` |
| `ork.concurrency.census.partial` | `ork.namespace` | 1 when a gate of the namespace did not answer |
| `ork.concurrency.census.gates`, `.unanswered`, `.truncated` | — | gates read, gates that did not answer, and 1 when the pass stopped at `census_max_gates` |
| `ork.concurrency.census.unavailable` | — | 1 when the pass could not run; nothing else of that pass is reported |
| `ork.concurrency.census.duration`, `.local_age`, `.interval` | — | seconds: the last pass, this replica's snapshot age, and the interval |
| `ork.concurrency.index_unavailable` | — | 1 when the cluster does not index concurrency limits (`concurrency_index=false` at boot) |

`ork.concurrency.limit` is a limit's template cut to 64 bytes, then `#` and
eight hex digits of its SHA-256, never a rendered key.

`ork.concurrency.arrivals` counts each request for a slot by how it was
answered, under `ork.namespace`, `ork.concurrency.limit`,
`ork.concurrency.level`, `ork.concurrency.strategy` and
`ork.concurrency.outcome` (`granted`, `queued`, `refused`, `skipped`, `full`,
`unavailable`, `unsupported`, `fenced`), and `ork.orkflow.name` under
`telemetry.orkflow_label`. A run's own request is counted by the engine
replica that made it, once per answer and never for a re-assert of a place
it holds; a submit the limit refused (`refused`, `skipped` for a schedule's
fire under `skip`, `full`, `unavailable`, `unsupported`) by the replica that
refused it.

`ork.concurrency.exits` counts each wait in a limit's line by how it ended
(`started`, `canceled`, `timed_out`, `superseded`, `full`, `unavailable`,
`unsupported`, `fenced`), and `ork.concurrency.queue.wait` how long it took,
in seconds, under the same labels. Both are recorded once, on the first
publication of the event that ended the wait: the run's own, or, for a task's
own limit (`ork.concurrency.level` `task`), the task's `TASK_SCHEDULED` or
`TASK_FAILED`. The event carries it as `Event.wait_end` (docs/API.md).

What a key's gate does is counted too, by the engine replica whose worker did
it:

| Counter | Labels | Counts |
|---|---|---|
| `ork.concurrency.reclaimed` | `ork.namespace`, `ork.concurrency.limit`, `ork.concurrency.outcome` | slots and places in line taken back: the run `closed`, was `not_found`, moved to a newer incarnation (`stale`), does not record the slot (`missing_slot`), or its wait passed its bound (`expired`) |
| `ork.concurrency.verify_errors` | `ork.namespace`, `ork.concurrency.limit` | checks of a holding or waiting run that failed or ran out of time; its slot or place is kept |
| `ork.concurrency.rebuilt` | `ork.namespace`, `ork.concurrency.outcome` | rebuilds of a key's record: `skipped` after a clean end, `ok`, or a `failed_attempt` that is tried again |
| `ork.concurrency.gates_started` | `ork.namespace` | keys that became active; two requests that find the key inactive at once may both count it, and a `skipped` rebuild with it |
| `ork.concurrency.resets` | `ork.namespace`, `ork.concurrency.outcome`, `ork.concurrency.forced` | resets of a limit by an operator: `started` by the engine that answered it, then `applied`, and `completed` or `failed`, by the engine that wrote each audit record, each not at all where the answer was not heard; `forced` is one of a limit that did not answer |

A slot or place taken back is counted at the end of the check that took it, or
before the gate closes or carries its state on; a gate that is canceled, and a
report that cannot be made (it is logged), leave it out. A check or rebuild an
engine's shutdown cuts short is not counted: another replica does it again. A
call repeated after a crash may be counted twice. No decision depends on any
of these counts.
`ork.concurrency.census.failures`, with no label, counts the attempts at a
census pass that could not run.

#### The store clock

With metrics exported, every engine compares its clock with the object
store's once per `cleanup.interval`, whether or not cleanup is enabled: it
writes one object, `metadata/cleanup/gc-clock`, reads back the store's stamp
of that write, and reports its own clock minus the store's as
`ork.store.clock_skew` (seconds; positive means the engine runs ahead). S3
stamps whole seconds, so a reading is good to about half a second. While the
probe fails, the gauge reports nothing rather than an old reading, and the
engine logs one warning until it succeeds again. Between probes the gauge
repeats the last reading, so with the default one-hour interval a drift is
seen up to an hour late; shorten `cleanup.interval` to see it sooner. The object is overwritten by
every engine, read only by the one that just wrote it, and decides nothing
else. An Orker's storage credential never needs to reach it.

### Lifecycle metrics

These are the run and task metrics a dashboard alerts on, distinct from the
process-level metrics above: they are recorded from the engine's own lifecycle
events and the Orker's own attempt spans, and — when a namespace's telemetry
policy names one — they can land on a different sink than the process default
(see "Named sinks" and "Per-namespace policy", below).

| Metric | Labels | Emitted by |
|---|---|---|
| `ork.runs` | `status`, `ork.run.resumption`, `ork.failure.reason` | engine, once per terminal run (succeeded/failed/canceled), and once more for each ending a resume led to, labelled `ork.run.resumption="true"`; the label is absent from a run's first ending. Leave those out to count runs, and keep them in a failure ratio, where each ending is one outcome. A resumed run that ended with no event of its own is not counted again; `ork.failure.reason` only on a run that ended `RUN_HISTORY_LIMIT` |
| `ork.run.duration` | `status`, `ork.run.resumption` | engine, same event, `finished_at - started_at`; for a resumed run, `started_at` is its first start's |
| `ork.runs.force_canceled` | `ork.cancel.outcome`, `ork.cancel.resumed_from` | engine, on the default sink alone, with no namespace: each force cancel once as it ends, by its state (`force_canceled`, `canceled`, `ended`, `already_ended`, `failed`) and, on those endings alone, `ork.cancel.resumed_from`: what the run it ended was resumed from, read from that resume's plan record (`none`, `failed`, `force_canceled`, or `unknown` when it cannot be told: no execution of the run is known, the cluster no longer holds it, or the record cannot be read within a few seconds; a count waits for nothing and fails nothing), and, for each request for one, what it found named as a force cancel of its run: `squatter` (forged, ended), `superseded`, `unknown_execution` (could not be judged, left alone), `unsigned_left` (nobody signed it, left alone), and `direct` for a run it ended itself |
| `ork.runs.bulk_canceled` | `ork.cancel.outcome` | engine, on the default sink alone, with no namespace: each run a bulk cancel confirm acted on, by its outcome (`cancel_requested`, `already_ended`, `skipped_changed`, `failed`, `not_reached`) |
| `ork.run.timeouts` | `ork.namespace` | engine, once per terminal run its own `timeout:` ended (`RUN_TIMED_OUT`, `docs/DSL.md` "Run timeout"); a run already failing when its deadline passed keeps its own cause and counts only on `ork.run.timeout.hard_ends`, if its handlers were stopped |
| `ork.run.timeout.hard_ends` | `ork.namespace` | engine, once per terminal run whose failure handlers were stopped, or never started, at its run timeout's hard end (`engine.run_timeout_handler_grace`) |
| `ork.run.resumes` | `ork.namespace`, `action` (`resume`, `retry_from`), `from_state` (`failed`, `canceled_force`), `outcome` (`resumed`, `already`, `refused`, `preview_refused`, `unavailable`, `unconfirmed`), `ork.refusal.reason` | engine, once per request to resume a run that was answered one of these; a preview that planned is none |
| `ork.run.resume.tasks` | `ork.namespace`, `kind` (why each runs again or is kept) | engine, per confirmed resume: its tasks and items of each kind |
| `ork.run.resume.preflight.headroom` | `ork.namespace` | engine, per planned resume, a preview's too: the history it would start with, as a share of the run's hold line |
| `ork.run.resume.confirm.duration` | `ork.namespace` | engine, per confirmed resume: seconds to answer |
| `ork.run.resume.ordinal` | `ork.namespace` | engine, per confirmed resume: which resume of its run it is |
| `ork.run.resume.since_failure` | `ork.namespace` | engine, per confirmed resume: seconds from the run's ending to it |
| `ork.run.resumed` | `ork.namespace`, `action`, `from_state` | engine, once per resume that got going (`RUN_RESUMED`, first publication) |
| `ork.run.resume.readback.duration` | `ork.namespace`, `outcome` (`kept`) | engine, on `RUN_RESULTS_KEPT`: seconds a resumed run took to read its kept results back |
| `ork.run.resume.readback.attempts` | `ork.namespace` | engine, per read of kept results that answered or failed for good: the tries it took; a read its deadline ended is not recorded |
| `ork.run.resume.anomalies` | `ork.namespace`, `kind` | engine, once per thing a resumed run met that should not happen: `reset_unreadable` (a reset run could not read the reset that made it, so it failed `RESUME_PLAN_UNREADABLE` with no event); or that a request to resume one met: `reset_run_mismatch` (the run's earlier part names another run than its resume answered; the log has both), `events_above_terminal` (stored events go on above its ending by more than `engine.resume.max_seq_gap`), `container_after_bound` (an Orker still has a container of it past the time it had to stop) |
| `ork.runs.pauses` | `ork.pause.cause` (`self`, `parent`), `ork.pause.outcome` (`paused`, `causes_changed`, `unpaused`, `not_paused`, `timed_out`, `run_ended`) | engine, once per pause transition, on the event that marks it (`pause_transition`, first publication only, so a repeated delivery counts once); a replica starts every outcome series of a namespace at 0 the first time it records one |
| `ork.runs.pause.duration` | `ork.pause.outcome` (`unpaused`, `timed_out`, `run_ended`) | engine, when a run's own pause ends: seconds from its start to its end, buckets 1 min to 31 d |
| `ork.tasks` | `ork.pool`, `status`, `failure_category`, `ork.failure.reason`, `ork.cache.outcome` | engine, once per terminal task (succeeded/failed); `ork.failure.reason` only on a pinned task that failed `PIN_HOST_LOST` or `PIN_UNAVAILABLE` |
| `ork.task.duration` | `ork.pool`, `status`, `ork.cache.outcome` | engine, same event, `finished_at - scheduled_at` (dispatch to finish; `started_at` on a run recorded before `scheduled_at` existed) |
| `ork.task.attempts` | `ork.pool`, `status`, `ork.cache.outcome` | engine, same event: the attempt number the task finished on — one observation per fan-out item, none for a composed task |
| `ork.orker.tasks` | `outcome`, `ork.failure.reason` | Orker, once per attempt (`outcome`: `succeeded`, `failed`, `canceled`, or `adopted` for a retry that found an existing durable commit and ran no container) |
| `ork.orker.attempt_record_legacy` | `ork.orker_id`, `ork.found` | Orker, each attempt record of an earlier release it met: in the scope it claimed in (`claim`, one per record) or under its own ordinal (`record`); any count means the pool runs two releases ("Upgrading a pool's Orkers") |
| `ork.orker.stop_watch.failures` | `ork.orker_id`, `reason` | Orker, each attempt whose container ended while the Orker waited on it and whose event stream it could not open (`reason`: `anchor`, the engine did not say when it created the container; `pipe`; `start`, the CLI did not start; `exit`, the CLI started, then ended with an error before the stream said how the container ended), so the stream cannot tell whether the runtime stopped the container; each is also logged as a warning, on a clean exit too |
| `ork.orker.task.duration` | `outcome` | Orker, same event |
| `ork.orker.task_phase.duration` | `ork.phase` | Orker, once per phase of an attempt |
| `ork.orker.task.cpu.time` | — | Orker, once per measured attempt: the CPU seconds its container used, as its cgroup or the engine reported it at the last reading (`orker.usage_sample_interval`) |
| `ork.orker.task.memory.peak` | — | Orker, once per attempt whose container's peak is the kernel's own: its peak memory in bytes |
| `ork.orker.task.cpu.utilization` | — | Orker, once per measured attempt with a cpu reservation: the CPU it used over the cpu reserved for it while it ran |
| `ork.orker.task.memory.utilization` | — | Orker, once per attempt whose peak is the kernel's own and whose container had a limit: peak over limit |
| `ork.orker.task.reserved.cpu_time`, `.memory_time` | — | Orker, once per attempt with a reservation: reserved cpu-seconds and GiB-seconds, reserved × held, not used |
| `ork.orker.task.oom_kills` | — | Orker, once per attempt whose container was stopped at its memory limit |
| `ork.orker.task.oom_unknown` | — | Orker, once per attempt whose runtime could not say whether its container was stopped at its memory limit, counted in place of `oom_kills`; its usage log record carries `ork.usage.oom_unknown` in place of `ork.usage.oom_killed` |
| `ork.orker.task.usage.unmeasured` | `ork.unmeasured_reason` | Orker, once per attempt whose usage was not measured, by why (`CGROUP_NOT_VISIBLE`, `NO_CGROUP`, `ENDED_BEFORE_FIRST_SAMPLE`, `READ_FAILED`, `NOT_RUN`, `DISABLED`, `START_FAILED`, `CGROUP_UNVERIFIED`: the container's cgroup directory was not on a cgroup filesystem, so its identity was not trusted and nothing was read; an Orker whose `/sys/fs/cgroup` is not cgroupfs says so once at boot; `ENGINE_STATS_UNAVAILABLE`: the Orker tried the container engine's stats API and got no reading at all) |
| `ork.orker.task.usage.engine_fallback` | `ork.pool` | Orker, once per attempt that `orker.usage_source: auto` moved from cgroups to the engine's stats because its cgroup was not visible and it was still running; pool only |
| `ork.orker.task.usage.engine_reads_skipped` | `ork.pool` | Orker, engine stats samples skipped because the previous read for the container was still running; pool only |
| `ork.orker.usage.sampler_failures` | — | Orker, process-level, once per usage sampler that panicked and was recovered: that attempt's usage is `READ_FAILED`, its outcome untouched |
| `ork.orker.containers.memory`, `.cpu`, `.measured` | — | Orker, process-level gauges read when collected: the memory and CPU cores every running attempt's container uses now, summed over their latest readings, and how many containers the sums cover |
| `ork.orker.commit_adopted` | — | Orker, once per adopted commit |
| `ork.orker.task.wait.duration` | `ork.pool` | Orker, once per task's first attempt: seconds from the cluster scheduling it to an Orker beginning it, the time it waited for an Orker; a retry's is not measured, since it would include the retry's backoff |
| `ork.orker.memo.lookups` | `ork.pool`, `ork.cache.outcome`, `ork.cache.miss_reason` | Orker, once per attempt of a cached task: its memo decision (`hit`, `miss`, `bypassed`) and a miss's reason |
| `ork.orker.memo.reused` | `ork.pool` | Orker, once per memo hit: a result reused with no container |
| `ork.orker.memo.writes` | `ork.pool`, `outcome` | Orker, once per memo write after a miss: `written` or `failed` (the task still succeeds; its next run misses again) |
| `ork.orker.workspace_cleanup_failures` | — | Orker, once per attempt whose own directory or secrets could not be removed when it ended and are left on disk (typically a directory a workload made as a uid other than the Orker's, which the Orker can neither write nor chmod); the Orker logs the path, the error and the directory that refused the removal with its mode and owner (`refused_by`) |
| `ork.log.masked` | `ork.stream` | Orker, once per attempt that masked anything: the runs of bytes its masker replaced with `***` in each stream; never which secret or where |
| `ork.log.mask.forms` | — | Orker, once per attempt whose secrets are masked: how many masking forms it registered (at most 1024) |
| `ork.log.mask.bytes` | — | Orker, same event: the bytes of those forms (at most 512 KiB) |
| `ork.log.mask.capacity_exceeded` | — | Orker, once per attempt refused `MASK_CAPACITY_EXCEEDED` before its container started |
| `ork.runs.refused` | `ork.namespace`, `ork.refusal.reason` | engine, once per submission the namespace's hold, `max_running` or enforced budget refused (`namespace_held`, `max_running_reached`, `budget_exceeded`, `budget_unmeasurable`); not a run, not counted on `ork.runs` |
| `ork.run.continuations` | `ork.namespace`, `outcome` | engine, once per run carried on into a fresh history: `written` (its saved state written), `write_failed` (object storage refused it; the run tries again after more growth), `over_cap` (its saved state is over `engine.continuation.bytes`; it never carries on), `restored` (the next history read it back), or a `RUN_STATE_*` code (the next history could not) |
| `ork.run.continuation.state.bytes` | `ork.namespace`, `kind` | engine, the stored size of what a switch wrote: `checkpoint` (the saved state), `events` (the earlier history's events), `snapshot` (the full state at the switch) |
| `ork.run.continuation.duration` | `ork.namespace`, `phase` | engine, seconds a switch's write (`write`) or a whole restore (`restore`) took |
| `ork.run.continuation.hold.duration` | `ork.namespace` | engine, seconds a run held new tasks before it carried on (0 when it found a moment with nothing running on its own) |
| `ork.run.continuation.read.attempts` | `ork.namespace` | engine, the attempt each successful read of a saved state succeeded on |
| `ork.engine.snapshot.degraded` | `cause`, `path` | engine, once per degraded snapshot read or write: `cause` is `missing`, `undecodable`, `overlay_missing`, `base_missing`, `base_replaced`, `base_changed` or `base_undecodable`, and `path` is `live`, `closed` or `archive`. The live reader counts a loss once per read; a closed run counts nothing when its archive answers, and a writer counts `base_missing` or `base_replaced` when it heals a cached base with a full snapshot. **Alert on this** for every cause but `base_changed` and `base_replaced` |
| `ork.engine.snapshot.base_check_failed` | `verdict` | engine, once per snapshot base-version check that could not decide: `timeout` past its bound, `no_version` for a store that answers no ETag on put, `store_refused` for a refused store request, or `outage` for any other failure. **Alert when growing for 30 minutes** |
| `ork.engine.log_suppressed` | `site` | engine, once per log line a once-per-key throttle suppressed (once per key per 10 minutes, bounded: 256 keys for the snapshot sites, 4096 for the await sites): `snapshot_loss` for the reader's degraded-read warning, `snapshot_base_check` for the writer's base-check warning, `await_rows_unreadable` for the await door's refusal log, `await_rows_telling` for its repeat tellings |
| `ork.api.await.rows_unreadable` | `door`, `record` | API, once per await door refusal made while a live run's task rows could not be read: `door` is `api` or `callback`, and `record` is what the record read said (`found`, `none`, `unread`). The run is not a label; the log names it. **Alert on this** (`AwaitStateUnreadable`) |
| `ork.archive.sweep.runs` | `outcome` | engine, once per finished run with no archive the archive sweep came to (§1, "The archive sweep"): `archived`, `failed` (it tries again next pass), `expired` (the cluster had already let it go: the run is lost), `unverified` (also counted as archived: a force cancel's record in its close could not be verified before the cluster deletes it), or `archived_without_key` (also counted as archived: at its final pass no engine held its payload key, so its sealed start, events and values are a gap). Every outcome's series is present, at zero, from the first pass |
| `ork.archive.sweep.unconfirmed` | — | engine, each pass: finished runs it could not confirm have an archive. **Alert on this above zero.** While object storage is down it counts every finished run the pass did not reach, archived or not |
| `ork.archive.sweep.key_unavailable` | — | engine, each complete pass: finished runs whose payload key no engine holds and which the pass did not archive (a run archived without its key counts as `archived_without_key` instead); a pass that could not list the index or lost object storage keeps its previous value. **Alert on this above zero** with ArchiveUnconfirmed and ArchiveLossImminent |
| `ork.archive.sweep.earliest_expiry` | — | engine, each pass: seconds left until the first of those runs expires: 0 when the pass has none or could not date them, so an undated risk reads as imminent, and negative once that time has passed. Read it only while `ork.archive.sweep.unconfirmed` is above zero |
| `ork.archive.sweep.list_failed` | — | engine, each pass: 1 when the pass could not read the cluster's index of finished runs to its end, so its counts are only what it reached; else 0. **Alert on 1** |
| `ork.archive.sweep.interval_too_long` | — | engine, each pass: 1 when two cleanup intervals reach the cluster's retention, so a run can be deleted before a pass looks at it; else 0. **Alert on 1**, and shorten `ORK_CLEANUP_INTERVAL` |
| `ork.archive.sweep.last_success` | — | engine: unix time of the last pass that saw everything, its index listed to its end and object storage answering whether each run has an archive. A store that answers but refuses the archive writes still advances it; that shows as `ork.archive.sweep.unconfirmed` above zero. **Alert when it is older than a few cleanup intervals**: the sweep is blind |

(The rows above omit `ork.namespace` even though every run and task metric
carries it; `ork.runs.refused` names it explicitly. `ork.cache.outcome` —
`hit`, `miss` or `bypassed` — is set only for a cached task, so a deployment
with none keeps exactly its series, and a hit's short duration never reads as
a fast container. A fan-out item is never a metric label; `ork.item` appears
only on task-log records and attempt spans, beside `ork.cache.outcome` and
`ork.cache.miss_reason` on the span.) Under `prometheus` the
refusal counter renders as
`ork_runs_refused_total{ork_namespace="payments",ork_refusal_reason="namespace_held"}`,
by the same name derivation as every other counter here. Under high
cardinality it also carries `ork.orkflow.name` and the namespace's
`ork.ns.*` / orkflow's `ork.label.*` selection attributes — never
`ork.run_id`, because a refused submission has none.

Beside the metrics, the engine logs one `run event` record per event it
publishes — at Info when the run's sink has logs on, Debug otherwise, and
always Debug for `TASK_LOG` — carrying `run_id`, `sequence`, `event_type`,
`status`, `task_id` for a task event, `namespace` and `orkflow`, the
namespace's selection attributes, and the trace context. `sequence` is the
event's number in its run's stream, the one `StreamEvents` and the archive
order by. These records, like the projection's other per-event work, can reach
a collector out of order: a retried publish arrives late, and a run does not
wait for some publishes before it goes on — a fan-out's item events (so since
v0.2.0) and, from 0.3.0, a plain task's `TASK_SCHEDULED` and `TASK_STARTED` —
so two can be in flight at once and complete in either order. A consumer that
needs a run's order sorts its records by `sequence`.

`ORK_TELEMETRY_HIGH_CARDINALITY=true` additionally puts `ork.run_id` and
`ork.task_id` (and, on the engine's, `ork.orkflow.name`/`.version`) on the ones
above that know them — see "High-cardinality labels".

**The artifact GC's metrics** (§1, "The artifact GC") are recorded once per
pass, never by workflow code, and recording them never delays or fails a pass.
Per-namespace series follow the namespace's telemetry policy; the
`ork.deployment.gc.*` twins carry no namespace and go to the default sink.
`ork.gc.mode` and `ork.gc.grace` are reported from boot, and
`ork.gc.last_pass` and `ork.gc.last_progress` from the engine's first pass.
Every other gauge has no series until a pass gets far enough to see what it
reports, so a GC that has never got that far reads as unknown, never as a
healthy 0. A failed pass moves only `ork.gc.last_pass`, and
`ork.gc.last_progress` when it finished a run or deleted an object before it
failed.

| Metric | Labels | Emitted by |
|---|---|---|
| `ork.gc.objects`, `ork.gc.bytes` | `ork.namespace`, `ork.gc.object_class`, `outcome`, `ork.gc.reason` (`.bytes` has no reason) | engine in `delete` mode, each pass: objects `deleted` (`unreferenced`), `already_gone`, `kept` (with why) or `failed` (with why). Twins: `ork.deployment.gc.objects`, `ork.deployment.gc.bytes` |
| `ork.gc.would_delete.objects`, `ork.gc.would_delete.bytes`, `ork.gc.kept.objects` | `ork.namespace`, `ork.gc.object_class` (`kept`: and `ork.gc.reason`) | engine in `dry_run` mode: the totals of the last complete cycle of the run index, replaced only when a cycle completes. Twin: `ork.deployment.gc.would_delete.bytes`, the deployment total |
| `ork.gc.runs` | `outcome` | engine, each pass: retired runs `finished`, `carried_over` to the next pass, `waiting` on another run or the low-water mark, or `held` for good by a commit that appeared after retirement |
| `ork.gc.passes`, `ork.gc.pass.duration` | `outcome` (passes only) | engine, each pass: `completed`, `partial`, `held`, `warming` or `failed` |
| `ork.gc.mode` | `mode` | every engine, from boot: 1 for the mode in force (`off`, `dry_run`, `delete`), 0 for the others |
| `ork.gc.grace` | — | every engine, from boot: the grace in force, in seconds |
| `ork.gc.held` | `ork.gc.hold_reason` | engine: 1 for each reason the last pass was held, 0 for the others. **Alert on 1** for any reason but `local_backend` |
| `ork.gc.lowwater.unknown` | `ork.gc.lowwater_cause` | engine: 1 for the reason the last pass could not compute its low-water mark, 0 for the others |
| `ork.gc.lowwater.age`, `ork.gc.lowwater.chains` | — | engine, from a known mark: how old the oldest open or unarchived run that blocks reclaim is (0 when none does), and how many open runs the walk read |
| `ork.gc.lag`, `ork.gc.due_runs`, `ork.gc.waiting_runs` | — | engine, the last pass: how long the oldest due run has waited since it retired, and the runs carried over and waiting |
| `ork.gc.last_pass`, `ork.gc.last_progress` | — | engine: unix time of the last pass, and of the last one that finished a run or deleted an object (the engine's start until then). **Alert** when the last pass is older than a few intervals, and when runs are due and progress is older than several |
| `ork.gc.store_versioned` | — | engine: 1 when the bucket keeps versions, so a delete only adds a delete marker |

**Retention cleanup's metrics** (§1, "Retention cleanup and bucket lifecycle
rules") are recorded once per pass; recording never delays or fails a pass,
and a pass the engine's shutdown stopped is not recorded.
`ork.cleanup.enabled`, `ork.cleanup.interval` and `ork.cleanup.retention_buffer`
are reported from boot, cleanup off included. `ork.cleanup.last_pass` and the
retention lag are reported once a walk of the whole run index completes; a
walk that could not read some run's cleanup state or execution has unknown lag
and is no walk for them: `last_pass` stops advancing, so it goes stale through
an outage, and the deployment lag stops reporting rather than repeat an old
value. Per-namespace series follow the namespace's telemetry policy; the twins
carry no namespace and go to the default sink.

| Metric | Labels | Emitted by |
|---|---|---|
| `ork.cleanup.enabled`, `ork.cleanup.interval`, `ork.cleanup.retention_buffer` | — | every engine with metrics, from boot: 1 when cleanup is on, and the interval and retention buffer in force, in seconds |
| `ork.cleanup.runs` | `ork.namespace`, `outcome` | engine, each run a pass decided on: `retired`, `failed` (a step failed; a later pass tries again), `not_archived` (due, but its archive body is not written yet), `still_running` (archived, yet the cluster says it is executing; refused) or `not_found_not_due` (its execution is missing before its run retention; kept). Twin: `ork.deployment.cleanup.runs` |
| `ork.cleanup.objects`, `ork.cleanup.bytes` | `ork.namespace` | engine: run-scoped objects and bytes retirement removed |
| `ork.cleanup.passes`, `ork.cleanup.pass.duration` | `outcome` | engine, each pass: `completed` (it reached the end of the index), `drain` (it stopped at a full batch and the next pass continues at once) or `failed` (the walk itself failed: the policy, the namespace list, the index list) |
| `ork.cleanup.errors` | `ork.cleanup.step` | engine, each failure, by the step that failed: `policy`, `namespaces`, `backstop`, `list`, `state`, `lookup`, `archive_check`, `retire`, `delete`, `mark` |
| `ork.retention.backstop.refused` | `outcome` | engine, each time the cluster refuses the engine the right to set its namespace's retention, at boot or in a cleanup pass: `covered` (the retention it keeps is at least the backstop) or `short` (it is less; the boot refuses) |
| `ork.temporal.retention_check` | `outcome` | engine, each archive sweep pass: whether the cluster's retention holds what the maximum run retention needs: `confirmed`, `short` or `failed` (it could not be read; never a pass) ("A cluster OrkStack does not administer") |
| `ork.temporal.retention_short` | — | engine, each archive sweep pass that checked: seconds the cluster's retention is short of what is needed, 0 when it is not. **Alert above 0** |
| `ork.cleanup.last_pass` | — | engine: unix time of the last complete walk whose every run could be read. **Alert** when cleanup is enabled and it is older than three intervals |
| `ork.cleanup.retention_lag` | `ork.namespace` | engine, from the last walk that could tell: how far past its own due time the most overdue run the walk left unretired is, 0 when none is. Twin: `ork.deployment.cleanup.retention_lag`, the deployment maximum |

A due run whose execution is missing and that a pass held, because too many of
its runs were missing early, has no outcome of its own: the artifact GC's hold
`executions_missing` (`ork.gc.held`) says so while it lasts.

**Webhook, schedule and trigger metrics** are recorded on each namespace's
sink, as every other namespaced record is, and dropped while its policy is
unknown. A schedule's name (`ork.schedule`) and a webhook's id
(`ork.webhook.id`) are labels only with `telemetry.object_labels` on.

| Metric | Labels | Emitted by |
|---|---|---|
| `ork.webhook.attempts` | `ork.namespace`, `ork.webhook.class` (`2xx`…`5xx`, `transport`, `not_sent`, `blocked`), `outcome` (`delivered`, `retry`, `final_failure`), `ork.webhook.attempt` (`1`…`9`, `10+`) | engine, each attempt a delivery makes; counted at least once |
| `ork.webhook.attempt.duration` | `ork.namespace`, `ork.webhook.class` | engine: how long the attempt's request took |
| `ork.webhook.deliveries`, `ork.webhook.delivery.attempts`, `ork.webhook.delivery.latency` | `ork.namespace`, `outcome` (`delivered`, `final_failure`) | engine, at most once per delivery record written: the attempts it took and how long after it was queued it settled. A delivery whose record could not be written, and the attempt a lost worker never reported, are not counted |
| `ork.webhook.not_queued` | `ork.namespace`, `reason` (`body_unencodable`, `body_unstored`, `body_too_large`, `not_started`, `unknown`) | engine, each delivery that could not be queued and so made no request |
| `ork.webhook.deliveries_withheld` | `ork.namespace`, `reason` (`plaintext_not_acknowledged`) | engine, each delivery of a run whose data is encrypted that was never started for a subscription, because the subscription has not accepted that run's data in plaintext (docs/WEBHOOKS.md) |
| `ork.schedule.fires` | `ork.namespace`, `outcome` (`started`, `refused`, `unavailable`, `skipped`, `not_started`), `ork.refusal.reason` (refused only: `invalid_argument`, `not_found`, `failed_precondition`, `resource_exhausted`, `permission_denied`, `internal`) | engine, each try of a fire's preparation: `started` means the run was prepared; a try that is `unavailable` is retried within the fire's budget, and a fire whose budget runs out is counted only by its tries, as is a fire whose concurrency limit could not be checked; `skipped` and `not_started` are a fire a concurrency limit kept from starting a run (docs/ORKFLOW_SCHEDULES.md), counted at the preparation only |
| `ork.schedule.fire.lag` | `ork.namespace` | engine: how long after its nominal time a fire that started or was refused was prepared; a backfill is as late as the time it stands in for |
| `ork.schedule.requests` | `ork.namespace`, `action` (`create`, `update`, `delete`, `pause`, `resume`, `fire`, `backfill`) | API, each schedule request that succeeded |
| `ork.trigger.invocations` | `ork.namespace`, `outcome` (`started`, `unauthenticated`, `not_found`, `invalid_argument`, `refused`, `unavailable`, `conflict`, `internal`) | API, each HTTP trigger invocation; one that named no trigger carries no namespace and goes to the default sink |

**At-least-once, not exactly-once.** A run or task's terminal metric is
recorded from the projection that observes its lifecycle event; a replica that
crashes and is retried, or an event redelivered after a partial failure, can
record the same terminal transition more than once. Treat these as you would
any other at-least-once counter: `rate()` and `increase()` over a window are
stable under an occasional duplicate, a raw total compared across two points in
time is not. Durations are likewise taken from the run or task record's own
`started_at`/`finished_at` snapshot timestamps, not measured by a timer live in
the process that recorded them, so a duration can be recorded once, late, well
after the interval it describes actually elapsed — a metrics backend that
prefers "arrived recently" over "happened recently" will place it there.

### Event-source metrics

A source host (an Orker that hosts instances, "Source hosts") measures what its
instances of event sources do: the messages they receive and settle, their
waits, and their containers. Every number below is the Orker's, per process,
and an Orker that exports no metrics is invisible to them: an alert that reads
one then says nothing, which looks like health. Count the source hosts that
export by what the engine's inventory says, and export from the engines at the
least. A source host reports whether its default sink exports metrics in `DescribeOrker`
(`ServiceHost.metrics_exported`, which the engine's `source_hosts` gauge reads), and one
whose default sink exports none logs a warning at boot saying its alerts are blind; it is warned and reported, never
refused. It is the default sink that counts, not any sink: the twins, the receipts, the
count of dropped records and every namespace that selects no sink live there, and the alerts read those. Nothing in OrkStack's UI or CLI reads these.

Each namespaced series is bound to the instance it belongs to, and goes to the
sink its namespace's telemetry policy selected when the instance was
confirmed: its telemetry selection arrives with its first accepted
confirmation. A change of policy reaches an instance at its next attempt (a new
revision, a restart, or a restart after a failure; `orkctl event-source
restart` makes one). Until that first confirmation, and for a sink this Orker
does not declare, a namespaced record is dropped and counted as
`ork.telemetry.records_dropped` (`unrouted`, `sink_unknown`, and `sink_no_metrics`
for a sink that exports no metrics): never held for later, and never sent to the
default sink. A record that the twins would have taken and could not (`sink_no_metrics`
where the default sink exports none, `instruments_failed` where they could not be
built, which is not tried again), or whose recording failed with a panic
(`record_panicked`, logged with its stack at most once a minute), is counted the
same way, and so is an instance whose gauges have no sink to go to, once for
each reason, however often it is collected. The twins carry no namespace and no name, and go to the
default sink for every namespace. Telemetry never blocks or fails a delivery.

`ork.event_source.image` is the source's `uses:` where it is a first-party
name (`nats_jetstream`, `nats`, `sqs`), else `other`: no first-party image ships
in this release and an Orker's specs do not carry `uses:`, so it is `other`.
A label an image or the engine makes up never becomes a value: `reason` is one
of OrkStack's own `MESSAGE_*` reasons or `other`, and `cause` a closed set.

| Metric | Kind, unit | Labels | Meaning |
|---|---|---|---|
| `ork.event_source.messages` | counter, `{message}` | `ork.namespace`, `ork.event_source.name`, `.image`, `.outcome`, `.reason`, `.cause` | deliveries settled, by outcome (`accepted`, `duplicate`, `filtered`, `rejected`, `released`, `dead_lettered`, `dropped`). `reason` is set for `rejected`, `released`, `dead_lettered` and `dropped`; `cause` for `released`, `dead_lettered` and `dropped`: `rejected` (the message itself), a wait's `admission`, `pool`, `rollout`, `outage`, `timeout`, `engine`, `broker`, `accept_failing`, or `stopped` |
| `ork.event_source.accept.duration` | histogram, `s` | `ork.namespace`, `ork.event_source.name`, `.image`, `.outcome` | from a message being handed over to its verdict, parking included |
| `ork.event_source.message.age` | histogram, `s` | the source's three | for each accepted delivery whose message has a publish time: from that time to the verdict that started its run |
| `ork.event_source.message.size` | histogram, `By` | the source's three | body size of each message handed over |
| `ork.event_source.in_flight` | up-down counter, `{message}` | the source's three, `ork.event_source.phase` (`accepting`, `parked`) | messages this process's instances hold now |
| `ork.event_source.oldest_in_flight` | gauge, `s` | the source's three | age of the oldest message this process holds for the source; 0 when none. A value above 15 minutes is a fault |
| `ork.event_source.waits`, `ork.event_source.wait.duration` | counter `{wait}`, histogram `s` | the source's three, `ork.event_source.wait.cause` (`admission`, `pool`, `rollout`, `outage`, `timeout`, `engine`, `broker`, `uncertain`) | times an instance began to wait, and how long each wait lasted, recorded when it ends |
| `ork.event_source.recurrences` | counter, `{recurrence}` | the source's three, `ork.event_source.wait.cause` | times a message tried after every probe passed still could not be accepted; each costs that message one delivery |
| `ork.event_source.probes` | counter, `{probe}` | the source's three, `ork.event_source.probe.result` (`admitted`, `refused`) | rounds of probes made while waiting, and retries of a parked message |
| `ork.event_source.throttled` | counter, `{poll}` | the source's three | polls that had to wait for the source's rate first |
| `ork.event_source.leases.lost` | counter, `{message}` | the source's three, `ork.event_source.lease.lost` (`lease_lost`, `hold_expired`) | messages given back with no acknowledgement taking effect, each to be delivered again; `hold_expired` is the Orker giving no verdict in time, a fault of the Orker's |
| `ork.event_source.errors` | counter, `{error}` | the source's three, `ork.event_source.error.kind` | every failure that is not an outcome: `poll`, `settle`, `check` (a container's check that begins to fail), `confirm`, `offer`, `start`, `upload`, `receipt`, `log`, `record`, `late` (a step past its deadline, counted when the deadline passes), `local` (the container could not hand a message over: the image's fault), `internal`, `panic` (a panic in the Orker's own code for an instance, which ends that attempt as `SERVICE_HOST_STALLED`: it is never swallowed), `after_end` (a second answer to a poll found once the lanes ended, or a later non-empty ending after the attempt's ending was recorded: logged and counted, never changing the ending). A delivery whose settle did not take effect is no `messages` or `message.age` count: it is counted when it is settled |
| `ork.event_source.lanes.wedged` | gauge, `{lane}` | the source's three | lanes of this process's instances waiting on a step past its deadline |
| `ork.event_source.confirm.age` | gauge, `s` | the source's three | seconds since the engine last confirmed this process's instances of the source; the largest among them; absent before the first |
| `ork.event_source.logs.dropped` | counter, `By` | the source's three | bytes of an instance's output its log budget dropped |
| `ork.event_source.buffer.dropped` | counter, `{message}` | the source's three, `ork.event_source.buffer.when` (`running`, `stopped`) | messages an at-most-once image reported it received and never handed over (its `broker.dropped`, as increments): the image's word, in no outcome |
| `ork.event_source.consumers` | gauge, `{consumer}` | the source's three | instances of the source this process runs and finds ready, polling or waiting |
| `ork.event_source.receive.last_success` | gauge, `s` | the source's three | unix time of the last poll of the source this process had answered without error, quiet polls included |
| `ork.event_source.instance.ends` | counter, `{attempt}` | the source's three, `ork.event_source.instance.end` | attempts of an instance that ended: `stopped`, `rotated`, `evicted`, `not_held`, `not_permitted`, `stop_stuck`, `unfit`, `not_ready_in_time`, `contract`, `policy`, `credentials`, or `failed`. An Orker that dies counts nothing |
| `ork.event_source.backlog.messages`, `ork.event_source.backlog.unacknowledged`, `ork.event_source.backlog.redelivered`, `ork.event_source.dead_letter.messages` | gauge, `{message}` | the source's three | the broker's counts as the image last reported them, the largest among this process's instances (one broker object). Absent where the image gave none and once its report is older than three status intervals, never zero |
| `ork.event_source.receipts` | counter, `{record}` | `ork.event_source.receipt.result` (`written`, `dropped`) | receipt records attempted, on the default sink alone with no namespace; a `dropped` one is a delivery's decision that was not recorded |

The twins are the same kind and unit as their originals, on the default sink,
and carry the closed values alone: `ork.event_source.image`, and
`ork.pool` where it says so.

| Twin | Labels | Across processes |
|---|---|---|
| `ork.deployment.event_source.messages` | `.image`, `.outcome`, `.reason`, `.cause` | `sum` |
| `ork.deployment.event_source.errors` | `.image`, `.error.kind` | `sum` |
| `ork.deployment.event_source.recurrences` | `.image`, `.wait.cause` | `sum` |
| `ork.deployment.event_source.instance.ends` | `.image`, `.instance.end`, `ork.pool` | `sum` |
| `ork.deployment.event_source.dead_letter.messages` | `.image` | `max`, never `sum`: the sum over the sources whose depth this process knows now, one for each source; no series when it knows none |
| `ork.deployment.event_source.consumers` | `.image`, `ork.pool` | `sum` |
| `ork.deployment.event_source.oldest_in_flight` | `.image` | `max`: the largest among this process's instances; 0 when it holds nothing (the series is `other`'s, at 0, when no instance is live) |
| `ork.deployment.event_source.lanes.wedged` | `.image`, `ork.pool` | `sum` |
| `ork.deployment.event_source.confirm.age` | `ork.pool` | `max` |
| `ork.deployment.event_source.receive.stalest_age` | `.image` | `max`: among this process's instances that are polling, not waiting, the longest time since one's last poll was answered without error; 0 when none is polling (the series is `other`'s, at 0, when no instance is live) |

Counters add across processes (`sum`); `consumers`, `receive.last_success` and
`oldest_in_flight` are one value per Orker and source. The `ork.event_source.*`
series of the table above are Prometheus's `ork_event_source_messages_total`
and the like by the usual derivation (a unit `s` adds `_seconds`, `By` adds
`_bytes`, a counter `_total`). A message lost before OrkStack saw it, and an
Orker that is not running or exports nothing, are in no metric.

The engines measure their own side: what each replica's host service
answered, what its reconcile pass did, the pauses OrkStack wrote itself, and
what a source's workflow found when it loaded. Each is per replica. A pause
belongs to its namespace and goes to its selected sink only, as an Orker's
namespaced records do, and so does a source's `state`; every other engine
metric, and the twins of both, carries no namespace and goes to the default
sink. A value outside a closed
set is logged once and not recorded.

| Metric | Kind, unit | Labels | Meaning |
|---|---|---|---|
| `ork.event_source.pauses` | counter, `{pause}` | `ork.namespace`, `ork.event_source.name`, `.image`, `ork.event_source.pause.code` | pauses OrkStack wrote itself, by code: `EVENT_SOURCE_REFUSED`, `EVENT_SOURCE_ALL_REJECTED`, `EVENT_SOURCE_SETTLE_FAILING`, `EVENT_SOURCE_SETTLE_UNANSWERED`, `EVENT_SOURCE_INSTANCE_FAILED`. A person's pause is not counted |
| `ork.event_source.reconcile.age` | gauge, `s` | none | seconds since this replica last completed a reconcile pass; absent before its first |
| `ork.event_source.reconcile.actions` | counter, `{action}` | `ork.event_source.reconcile.what`, and `ork.event_source.reconcile.cause` on `handover_withheld` alone | what this replica's passes did: `described`, `describe_failed`, `started`, `start_unanswered`, `sync`, `handover`, `handover_withheld` (a walk that had a source to hand over and told nobody, because what the pools are spoken for could not be counted: `cause` is `index`, `describe` or `count`), `reroute`, `report`. On a deployment where nothing changes only `described` rises |
| `ork.event_source.revoke_ignored` | counter, `{signal}` | `ork.pool` | revoked observations this engine did not relay: the mint answered a revoke of a spec and save that no slot or replacement of the source runs, read from its workflow for that check alone. One that rises is a mint for a save the source no longer runs, or a stale request |
| `ork.deployment.event_source.continuations` | counter, `{continuation}` | `ork.event_source.continuation.how` (`idle`, `forced`, `limit`, `handover`, `abandoned`) | continuations of a source's workflow, by how each came, counted by the new execution's first load that answers |
| `ork.deployment.event_source.document_missing` | counter, `{load}` | none | loads of a source's workflow that found its document missing ("A source with no document"); a source left so adds one at each load, every fifteen minutes at most, while the log says it once a day |
| `ork.deployment.event_source.instances` | gauge, `{instance}` | `ork.pool`, `ork.event_source.instance.state` | instances per pool as the cluster reports them to this replica's last completed pass: `running`, `pending` (scheduled, no source host took it), `retrying` (scheduled again after a failed attempt), `stopping` (every stop asked and not finished, however recent: a stuck stop is this series standing for a minute, which an alert says with `for: 1m`, not a narrower gauge); every state of a pool the pass saw is reported, 0 included |
| `ork.deployment.event_source.instances_wanted` | gauge, `{instance}` | `ork.pool` | how many instances should be running: the sources that are not paused, held or being deleted. Above `instances{state="running"}` it says something should run and does not; a start or a roll makes that true briefly, so an alert on it needs a `for` |
| `ork.deployment.event_source.revoke_pending` | gauge, `{source}` | `ork.pool` | sources whose workflow holds a revoke observation (`EVENT_SOURCE_REVOKE_PENDING`); one standing past twice the hold-down is a check that cannot read |
| `ork.deployment.event_source.unknown_end_reasons` | gauge, `{source}` | `ork.pool`, `ork.event_source.reason` | sources whose workflow met an end it did not know in the last day (`EVENT_SOURCE_UNKNOWN_END_REASON`). `reason` is the end's reason where it is one of this engine's own, else `other`; the raw reason is only in the warning |
| `ork.deployment.event_source.sources_history_high` | gauge, `{source}` | none | sources whose workflow's history is past twice its budget: on their way to a continuation that restarts their instances; one that stays here is waiting for a pending change to end |
| `ork.deployment.event_source.source_hosts` | gauge, `{orker}` | `ork.pool`, `ork.orker.fit`, `ork.orker.metrics` (`true`, `false`) | source hosts in the inventory per pool, by whether each is fit to host and whether its default sink exports metrics (`DescribeOrker`'s `ServiceHost`). It comes from the inventory, so it says how many source hosts export nothing even where none does; an Orker that does not answer is not counted, and an inventory that cannot be read leaves no series until a read can. Each replica reads it after each of its passes, beside the pass and never holding it up, one read at a time: one `DescribeOrker` per Orker, per replica, per reconcile interval |
| `ork.event_source.state` | gauge, `{source}` | `ork.namespace`, `ork.event_source.name`, `.image`, `ork.event_source.state` (`active`, `starting`, `waiting`, `paused`, `invalid`, `unreachable`) | 1 for the state each source is in, 0 for the others, as this replica derives it after each pass from that pass's describe, by the rules `orkctl event-source get` follows. A source being deleted, or on an engine that cannot run sources, is in none. `active` includes a source whose accepts fail: the gauge does not read receipts, and `orkctl event-source get` shows it as `WAITING` (`ACCEPT_FAILING`) |
| `ork.deployment.event_source.state` | gauge, `{source}` | `.image`, `ork.event_source.state` | how many sources this replica derives in each state, every state reported, 0 included |
| `ork.deployment.event_source.sources_unapplied` | gauge, `{source}` | `ork.event_source.unapplied.why` | sources whose instances are not what their document asks for, a source once for each why that is so of it, every why reported: `revision_failed` (the newest revision was tried and did not work; the last good one runs), `waiting_for_room` (a new revision's instance waits for a source host with room), `retrying` (a new revision's instance failed and is started again), `not_converged` (being started, or nothing of it runs yet), `handover_pending` (it runs on a release the cluster no longer routes to and has not been handed over), `blocked` (no engine of its release is left to run it), `deleting` (marked by a delete more than ten minutes ago, its workflow still open), `deleted_reappeared` (a deleted source's document is back in the store; nothing runs for it) |
| `ork.deployment.event_source.door.requests` | counter, `{request}` | `ork.event_source.door.rpc` (`confirm`, `report`, `offer`, `start`, `probe`, `pause`), `ork.event_source.door.disposition` | calls of the host service answered, by RPC and the answer's disposition (`ok`, `proceed`, `accepted`, `duplicate`, `reject`, `wait`, `uncertain`, `stop`, `refresh`, `upload_again`, `refused`). A call refused with an error, such as a credential that may not call, counts as `refused` |
| `ork.deployment.event_source.door.duration` | histogram, `s` | `ork.event_source.door.rpc` | how long each call took, with the buckets of `accept.duration` |

The gauges are read from this replica's last completed reconcile pass, from
the first one on; before it there is no series. Across replicas take the
`max`. The three state gauges are derived beside the pass, never holding it
up, one derivation at a time and within a minute: a derivation that runs past
it changes nothing, and the gauges keep the last one. Beside the pass's own
describes, a derivation reads each running attempt's confirm record until it
has seen it confirmed, asks once per namespace and pool whether a source host
polls it, and reads the releases once, per replica, per reconcile interval.
It remembers at most 4,096 confirmed attempts and starts over when that is
reached, reading their records again.
A source whose describe failed in that pass is in none of the three.

The pause's twin is `ork.deployment.event_source.pauses`, labelled
`.image` and `.pause.code`, summed across replicas.

### Named sinks

`ORK_TELEMETRY_SINKS` declares every OTLP destination this deployment has,
once, so a namespace can later pick one by name instead of every deployment
carrying its own copy of the `OTEL_*` environment. Unset, or set to a document
with no `default:` entry, the `OTEL_*` environment IS the default sink and
nothing here changes anything above.

```yaml
sinks:
  default:
    endpoint: http://otel-collector.internal:4318
  datadog:
    endpoint: https://otlp.datadoghq.com
    headers:
      DD-API-KEY:
        source: env:DD_API_KEY
  loki-tempo:
    logs_endpoint: http://loki.internal:3100/otlp
    traces_endpoint: http://tempo.internal:4318/v1/traces
    metrics_endpoint: http://otel-collector.internal:4318/v1/metrics
```

A sink name is a name (`^[a-z][a-z0-9_]{0,63}$`) — it becomes a label and a
selector a namespace names. `endpoint` is the base URL used for any signal
that has no more specific `logs_endpoint`/`traces_endpoint`/`metrics_endpoint`;
at least one of the two must resolve for every signal this deployment has
switched on for that sink, or boot refuses with the sink's name and the
missing signal. A header's value is either a literal `value` or a `source` of
`env:NAME` or `file:/path` — the same two schemes activity `secrets:` already
use (`docs/DSL.md`) — and exactly one of the two, never both and never
neither.

**Secrets never appear in this document, in a boot log line, or in an error.**
`SinkTable.String()`, used everywhere a sink table is logged, names a sink's
endpoints and its header NAMES only, never a header's value or its source: a
source names an environment variable or a file path, which is close enough to
a value that printing it defeats the point. An unresolvable header — the named
environment variable unset, the named file unreadable — refuses boot, naming
the sink and the header: a collector silently receiving a blank `DD-API-KEY`
and rejecting every export is a harder outage to diagnose than a process that
never started.

**Named sinks never open a listener.** `/metrics`, and the process's own logs
and the Temporal SDK's own metrics, stay on the default sink — a named sink
only ever receives what a namespace's runs and tasks route to it (task spans,
task-scoped metrics, and, with task-log export on, that namespace's task log
lines), plus an event-source instance's after-end contract warning, which goes
to the sink its confirmation selected (and local stderr; an undeclared or
logless sink leaves it local only). Set `ORK_TELEMETRY_SINKS` identically on
`ork` and `orker`: a namespace's policy names a sink by the same string on both
binaries, and a name only `orker` (or only `ork`) knows resolves nothing on the
other.

A few more behaviors worth stating precisely:

- A named sink carries exactly the signals it declares an endpoint for — a
  sink with no `logs_endpoint` (and no `endpoint` to fall back to) simply
  exports no logs for the namespaces that select it, the same way it exports
  no traces or metrics without those endpoints. A sink with *no* endpoint at
  all (`endpoint`, `logs_endpoint`, `traces_endpoint`, and
  `metrics_endpoint` all unset) is refused at boot, naming the sink: a named
  destination that could never export anything is a configuration mistake,
  not a signal-by-signal choice.
- A sink is built, and can be selected, whenever `ORK_TELEMETRY_SINKS`
  declares it — even when no `OTEL_*_EXPORTER` environment variable is set
  at all. The two are independent: `OTEL_*` controls the deployment's
  *default* sink, and a named sink's own table entry is what builds it. A
  namespace can therefore enable task logs on a named sink alone, with no
  `OTEL_*` variable set anywhere in the deployment.
- The `default:` entry in `ORK_TELEMETRY_SINKS`, when present, merges
  `OTEL_EXPORTER_OTLP_HEADERS` underneath its own headers rather than
  replacing it: a header the `default:` entry sets wins on that key, and
  every other header from `OTEL_EXPORTER_OTLP_HEADERS` still applies.
- A namespace whose stored `telemetry.sink` names a sink no longer declared
  in `ORK_TELEMETRY_SINKS` (the table shrank since the namespace was
  configured), or that one process declares and another does not, has its
  run's records dropped on any process that does not declare it: its run
  metrics, task logs and attempt spans are never sent to the default sink,
  and the run itself is unaffected. Each dropped record is counted on the
  default sink as
  `ork.telemetry.records_dropped{ork.telemetry.signal, reason="sink_unknown"}`,
  and each process logs one warning per unknown sink name (not one per run).
  A record here is a task log line, an attempt's span or its metrics, or a
  run event's metrics. The count is exported only when the default sink
  exports metrics; otherwise the warning is the only sign.
  The engine also logs a warning at boot naming every such namespace. Since
  every process of a deployment should declare the same sinks, a non-zero
  count is drift to fix in `ORK_TELEMETRY_SINKS`.

#### Where a namespace's records go

A record that carries a namespace leaves only on that namespace's own sink,
never on the default sink by fallback:

- A run's records (its run and task metrics, its task logs, its attempts'
  spans and metrics) go to the sink the run pinned at submit. The Orker's
  records are all of this kind: it reads no registry.
- The engine's other namespaced records, which no run's selection names (a
  run's continuation metrics today), go to the namespace's sink through the
  engine's policy cache: each namespace's sink and task-log setting, held in
  memory and replaced once a minute by the `telemetry_policy` census
  ("Censuses"). A refresh that cannot read the registry keeps the last good
  copy.
- The first load reads every namespace's document. It runs before the engine
  serves, bounded at 30 seconds. Past that
  bound the engine starts anyway, logs a warning, and drops those records as
  `unrouted` until a refresh succeeds.
- A namespace the cache does not hold yet (one just created) starts one
  lookup of that namespace, off the record's path, and its records are dropped
  as `pending` until the lookup answers. A namespace the registry does not
  hold is dropped as `unrouted` until the next refresh. A lookup that cannot
read the registry is logged at Warn, and its namespace's records are dropped
as `lookup_failed` until a later lookup or refresh reads it.

Every drop is counted on the default sink as
`ork.telemetry.records_dropped{ork.telemetry.signal, reason}`, with reason
`pending`, `unrouted`, `lookup_failed`, `sink_unknown` or
`instruments_failed` (a sink whose instruments could not be built, logged
once per sink). `pending` is a namespace being created and needs no action;
the others, when they persist, are faults to fix. When the default sink
exports no metrics, the first drop of each signal and reason is logged at
Warn instead.

A process log line that names a namespace's own objects goes through
`telemetry.TenantAttrs`: for a namespace on another sink, or one the cache
cannot route, it carries the namespace, opaque ids and closed values only,
never a name the namespace's users chose (an Orkflow's, a schedule's). The
engine's `run event` line decides from the sink its run pinned: a run on
another sink logs its run id, sequence, event type, status and namespace, and
no task id, Orkflow name or selection attribute; a run on the default sink
logs them all.

#### Operator twins

Each instrument an operator alert reads has a twin named
`ork.deployment.<name>`, recorded for every namespace on the default sink
only. A twin carries no namespace, no Orkflow or other authored name and no
selection attribute: only closed values and the pool. A namespace on another
sink is visible on the default sink through its twins alone.

| Twin | Labels |
|---|---|
| `ork.deployment.runs` | `status`, `ork.run.resumption`, `ork.failure.reason` |
| `ork.deployment.tasks` | `status`, `failure_category`, `ork.failure.reason`, `ork.pool`, `ork.cache.outcome` |
| `ork.deployment.runs.refused` | `ork.refusal.reason` |
| `ork.deployment.run.continuations` | `outcome` |
| `ork.deployment.orker.tasks` | `ork.pool`, `outcome`, `ork.failure.reason` |
| `ork.deployment.orker.task.wait.duration` | `ork.pool` |
| `ork.deployment.orker.memo.lookups` | `ork.pool`, `ork.cache.outcome` |
| `ork.deployment.orker.memo.writes` | `ork.pool`, `outcome` |
| `ork.deployment.orker.task.oom_kills` | `ork.pool` |
| `ork.deployment.orker.task.oom_unknown` | `ork.pool` |
| `ork.deployment.orker.task.usage.unmeasured` | `ork.pool`, `ork.unmeasured_reason` |
| `ork.deployment.event_source.*` (messages, errors, recurrences, instance.ends, dead_letter.messages, consumers, oldest_in_flight, lanes.wedged, confirm.age, receive.stalest_age, pauses, continuations, document_missing, instances, instances_wanted, revoke_pending, unknown_end_reasons, sources_history_high, source_hosts, state, sources_unapplied, door.requests, door.duration) | `ork.event_source.image` and the closed values each says, `ork.pool` where it does ("Event-source metrics") |

Twins are exported only when the default sink exports metrics.

### Per-namespace policy

A namespace's `TelemetryPolicy` — set through `orkctl namespace create` /
`update` — chooses **where among the deployment's declared sinks**, never a
destination or a credential of its own:

```bash
orkctl namespace update payments \
  --telemetry-sink datadog \
  --task-logs enabled \
  --telemetry-attribute team=payments \
  --telemetry-attribute cost-center=eng-42
```

- `--telemetry-sink` names a sink from `ORK_TELEMETRY_SINKS` by name; unset or
  empty means the deployment's default sink.
- `--task-logs` is `enabled`, `disabled`, or `inherit` (the default): it
  overrides the Orker's own `ORK_ORKER_TASK_LOG_EXPORT` for this namespace's
  runs either way, or leaves the Orker's default in force.
- `--telemetry-attribute key=value` (repeatable; a later `update` replaces the
  whole set) is stamped as `ork.ns.<key>` on every signal of this namespace's
  runs. At most 16 entries, keys `^[a-z][a-z0-9_.-]{0,63}$`, values at most 256
  bytes and free of control characters — this is operator/admin input
  rendered verbatim by `orkctl namespace get` and the UI's namespace page.

**Precedence.** A run's sink and its attributes are decided once, at submit,
from the namespace's policy — there is no per-run or per-orkflow override of
either. An orkflow's own `labels:` (docs/DSL.md) ride along too, but only as
attributes: at most 32 of them are stamped `ork.label.<key>` beside the
namespace's `ork.ns.<key>` (see docs/DSL.md for the export boundary's
sanitizing and 32-entry cap), and an orkflow author can add signal but never
choose a sink.

The task-log switch is the one exception to "decided once, at submit": with
`task_logs: inherit` (the default — the namespace set no override), the
*effective* switch for a given attempt is whichever Orker executes that
attempt's own `ORK_ORKER_TASK_LOG_EXPORT`, read when the Orker picks up the
task, not the namespace's policy at submit time. `enabled` and `disabled`
still override every Orker's own setting outright; only `inherit` defers to
the executing Orker. This means two attempts of the same task, retried onto
two Orkers configured differently, can export task logs differently even
though the namespace's policy never changed — and a rolling deploy that
changes an Orker's `ORK_ORKER_TASK_LOG_EXPORT` mid-run can do the same across
retries of one run. Set `ORK_ORKER_TASK_LOG_EXPORT` identically on every
Orker of a pool to avoid this: a namespace relying on `inherit` is relying on
the pool's Orkers agreeing with each other, not on any one of them.

`orkctl namespace get` (and the namespace page in the UI) shows the resolved
policy — sink, task-log override, attributes — exactly as stored. `inherit`
(the `task-logs` default, and an unset `telemetry-sink`) means literally that:
this namespace decided nothing, and the Orker's own default or the deployment
default sink applies, the same shape `run_retention` already uses for "this
namespace set no value of its own."

**Validation errors an admin will see:** an unset or blank sink name resolves
to default silently, but a sink name that is not in the deployment's own table
is refused (`orkctl namespace create/update` reports it, naming the sink and,
where the CLI can reach it, the sinks that do exist); an attribute key outside
`^[a-z][a-z0-9_.-]{0,63}$`, a value over 256 bytes or containing a control
character, or a key starting `ork.`, `service.`, or `host.` (reserved for the
platform's own attributes) is likewise refused rather than silently dropped or
truncated.

A namespace can only ever *select* a sink an operator already declared, never
name an endpoint or a credential of its own — the same reason `pool:` in an
orkflow selects among Orkers the operator has running rather than naming a
host: a tenant's own document is untrusted input, and untrusted input that
could steer telemetry at an arbitrary destination is untrusted input that
could exfiltrate the namespace's own attributes and task output to it.

### High-cardinality labels

`ORK_TELEMETRY_HIGH_CARDINALITY=true` adds `ork.run_id`, `ork.task_id`,
`ork.orkflow.name` and `ork.orkflow.version` to every `ork_*` metric that
knows them. This is a deliberate trade-off, not a strict improvement: every
distinct run becomes its own time series, which is fine for a small
deployment or a metrics backend with short retention, and expensive at scale —
a busy deployment can turn one counter into millions of series. Off by
default for that reason; turn it on when you want per-run metrics and have
priced what your backend charges for the cardinality.

### Task logs

Task output is always durable, whether or not any of this is configured:
every stdout/stderr line an activity container writes keeps flowing to object
storage as numbered chunks and out through the streaming API and UI (§1,
"Live task logs"). `ORK_ORKER_TASK_LOG_EXPORT=true` adds a second, independent copy —
each line is also emitted as an OTel log record (requires
`OTEL_LOGS_EXPORTER=otlp`), carrying `ork.stream` (`stdout`, `stderr`, or
`ork` for the Orker's own framing), `ork.run_id`, `ork.task_id`,
`ork.attempt`, `ork.item` (a fan-out item), `ork.namespace`,
`ork.orkflow.name`/`.version`/`.digest`, and `ork.pool`. It is off by default because its volume is exactly the workloads'
own output — a chatty task doubles its log traffic the moment this is turned
on.

Nothing here touches the OCI Activity Contract. An activity image needs no
agent, sidecar, SDK, environment variable, or file to have its logs exported
this way — the Orker does the whole thing from outside
(`docs/OCI_ACTIVITY_CONTRACT.md`, §3.6).
