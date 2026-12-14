# Run it locally

Start the whole OrkStack stack on your machine with one command, then create an example Orkflow and run it. It takes a few minutes, most of it the first build.

## What you need

- Docker, with Compose v2.
- git, to clone the repository.

Nothing else. There is no toolchain to install and no database to set up. The compose file starts Temporal, an S3-compatible object store, an image registry, Dex for signing in, NATS, Moto and Vault for the examples, the engine (which serves the UI) and one Orker, each in its own container.

## 1. Start the stack

Run these in a folder where you keep your projects. The first line clones the repository and moves into it:

```bash
git clone -b main https://github.com/orkstack/orkstack.git && cd orkstack
docker compose up --build -d --wait
alias orkctl='docker compose run --rm --no-deps orkctl'
orkctl orkflow create examples/each-fan-out.ork.yaml
orkctl run submit each-fan-out -w
```

The first `up` builds every image from your clone, which takes a few minutes. Later runs reuse Docker's build cache. The command returns once every service passes its health check.

The `alias` runs `orkctl` from the image the stack built, so you install nothing else. The container sees the clone's folder read-only, which is enough for `orkctl orkflow create examples/...`. It presents the admin token the stack signed when it started, so it needs no sign-in. `docker compose logs identity` prints that token.

<!-- site-media: cli-quickstart -->

## 2. Open the UI

Open http://localhost:8080. The engine serves the UI beside its API, and sends you to Dex to sign in:

1. Your browser warns that Dex's certificate is not trusted. The stack made it for this machine when it started. Accept it.
2. Sign in as `dev@example.test`, with the password `password`.

The run you just started is in the Runs list.

The Temporal UI is on http://localhost:8233, and Grafana, with OrkStack's dashboards, logs and traces, on http://localhost:3000. These addresses listen on this machine only. Everything a task prints reaches Grafana's logs too, secret masking aside; set `ORK_ORKER_TASK_LOG_EXPORT: "false"` on the `orker` service in `compose.yaml` to stop that.

The stack keeps finished runs a day, then retires them, and delivers webhooks to a receiver on its own network, which prints what it is sent.

The engine asks every request who it is from: the UI's sign-in, the admin token, or the Orker's own token. Each task still runs as a container on your Docker.

If a port is taken, create a `.env` file beside `compose.yaml` and set `ORKSTACK_API_PORT` (it moves the UI with the API), `ORKSTACK_TEMPORAL_UI_PORT`, `ORKSTACK_REGISTRY_PORT`, `ORKSTACK_DEX_PORT`, `ORKSTACK_GRAFANA_PORT`, `ORKSTACK_OTLP_PORT`, `ORKSTACK_TEMPORAL_PORT`, `ORKSTACK_S3_PORT`, or `ORKSTACK_ORKER_ADMIN_PORT`; `ORKSTACK_SUBNET` moves the stack's network.

The Orker runs on your machine's network, so it can host the event-source examples. On Docker Desktop for macOS that is Docker's Linux VM, not the Mac.

## 3. Stop it and start over

```bash
docker compose down                   # stop; the object store keeps its data
docker compose down -v                # stop and delete the stored data too
docker compose up --build -d --wait   # start again
```

The quickstart's Temporal holds run histories in memory only, so a restarted stack no longer lists the runs it had. Your Orkflows and artifacts stay in the object store. `down` keeps that store unless you pass `-v`. The [Getting started guide](https://github.com/orkstack/orkstack/blob/main/docs/GETTING_STARTED.md) covers the same stop and restart.

To update to the newest code later, run `git pull`, then the `up` command again. `--build` rebuilds only what the pull changed.

## Install orkctl on your machine

The alias runs `orkctl` in a container. The container sees the clone's folder read-only, and it has no Docker inside it. The alias lasts only for the terminal window where you set it. In a new window, set it again.

Some commands write a file, or need Docker. They need the installed binary:

- `orkctl run evidence export -o` and `orkctl run artifact download -o`, which write a file;
- `orkctl task run` and `orkctl activity build`, which need Docker.

To install the binary, download it from a release. You need no Go for this. Open the [releases page](https://github.com/orkstack/orkstack/releases) to see the archives. On Linux with an amd64 processor, this downloads the archive, checks it, and unpacks the binary:

```bash
curl -LO https://github.com/orkstack/orkstack/releases/latest/download/orkctl-linux-amd64.tar.gz
curl -LO https://github.com/orkstack/orkstack/releases/latest/download/SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf orkctl-linux-amd64.tar.gz orkctl
chmod +x orkctl
./orkctl version
```

The check line should read `orkctl-linux-amd64.tar.gz: OK`. For another system, pick its archive name from the releases page. Windows archives are `.zip` files. Move `orkctl` onto your `PATH`, or run it as `./orkctl`. It reaches the stack at `http://localhost:8080` by default. Save the token `docker compose logs identity` prints to a file, and set `ORK_TOKEN_FILE` to that file's path.

In a window with the alias, the alias wins over the binary. Run `unalias orkctl` there, or call `./orkctl`.

Your clone of `main` is the newest release, so the newest release's `orkctl` matches it. For an older release, clone that release's tag instead: `git clone --branch vX.Y.Z https://github.com/orkstack/orkstack.git`.

## Next

- [Your first Orkflow](/docs/get-started/first-orkflow/): read the run's results, one item at a time, and plan a run before it starts.
- [Read secrets from Vault](/docs/build/secrets-from-vault/), [Read secrets from AWS](/docs/build/secrets-from-aws/) and [Hold AWS and Vault credentials](/docs/build/provider-credentials/): the stack's Vault and Moto, with examples that run on it.

## See also

- [README, Quickstart](https://github.com/orkstack/orkstack/blob/main/README.md#quickstart): the same commands, with the repository's overview
- [docs/GETTING_STARTED.md, "3. Get orkctl"](https://github.com/orkstack/orkstack/blob/main/docs/GETTING_STARTED.md#3-get-orkctl): the alias, and how to install the binary
- [CONTRIBUTING.md](https://github.com/orkstack/orkstack/blob/main/CONTRIBUTING.md): building `bin/orkctl` with `make build`
- [docs/UPGRADING.md, "Release artifacts"](https://github.com/orkstack/orkstack/blob/main/docs/UPGRADING.md#release-artifacts): the release archives that carry the binary
- [docs/GETTING_STARTED.md, "2. Start OrkStack"](https://github.com/orkstack/orkstack/blob/main/docs/GETTING_STARTED.md#2-start-orkstack): what the compose file builds and starts, and the ports
- [docs/GETTING_STARTED.md, "7. Update, stop, or start over"](https://github.com/orkstack/orkstack/blob/main/docs/GETTING_STARTED.md#7-update-stop-or-start-over): updating, stopping and the stored data
