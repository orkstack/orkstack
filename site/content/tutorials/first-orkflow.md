# Your first Orkflow

Clone OrkStack and start it with Docker, then create an Orkflow, run it, and read each item's log and the merged result. This takes about ten minutes, most of it the first build.

## What you need

- Docker, with Compose v2.
- git, to clone the repository.

Nothing else is needed: no toolchain and no database. The compose file builds the whole stack in containers and starts Temporal, an S3-compatible object store, the engine, which serves the UI, and an Orker.

If you did [Run it locally](/docs/get-started/run-locally/) and this is the same terminal, skip to step 4. In a new terminal, repeat step 3, then go to step 4. If you did not, start at step 1. The alias from step 3 lasts only for one terminal window.

## 1. Clone the repository

```bash
git clone -b main https://github.com/orkstack/orkstack.git
cd orkstack
```

Run the rest of the steps in this folder.

## 2. Start the stack

```bash
docker compose up --build -d --wait
```

The first run builds every image from the clone, which takes a few minutes. The command returns when every service passes its health check. Open the UI at http://localhost:8080, where the engine serves it beside its API, and sign in as `dev@example.test`, password `password`. The Temporal UI is on 8233. Both listen on this machine only.

The stack listens on this machine only, and it checks every request: the UI's sign-in, the admin token that `orkctl` uses, or the Orker's own token. A program without one of them is refused. A run is still a container on your Docker. Stop the stack with `docker compose down` when you are done.

If port 8080 is taken, set `ORKSTACK_API_PORT` in a `.env` file in this folder. It moves the UI with the API.

## 3. Set up orkctl

```bash
alias orkctl='docker compose run --rm --no-deps orkctl'
```

This runs `orkctl` from the image the stack built. The container sees the folder read-only, so `orkctl orkflow create examples/...` works.

## 4. Create the Orkflow

```bash
orkctl orkflow create examples/each-fan-out.ork.yaml
```

The output names the Orkflow and its version, `0.3.0`. Creating checks the document, resolves each image to a digest, and stores an immutable version. Nothing runs yet.

The UI's Create Orkflow page does the same, and from there a run is planned, submitted and followed to its artifacts:

<!-- site-media: e2e-demo -->

## 5. Plan the run, then start it

```bash
orkctl run plan each-fan-out
orkctl run submit each-fan-out -w
```

`run plan` lists the tasks a run would execute, and starts nothing. `run submit` prints `Submitted run` with the run's ID, then follows the run until it ends. The last line reads `Run <id> finished with status SUCCEEDED`.

The UI shows the same run as a graph, with each item as it runs:

<!-- site-media: ui-run-live -->

## 6. Read the results

Use the run ID from step 5 in place of `<run-id>`:

```bash
orkctl run logs <run-id> -t convert --item 2
orkctl run logs <run-id> -t merge
orkctl run artifacts <run-id>
```

- The first command prints item 2's log: `converted c (2 of 4)`. Items count from 0, so item 2 is the third element.
- The second prints the merged list, one name per line: `a`, `b`, `c` and `d`. The task writes the merged file and copies it to its log.
- The third lists the artifacts the run's tasks wrote, including `merged.txt`.

The run page shows each task's attempts, timing, logs and artifacts:

<!-- site-media: ui-run-finished -->

## 7. Write your own

Save this Orkflow as `greet.ork.yaml`, in the clone's folder. It is the example from [Core ideas](/docs/get-started/core-ideas/):

```yaml
apiVersion: orkstack/v1
kind: Orkflow
name: greet
version: "0.1.0"

inputs:
  who:
    type: string
    default: world

tasks:
  - id: hello
    uses: shell
    with:
      op: script
      interpreter: sh
      script: |
        set -eu
        echo hello {{ sh .inputs.who }}

  - id: goodbye
    uses: shell
    needs:
      - hello
    with:
      op: script
      interpreter: sh
      script: |
        set -eu
        echo goodbye {{ sh .inputs.who }}
```

The `orkctl` alias reads the clone's folder, so the file must be saved there. Then create it, run it with one input, and read the log of its first task:

```bash
orkctl orkflow create greet.ork.yaml
orkctl run submit greet -i who=Ada -w
orkctl run logs <run-id> -t hello
```

Use the run ID that `run submit` prints in place of `<run-id>`. The log of `hello` reads `hello Ada`. Leave out `--input who=Ada` to use the default, `world`. `goodbye` runs after `hello` because it names it in `needs:`.

## 8. Stop the stack

```bash
docker compose down
```

This stops the stack and keeps the object store's data. To delete the stored data as well, run `docker compose down -v`. To update later, run `git pull`, then the command from step 2 again.

## Next

- [Your first activity image](/docs/get-started/first-activity/): build a container and run it as a task.
- [Fan out over a list](/docs/build/fan-out/): every rule behind the fan-out in this tutorial.
- [Examples](/docs/examples/): the other example Orkflows, and what each one needs.

## See also

- [docs/GETTING_STARTED.md](https://github.com/orkstack/orkstack/blob/main/docs/GETTING_STARTED.md): the same steps, with what the compose file builds and how to install `orkctl` as a binary.
- [examples/each-fan-out.ork.yaml](https://github.com/orkstack/orkstack/blob/main/examples/each-fan-out.ork.yaml): the Orkflow this tutorial runs.
