# Start runs from a message broker

An event source starts one run of an Orkflow for each message a broker delivers. Its container, the source image, reads the broker. OrkStack ships images for NATS JetStream and Amazon SQS, and you can bring your own. The deployment runs the source's instances on its source hosts, which are Orkers that host services.

## Create a source

Name the Orkflow it starts, and the source image:

```bash
orkctl event-source create orders --orkflow handle-order --uses ghcr.io/acme/source-orders:2
```

The Orkflow and the source's name cannot change later. Give the source a document with `--file` to set the rest: its mapping of message fields to inputs, its filter and its settings. The examples show each form. `orders-nats` and `orders-sqs` run on the local stack.

## Check a message first

Evaluate a sample message. Evaluation starts nothing and writes nothing. It shows each test's answer, and the run input the message would start:

```bash
orkctl event-source evaluate orders --body-file order.json
```

## Look at what happened

```bash
orkctl event-source get orders          # its state, its instances and the broker's figures
orkctl event-source receipts orders     # what was decided about each message, newest first
orkctl event-source logs orders --instance 0
```

A receipt says whether a message was accepted (with its run), filtered, rejected, a duplicate, or released.

## Pause and resume

```bash
orkctl event-source pause orders --reason "broker maintenance"
orkctl event-source resume orders
```

`pause` takes a reason, which the source keeps. OrkStack also pauses a source by itself in some cases, such as when what it runs fails or is no longer permitted. A pause that OrkStack made is stored with its code and reason, and a person lifts it.

## Change it

A change to the source's image or settings replaces its instances one at a time. Each new instance starts only when it works. To replace them without a change, for example after rotating a secret:

```bash
orkctl event-source restart orders
orkctl event-source restart orders --refresh-image   # resolve the tag to its digest again
```

`--in-place` stops each instance before its replacement starts. For a source that delivers at most once, the messages published meanwhile are lost. The command says so first and asks.

## Before it can run

A source runs only when four things hold: event sources are enabled, the deployment runs as a promoted release, callers are authenticated (`auth.mode: enforce`), and, for a source that declares identities, the identity settings leave room for them. `orkctl event-source list` names the first one that is missing.

## See also

- [EVENT_SOURCES.md, "Before you start"](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCES.md#before-you-start): the four conditions in full
- [EVENT_SOURCES.md, "Examples"](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCES.md#examples): the runnable orders examples
- [EVENT_SOURCES.md, "Mapping"](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCES.md#mapping): how a message fills an Orkflow's inputs
- [EVENT_SOURCES.md, "Restarting, and changing in place"](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCES.md#restarting-and-changing-in-place): every restart rule
- [EVENT_SOURCES.md, "Who bound a source"](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCES.md#who-bound-a-source): who may start runs from a source
- [EVENT_SOURCE_IMAGES.md](https://github.com/orkstack/orkstack/blob/main/docs/EVENT_SOURCE_IMAGES.md): the contract a source image follows
- [Schedules and triggers](/docs/run/schedules-and-triggers/): the other ways a run starts
