# source-nats

An event-source image for NATS JetStream: each message on a stream starts one
run. It is a reference implementation of the event-source profile of the
[Orker Service Contract](../../docs/ORKER_SERVICE_CONTRACT.md)
([EVENT_SOURCE_IMAGES.md](../../docs/EVENT_SOURCE_IMAGES.md)). It uses exactly
the public ABI: the two mounts and nothing of OrkStack's code. Its source is
`images/sources` (`cmd/source-nats`, sharing the profile's code in
`internal/lane` with [source-sqs](../source-sqs/README.md)).

```yaml
apiVersion: orkstack/v1
kind: EventSource
name: orders
orkflow: on-order
uses: ghcr.io/orkstack/source-nats:0.3
with:
  url: nats://nats.example:4222
  stream: ORDERS
  subject: orders.>
secrets:
  - name: token
    source: env:NATS_TOKEN
```

## Configuration

| Key | Type | Default | Meaning |
|---|---|---|---|
| `url` | string | — (required) | The server, `nats://host:port` (or `tls://`) |
| `stream` | string | — (required) | The JetStream stream to consume |
| `consumer` | string | `orkstack-<8 hex of the source's key>` | The durable pull consumer, created or updated by the image |
| `subject` | string | the whole stream | The consumer's filter subject |
| `max_deliver` | number | `5` | Deliveries before JetStream stops redelivering a message, 2 to 100 |
| `ack_wait_seconds` | number | `60` | The consumer's ack wait, 5 to 43200; the image extends it while a message is in hand |

The image creates the durable consumer with explicit acknowledgement, or
updates it to these settings. A consumer named in `consumer:` that another
program shares must keep explicit acknowledgement and a `max_deliver` of 2 to
100, or the source reports `OBJECT_INVALID`.

## Secrets

At most one way to log in, each a secret the source declares:

| Secret | Meaning |
|---|---|
| `creds` | A NATS `.creds` file (a user JWT and its seed) |
| `token` | A token |
| `user` and `password` | Both, or neither |

None is a server that asks for no credential.

## What it hands over

Each message's body is the run's message, its subject the message's
`subject`, and its headers its attributes. Its id is
`jetstream:<stream>:<stream sequence>`, so a redelivery is the same message.
A verdict to accept acknowledges it, a rejection or a release asks JetStream
to deliver it again (after the delay the verdict gives), and a message
delivered `max_deliver` times is not delivered again: JetStream's own
dead-letter behaviour, which the status reports as the source's.

## Status

| Reason | Meaning |
|---|---|
| `UNREACHABLE` | The server cannot be reached |
| `NOT_AUTHORIZED` | The server refused the credential |
| `OBJECT_MISSING` | No such stream |
| `OBJECT_INVALID` | The consumer is not one this image can use (`consumer`) |
| `NO_DEAD_LETTER` | The consumer redelivers forever (`max_deliver` unset) |
| `MESSAGE_LIMIT` | The server states no message size limit |
| `CONFIG_INVALID` | A `with:` key or a secret is wrong (named in the field) |

`DELIVERY_LIMIT_LOW` warns of a `max_deliver` under 3. The status also
reports the consumer's pending, unacknowledged and redelivered counts.

## Testing it

```bash
make -C images image-source-nats
orkctl service test localhost:5001/orkstack/source-nats:dev --allow-network \
  --with-file with.yaml --publish-exec 'nats pub orders.eu hello'
```

`TestIntegration_SourceImageNATS` runs it against a real NATS server.
