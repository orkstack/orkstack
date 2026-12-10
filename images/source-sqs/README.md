# source-sqs

An event-source image for Amazon SQS: each message on a queue starts one run.
It is a reference implementation of the event-source profile of the
[Orker Service Contract](../../docs/ORKER_SERVICE_CONTRACT.md)
([EVENT_SOURCE_IMAGES.md](../../docs/EVENT_SOURCE_IMAGES.md)). It uses exactly
the public ABI: the two mounts and nothing of OrkStack's code. Its source is
`images/sources` (`cmd/source-sqs`, sharing the profile's code in
`internal/lane` with [source-nats](../source-nats/README.md)).

```yaml
apiVersion: orkstack/v1
kind: EventSource
name: orders
orkflow: on-order
uses: ghcr.io/orkstack/source-sqs:0.4
with:
  queue_url: https://sqs.eu-west-1.amazonaws.com/123456789012/orders
  region: eu-west-1
secrets:
  - name: aws_access_key_id
    source: env:ORDERS_AWS_ACCESS_KEY_ID
  - name: aws_secret_access_key
    source: env:ORDERS_AWS_SECRET_ACCESS_KEY
```

## Configuration

| Key | Type | Default | Meaning |
|---|---|---|---|
| `queue_url` | string | — (required) | The queue's URL |
| `region` | string | `us-east-1` | The queue's region |
| `endpoint` | string | AWS's | Another SQS endpoint, such as a local Moto |

## Secrets

`aws_access_key_id` and `aws_secret_access_key` are required, and
`aws_session_token` is read when declared. The image reads no other
credential: no environment variable, no shared configuration file and no
instance metadata.

## What it hands over

Each message's body is the run's message and its message attributes its
attributes. Its id is `sqs:<queue>:<MessageId>`, so a redelivery is the same
message. The image receives one message a lane at a time, holds it invisible
for the lease the Orker gives and extends that while it is in hand. Accepting
deletes the message, and a rejection or a release makes it visible again
(after the delay the verdict gives). The queue's redrive policy is required:
its `maxReceiveCount` is the source's delivery limit, and its dead-letter
queue's depth is reported in the status.

## Status

| Reason | Meaning |
|---|---|
| `UNREACHABLE` | The endpoint cannot be reached |
| `NOT_AUTHORIZED` | AWS refused the credential |
| `OBJECT_MISSING` | No such queue |
| `OBJECT_INVALID` | The redrive policy's `maxReceiveCount` is not 2 to 100 |
| `NO_DEAD_LETTER` | The queue has no redrive policy |
| `MESSAGE_LIMIT` | The queue states no maximum message size |
| `CONFIG_INVALID` | A `with:` key or a secret is wrong (named in the field) |

`DELIVERY_LIMIT_LOW` warns of a `maxReceiveCount` under 3.

## Testing it

```bash
make -C images image-source-sqs
orkctl service test localhost:5001/orkstack/source-sqs:dev --allow-network \
  --with-file with.yaml \
  --secret aws_access_key_id=key-id.txt --secret aws_secret_access_key=secret.txt \
  --publish-exec ./send-one.sh
```

`TestIntegration_SourceImageSQS` runs it against Moto's SQS.
