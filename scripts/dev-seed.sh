#!/bin/sh
# Seed the development stack's brokers and providers with what the examples
# use (examples/README.md), and do nothing to what is there already:
#
#   NATS   the JetStream stream ORDERS on the subjects orders.>
#   Moto   the SQS queue orders, with orders-dlq as its dead-letter queue
#          (maxReceiveCount 5), and a KMS key with the alias
#          alias/orkstack-dev
#   Vault  the transit engine with the key orkstack-dev, and the KV secret
#          secret/orkstack/example (field greeting)
#
# `make up` runs it once the infrastructure is healthy, and it runs again by
# hand at any time (`scripts/dev-seed.sh`). Moto and the Vault development
# server keep everything in memory, so a restart of either forgets it and the
# next run puts it back. NATS keeps its stream in its volume.
#
# It reaches NATS through the pinned nats-box (deploy/nats-box-image.txt),
# sharing the server container's network namespace, and Moto and Vault on
# their loopback ports, with curl. It never uses the host's network for a
# container.
#
# The quickstart runs it inside that nats-box image (compose.yaml's seed
# step), with ORK_DEV_NATS_URL, ORK_DEV_MOTO_URL and ORK_DEV_VAULT_URL naming
# the stack's services: it then calls nats itself. So it is POSIX sh, which
# the image has, and needs only curl and sed besides.
set -eu

MOTO="${ORK_DEV_MOTO_URL:-http://127.0.0.1:4566}"
VAULT="${ORK_DEV_VAULT_URL:-http://127.0.0.1:8200}"
VAULT_TOKEN="${ORK_DEV_VAULT_TOKEN:-orkstack-dev-root}"

say() { printf 'dev-seed: %s\n' "$*"; }
die() { printf 'dev-seed: %s\n' "$*" >&2; exit 1; }
# contains TEXT WORD says whether TEXT holds WORD, as a plain string.
contains() { case "$1" in *"$2"*) return 0 ;; esac; return 1; }
pinned() { grep -v '^#' "$1" | grep -v '^$' | head -n1; }

command -v curl >/dev/null || die "curl is not on PATH"

# ---- NATS ----
if [ -n "${ORK_DEV_NATS_URL:-}" ]; then
	command -v nats >/dev/null || die "ORK_DEV_NATS_URL is set, and nats is not on PATH"
	nats() { command nats -s "$ORK_DEV_NATS_URL" "$@"; }
else
	REPO="$(cd "$(dirname "$0")/.." && pwd)"
	nats_id="$(docker compose -f "$REPO/deploy/docker-compose.yml" ps -q nats 2>/dev/null || true)"
	[ -n "$nats_id" ] || die "the stack's nats is not running (make infra-up)"
	box="$(pinned "$REPO/deploy/nats-box-image.txt")"
	[ -n "$box" ] || die "deploy/nats-box-image.txt names no image"
	docker image inspect "$box" >/dev/null 2>&1 || docker pull -q "$box" >/dev/null
	nats() { docker run --rm --network "container:$nats_id" "$box" nats -s nats://127.0.0.1:4222 "$@"; }
fi
if nats stream info ORDERS >/dev/null 2>&1; then
	say "NATS stream ORDERS is there"
else
	nats stream add ORDERS --subjects 'orders.>' --defaults >/dev/null
	say "NATS stream ORDERS created (subjects orders.>)"
fi

# ---- Moto ----
# Moto routes a call by the service its Authorization header names and, as
# started here, checks no signature.
aws_auth() { printf 'Authorization: AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/%s/aws4_request, SignedHeaders=host, Signature=x' "$1"; }
sqs() { curl -sf -X POST "$MOTO/" -H "$(aws_auth sqs)" --data-urlencode Version=2012-11-05 "$@"; }
kms() { curl -sf -X POST "$MOTO/" -H "$(aws_auth kms)" -H 'Content-Type: application/x-amz-json-1.1' -H "X-Amz-Target: TrentService.$1" -d "$2"; }
# CreateQueue answers with the existing queue when its attributes are the same.
sqs --data-urlencode Action=CreateQueue --data-urlencode QueueName=orders-dlq >/dev/null ||
	die "Moto at $MOTO did not create the queue orders-dlq"
sqs --data-urlencode Action=CreateQueue --data-urlencode QueueName=orders \
	--data-urlencode Attribute.1.Name=RedrivePolicy \
	--data-urlencode 'Attribute.1.Value={"deadLetterTargetArn":"arn:aws:sqs:us-east-1:123456789012:orders-dlq","maxReceiveCount":"5"}' >/dev/null ||
	die "Moto at $MOTO did not create the queue orders"
say "SQS queue orders (dead-letter queue orders-dlq) at $MOTO/123456789012/orders"
# Each answer is read whole before it is searched.
aliases="$(kms ListAliases '{}')" || die "Moto at $MOTO did not list the KMS aliases"
if contains "$aliases" '"alias/orkstack-dev"'; then
	say "KMS key alias/orkstack-dev is there"
else
	key="$(kms CreateKey '{"Description":"orkstack development"}' | sed -n 's/.*"KeyId": *"\([^"]*\)".*/\1/p')"
	[ -n "$key" ] || die "Moto at $MOTO did not create a KMS key"
	kms CreateAlias "{\"AliasName\":\"alias/orkstack-dev\",\"TargetKeyId\":\"$key\"}" >/dev/null
	say "KMS key alias/orkstack-dev created"
fi

# ---- Vault ----
vault() { curl -sf -H "X-Vault-Token: $VAULT_TOKEN" "$@"; }
mounts="$(vault "$VAULT/v1/sys/mounts")" || die "Vault at $VAULT did not list its mounts"
if contains "$mounts" '"transit/"'; then
	say "Vault transit engine is there"
else
	vault -X POST -d '{"type":"transit"}' "$VAULT/v1/sys/mounts/transit" >/dev/null || die "Vault at $VAULT did not mount transit"
	say "Vault transit engine mounted"
fi
if vault "$VAULT/v1/transit/keys/orkstack-dev" >/dev/null 2>&1; then
	say "Vault transit key orkstack-dev is there"
else
	vault -X POST "$VAULT/v1/transit/keys/orkstack-dev" >/dev/null || die "Vault at $VAULT did not create the transit key"
	say "Vault transit key orkstack-dev created"
fi
# The development server mounts KV version 2 at secret/.
if vault "$VAULT/v1/secret/data/orkstack/example" >/dev/null 2>&1; then
	say "Vault secret secret/orkstack/example is there"
else
	vault -X POST -d '{"data":{"greeting":"hello from vault"}}' "$VAULT/v1/secret/data/orkstack/example" >/dev/null ||
		die "Vault at $VAULT did not write secret/orkstack/example"
	say "Vault secret secret/orkstack/example written"
fi
