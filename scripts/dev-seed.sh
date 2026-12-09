#!/bin/sh
# Seed the development stack's brokers and providers with what the examples
# use (examples/README.md), and do nothing to what is there already:
#
#   NATS   the JetStream stream ORDERS on the subjects orders.>
#   Moto   the SQS queue orders, with orders-dlq as its dead-letter queue
#          (maxReceiveCount 5); a KMS key with the alias alias/orkstack-dev;
#          the IAM role orkstack-examples, the role the providers namespace's
#          aws grant names; the Parameter Store parameters
#          /orkstack/examples/greeting (String) and
#          /orkstack/examples/api-token (SecureString); and the Secrets
#          Manager secret orkstack/examples/db (username and password)
#   Vault  the transit engine with the key orkstack-dev; the KV secrets
#          secret/orkstack/example (version 2, field greeting) and
#          kv/orkstack/example (version 1, field password); the aws secrets
#          engine, issuing IAM users at Moto as aws/creds/orkstack-examples;
#          and JWT login (auth/jwt) for the engine's task identity tokens,
#          with the role orkstack-examples (the providers namespace's tasks)
#          and orkstack-payload-keys (the encrypted-vault namespace's key
#          user)
#
# Every value it writes is an example's and guards nothing.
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
#
# Vault serves TLS (-dev-tls), as the vault provider requires:
# ORK_DEV_VAULT_CACERT names its CA. Its JWT login trusts the engine's
# signing key, the PEM ORK_DEV_VAULT_JWT_PUBKEY names (test/tools/devtoken
# writes it), for tokens of the issuer ORK_DEV_IDENTITY_ISSUER; without that
# file (a stack with identity off) Vault gets no login, and says so.
# ORK_DEV_VAULT_MOTO_URL is Moto as Vault reaches it, for the aws secrets
# engine. ORK_DEV_SEED_NATS=0 seeds no NATS (a test that runs none).
set -eu

MOTO="${ORK_DEV_MOTO_URL:-http://127.0.0.1:4566}"
VAULT="${ORK_DEV_VAULT_URL:-https://127.0.0.1:8200}"
VAULT_TOKEN="${ORK_DEV_VAULT_TOKEN:-orkstack-dev-root}"
VAULT_CACERT="${ORK_DEV_VAULT_CACERT:-}"
VAULT_JWT_PUBKEY="${ORK_DEV_VAULT_JWT_PUBKEY:-}"
VAULT_MOTO="${ORK_DEV_VAULT_MOTO_URL:-http://moto:5000}"
ISSUER="${ORK_DEV_IDENTITY_ISSUER:-https://orkstack-dev.invalid}"
# The audience the stack's vault provider declares (scripts/stack.sh,
# compose.yaml), which each JWT role binds.
VAULT_AUDIENCE="vault.orkstack.invalid"

say() { printf 'dev-seed: %s\n' "$*"; }
die() { printf 'dev-seed: %s\n' "$*" >&2; exit 1; }
# contains TEXT WORD says whether TEXT holds WORD, as a plain string.
contains() { case "$1" in *"$2"*) return 0 ;; esac; return 1; }
pinned() { grep -v '^#' "$1" | grep -v '^$' | head -n1; }

command -v curl >/dev/null || die "curl is not on PATH"

# ---- NATS ----
if [ "${ORK_DEV_SEED_NATS:-1}" = 0 ]; then
	say "NATS not seeded (ORK_DEV_SEED_NATS=0)"
elif [ -n "${ORK_DEV_NATS_URL:-}" ]; then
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
if [ "${ORK_DEV_SEED_NATS:-1}" = 0 ]; then
	:
elif nats stream info ORDERS >/dev/null 2>&1; then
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
# awsjson SERVICE TARGET BODY calls an AWS JSON API of Moto's; it prints the
# answer, and fails on an error status.
awsjson() { curl -sf -X POST "$MOTO/" -H "$(aws_auth "$1")" -H 'Content-Type: application/x-amz-json-1.1' -H "X-Amz-Target: $2" -d "$3"; }
kms() { awsjson kms "TrentService.$1" "$2"; }
iam() { curl -sf -X POST "$MOTO/" -H "$(aws_auth iam)" --data-urlencode Version=2010-05-08 "$@"; }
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

# The role the providers namespace's aws grant names
# (examples/automation/providers.ork.yaml). Moto checks no trust policy and
# no signature: it stands for the role a deployment trusts its issuer with.
if iam --data-urlencode Action=GetRole --data-urlencode RoleName=orkstack-examples >/dev/null 2>&1; then
	say "IAM role orkstack-examples is there"
else
	iam --data-urlencode Action=CreateRole --data-urlencode RoleName=orkstack-examples \
		--data-urlencode 'AssumeRolePolicyDocument={"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"arn:aws:iam::123456789012:oidc-provider/orkstack-dev.invalid"},"Action":["sts:AssumeRoleWithWebIdentity","sts:TagSession"]}]}' >/dev/null ||
		die "Moto at $MOTO did not create the IAM role orkstack-examples"
	say "IAM role orkstack-examples created"
fi
# The parameters and the secret examples/secrets-from-aws.ork.yaml reads.
# PutParameter with Overwrite writes the same value again.
awsjson ssm AmazonSSM.PutParameter '{"Name":"/orkstack/examples/greeting","Type":"String","Value":"hello from parameter store","Overwrite":true}' >/dev/null ||
	die "Moto at $MOTO did not write the parameter /orkstack/examples/greeting"
awsjson ssm AmazonSSM.PutParameter '{"Name":"/orkstack/examples/api-token","Type":"SecureString","Value":"ssm-example-token-guards-nothing","Overwrite":true}' >/dev/null ||
	die "Moto at $MOTO did not write the parameter /orkstack/examples/api-token"
say "SSM parameters /orkstack/examples/greeting and /orkstack/examples/api-token"
if awsjson secretsmanager secretsmanager.DescribeSecret '{"SecretId":"orkstack/examples/db"}' >/dev/null 2>&1; then
	say "Secrets Manager secret orkstack/examples/db is there"
else
	awsjson secretsmanager secretsmanager.CreateSecret '{"Name":"orkstack/examples/db","SecretString":"{\"username\":\"app\",\"password\":\"sm-example-password-guards-nothing\"}"}' >/dev/null ||
		die "Moto at $MOTO did not create the secret orkstack/examples/db"
	say "Secrets Manager secret orkstack/examples/db created"
fi

# ---- Vault ----
case "$VAULT" in
https://*) [ -n "$VAULT_CACERT" ] || die "ORK_DEV_VAULT_CACERT is not set: Vault at $VAULT serves TLS (-dev-tls)" ;;
esac
vault() { curl -sf ${VAULT_CACERT:+--cacert "$VAULT_CACERT"} -H "X-Vault-Token: $VAULT_TOKEN" "$@"; }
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
# KV version 1 at kv/, beside the development server's version 2 at
# secret/: examples/secrets-from-vault.ork.yaml reads one of each.
if contains "$mounts" '"kv/"'; then
	say "Vault KV version 1 engine kv/ is there"
else
	vault -X POST -d '{"type":"kv","options":{"version":"1"}}' "$VAULT/v1/sys/mounts/kv" >/dev/null || die "Vault at $VAULT did not mount kv/"
	say "Vault KV version 1 engine kv/ mounted"
fi
vault -X POST -d '{"password":"kv1-example-password-guards-nothing"}' "$VAULT/v1/kv/orkstack/example" >/dev/null ||
	die "Vault at $VAULT did not write kv/orkstack/example"
say "Vault secret kv/orkstack/example written"
# The aws secrets engine, at Moto: a read of aws/creds/orkstack-examples
# makes an IAM user there, leased for 15 minutes, which Vault deletes when
# the lease is revoked (examples/vault-credentials.ork.yaml).
if contains "$mounts" '"aws/"'; then
	say "Vault aws secrets engine is there"
else
	vault -X POST -d '{"type":"aws"}' "$VAULT/v1/sys/mounts/aws" >/dev/null || die "Vault at $VAULT did not mount aws/"
	say "Vault aws secrets engine mounted"
fi
vault -X POST -d "{\"access_key\":\"test\",\"secret_key\":\"test\",\"region\":\"us-east-1\",\"iam_endpoint\":\"$VAULT_MOTO\",\"sts_endpoint\":\"$VAULT_MOTO\"}" \
	"$VAULT/v1/aws/config/root" >/dev/null || die "Vault at $VAULT did not configure aws/ for Moto at $VAULT_MOTO"
vault -X POST -d '{"lease":"15m","lease_max":"1h"}' "$VAULT/v1/aws/config/lease" >/dev/null || die "Vault at $VAULT did not set aws/'s lease"
vault -X POST -d '{"credential_type":"iam_user","policy_document":"{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":\"s3:ListAllMyBuckets\",\"Resource\":\"*\"}]}"}' \
	"$VAULT/v1/aws/roles/orkstack-examples" >/dev/null || die "Vault at $VAULT did not write aws/roles/orkstack-examples"
say "Vault aws/creds/orkstack-examples issues IAM users at $VAULT_MOTO"

# ---- Vault: logins as the engine's task identities ----
if [ -z "$VAULT_JWT_PUBKEY" ]; then
	say "Vault JWT login not configured: ORK_DEV_VAULT_JWT_PUBKEY is not set (a stack with identity off)"
	exit 0
fi
[ -r "$VAULT_JWT_PUBKEY" ] || die "ORK_DEV_VAULT_JWT_PUBKEY names $VAULT_JWT_PUBKEY, which cannot be read"
auths="$(vault "$VAULT/v1/sys/auth")" || die "Vault at $VAULT did not list its auth methods"
if contains "$auths" '"jwt/"'; then
	say "Vault jwt auth is there"
else
	vault -X POST -d '{"type":"jwt"}' "$VAULT/v1/sys/auth/jwt" >/dev/null || die "Vault at $VAULT did not enable jwt auth"
	say "Vault jwt auth enabled"
fi
# The key, one line of JSON: its newlines as \n.
pubkey="$(sed 's/$/\\n/' "$VAULT_JWT_PUBKEY" | tr -d '\n')"
vault -X POST -d "{\"jwt_validation_pubkeys\":[\"$pubkey\"],\"bound_issuer\":\"$ISSUER\"}" "$VAULT/v1/auth/jwt/config" >/dev/null ||
	die "Vault at $VAULT did not take the engine's signing key"
policy() { vault -X PUT -d "{\"policy\":\"$2\"}" "$VAULT/v1/sys/policies/acl/$1" >/dev/null || die "Vault at $VAULT did not write the policy $1"; }
policy orkstack-examples 'path \"secret/data/orkstack/*\" { capabilities = [\"read\"] }\npath \"kv/orkstack/*\" { capabilities = [\"read\"] }\npath \"aws/creds/orkstack-examples\" { capabilities = [\"read\"] }'
policy orkstack-payload-keys 'path \"transit/datakey/plaintext/orkstack-dev\" { capabilities = [\"update\"] }\npath \"transit/encrypt/orkstack-dev\" { capabilities = [\"update\"] }\npath \"transit/decrypt/orkstack-dev\" { capabilities = [\"update\"] }'
# A role per subject: the providers namespace's tasks, and the
# encrypted-vault namespace's key user, exactly (docs/PAYLOAD_ENCRYPTION.md).
# Service tokens of ten minutes, which an attempt's end revokes.
role() {
	vault -X POST -d "{\"role_type\":\"jwt\",\"user_claim\":\"sub\",\"bound_audiences\":[\"$VAULT_AUDIENCE\"],\"bound_claims_type\":\"glob\",\"bound_claims\":{\"sub\":\"$2\"},\"token_type\":\"service\",\"token_ttl\":\"10m\",\"token_max_ttl\":\"1h\",\"token_policies\":[\"$1\",\"default\"]}" \
		"$VAULT/v1/auth/jwt/role/$1" >/dev/null || die "Vault at $VAULT did not write the role $1"
}
role orkstack-examples 'ork:namespace:providers:*'
role orkstack-payload-keys 'ork:namespace:encrypted-vault:payload-keys'
say "Vault roles orkstack-examples and orkstack-payload-keys log in tokens of $ISSUER for $VAULT_AUDIENCE"
