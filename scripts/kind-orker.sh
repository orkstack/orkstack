#!/usr/bin/env bash
# scripts/kind-orker.sh: scripts/k8s-orker-check.sh on a throwaway kind
# cluster, which this script makes and deletes (docs/DEPLOY.md "Orkers on
# Kubernetes").
#
#   scripts/kind-orker.sh           make the cluster, check it, delete it
#   KEEP=1 scripts/kind-orker.sh    leave the cluster up afterwards
#
# It makes the cluster the check expects of any other: nodes with the
# orkstack-engine containerd handler (deploy/kubernetes/kind/kind.yaml), the
# RuntimeClass, and an OrkStack deployment for the check to use, from
# deploy/kubernetes/kind/infra: Temporal's development server, SeaweedFS, a
# registry served over TLS with a certificate authority made for this run,
# and one ork engine. It builds ork, orker and the shell and file activities
# from this tree, loads the first two into the nodes, and pushes the
# activities to that registry. Then it runs the check against the cluster,
# both shapes, and measures two things the check does not: that an attested
# Orker's projected token, which the kubelet rotates, keeps being accepted
# past the first token's life, against an engine of its own that attests
# this cluster's service-account issuer (kind.yaml), while one for another
# audience is refused at boot (deploy/kubernetes/kind/attest); and that
# Docker's rootless engine drops a container's limits, which is why no
# rootless shape ships.
#
# Needs Docker, Go, curl, openssl and jq on the host, and installs nothing
# system-wide. Every tool is pinned: kind's and kubectl's release binaries
# are kept in .data/kind-orker/bin only if they hash to the SHA-256 below,
# crane runs from its image by digest, and every image is pinned by digest
# except ork, orker and the two activities, which are built from this tree.
# Each run's log and evidence is under .data/kind-orker/<stamp>/, the
# check's under its check/, with the cluster's state when a check fails. Not
# part of any proof tier: .github/workflows/kind-orker.yml runs it
# (docs/PROOFS.md §5), and it runs by hand.
set -euo pipefail

KIND_VERSION=v0.33.0
# The SHA-256 each release publishes beside each binary (kind-linux-<arch>.sha256sum, kubectl.sha256).
KIND_SHA256_amd64=aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d
KIND_SHA256_arm64=20022bee6cfcd5086cb7234d218e3454e6090022f2a8f55d1fa7fcf42c3867a2
KUBECTL_VERSION=v1.37.2
KUBECTL_SHA256_amd64=c04487523e7aa7d1493f7808174c899db93d7a9cf57531420cd76b9bd415f8f4
KUBECTL_SHA256_arm64=fcc16f63186659d9722014b7e02d5fdd2d4e669cb8c0ab66365d7d3b8ba03509
KIND_NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
CRANE_IMAGE=gcr.io/go-containerregistry/crane:v0.22.1@sha256:1f968817b95790bed063f71175aa6b8ff879fa17064020415f3e18bb6e6a36e1
PROBE_IMAGE=docker.io/library/alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf
REGISTRY_HOST=registry.orkstack-infra.svc.cluster.local:5000

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
cluster=${KIND_ORKER_CLUSTER:-orkstack-kind-orker}
tools=$root/.data/kind-orker/bin
out=$root/.data/kind-orker/$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$tools" "$out"
exec > >(tee "$out/run.log") 2>&1
control=$cluster-control-plane
worker=$cluster-worker
kubeconfig=$out/kubeconfig

log() { printf '%s %s\n' "$(date -u +%T)" "$*"; }
kctl() { "$tools/kubectl" --kubeconfig "$kubeconfig" "$@"; }
# What a failed step leaves for whoever reads it: the cluster as it was.
cluster_state() {
	docker inspect "$control" >/dev/null 2>&1 || {
		echo "no cluster $cluster"
		return 0
	}
	local pod
	echo "== kubectl get nodes -o wide"
	kctl get nodes -o wide 2>&1 || :
	echo "== kubectl get pods -A -o wide"
	kctl get pods -A -o wide 2>&1 || :
	echo "== kubectl get events -A --sort-by=.lastTimestamp"
	kctl get events -A --sort-by=.lastTimestamp 2>&1 || :
	local ns
	for ns in orkstack orkstack-attest; do
		for pod in $(kctl -n "$ns" get pods -o name 2>/dev/null); do
			echo "== kubectl -n $ns logs $pod (every container, the last 200 lines)"
			kctl -n "$ns" logs "$pod" --all-containers --prefix --tail=200 2>&1 || :
		done
	done
	echo "== kubectl -n orkstack-attest describe pods"
	kctl -n orkstack-attest describe pods 2>&1 || :
}
fail() {
	log "FAIL: $*"
	cluster_state >"$out/cluster-state.txt" 2>&1 || :
	log "the cluster's state at the failure: ${out#"$root"/}/cluster-state.txt"
	exit 1
}
expect() { # expect FILE PATTERN WHAT: the evidence file holds a line matching PATTERN
	grep -Eq -- "$2" "$1" || fail "$3: no line of $(basename "$1") matches /$2/"
	log "ok: $3"
}

for tool in docker go curl openssl jq; do
	command -v "$tool" >/dev/null || {
		echo "kind-orker: $tool is required" >&2
		exit 77
	}
done

cleanup() {
	if [ "${KEEP:-}" = 1 ]; then
		log "KEEP=1: cluster $cluster left running ($tools/kind delete cluster --name $cluster)"
	else
		"$tools/kind" delete cluster --name "$cluster" >/dev/null 2>&1 || :
	fi
}
trap cleanup EXIT

case $(uname -m) in
x86_64) arch=amd64 ;;
aarch64 | arm64) arch=arm64 ;;
*) fail "no kind or kubectl binary is pinned for $(uname -m)" ;;
esac
fetch() { # fetch NAME URL SHA256: keep $tools/NAME only if it hashes to SHA256
	local name=$1 url=$2 want=$3 got
	[ "$(sha256sum "$tools/$name" 2>/dev/null | cut -d' ' -f1)" != "$want" ] || return 0
	log "fetching $url"
	curl --fail --silent --show-error --location --proto '=https' --retry 2 --max-time 300 -o "$tools/$name.download" "$url"
	got=$(sha256sum "$tools/$name.download" | cut -d' ' -f1)
	[ "$got" = "$want" ] || fail "$url hashes to $got, not the pinned $want"
	chmod 0755 "$tools/$name.download"
	mv "$tools/$name.download" "$tools/$name"
}
want=KIND_SHA256_$arch
fetch kind "https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-linux-$arch" "${!want}"
want=KUBECTL_SHA256_$arch
fetch kubectl "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/$arch/kubectl" "${!want}"
"$tools/kind" version
"$tools/kubectl" version --client | head -n 1
log "building orkctl from this tree"
go build -o "$tools/orkctl" ./cmd/orkctl

"$tools/kind" delete cluster --name "$cluster" >/dev/null 2>&1 || :
log "creating cluster $cluster ($KIND_NODE_IMAGE)"
"$tools/kind" create cluster --name "$cluster" --image "$KIND_NODE_IMAGE" \
	--config deploy/kubernetes/kind/kind.yaml --kubeconfig "$kubeconfig" --wait 120s
node_ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$worker")

# kind points each node's resolver at an address it DNATs to Docker's
# embedded DNS. Where Docker's own upstream is that same address (a daemon
# configured with "dns": ["172.17.0.1"]), every lookup loops. Removing the
# DNAT lets the nodes ask that resolver directly; it changes nothing else.
for node in "$control" "$worker"; do
	if ! docker exec "$node" curl -sS -o /dev/null https://registry-1.docker.io/v2/ 2>/dev/null; then
		log "$node cannot resolve registry-1.docker.io; removing kind's DNS DNAT on it"
		docker exec "$node" sh -c 'iptables -t nat -F DOCKER_OUTPUT && iptables -t nat -F DOCKER_POSTROUTING'
		docker exec "$node" curl -sS -o /dev/null https://registry-1.docker.io/v2/ || fail "$node still cannot reach registry-1.docker.io"
	fi
done
kctl -n kube-system rollout restart deploy/coredns >/dev/null
# kind bind-mounts files over /sys/class/dmi/id/product_{name,uuid} on each
# node, so that its nodes differ. With them sysfs is not fully visible there,
# and the kernel refuses a user namespace a sysfs of its own: no pod with
# hostUsers: false can start. A real node has no such mounts.
for node in "$control" "$worker"; do
	docker exec "$node" sh -c 'for _ in 1 2 3 4; do
		umount /sys/devices/virtual/dmi/id/product_uuid 2>/dev/null
		umount /sys/devices/virtual/dmi/id/product_name 2>/dev/null
	done
	! grep -q " /sys/devices/virtual/dmi/id/product_" /proc/self/mountinfo' ||
		fail "$node: kind's files over /sys/devices/virtual/dmi/id could not be unmounted"
done
# The nodes declare the handler (kind.yaml); the cluster declares the class.
kctl apply -f deploy/kubernetes/orker-userns/runtimeclass.yaml >/dev/null

{
	echo "kind $KIND_VERSION, kubectl $KUBECTL_VERSION, node image $KIND_NODE_IMAGE"
	kctl version 2>/dev/null | grep Server
	docker exec "$worker" containerd --version
	echo "kernel $(uname -r)"
	echo "tree $(git rev-parse HEAD) $(git status --porcelain | wc -l) uncommitted paths"
} | tee "$out/versions.txt"

log "a certificate authority for the registry"
tls=$out/tls
mkdir -p "$tls"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
	-subj "/CN=orkstack kind-orker CA" -keyout "$tls/ca.key" -out "$tls/ca.crt" 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
	-subj "/CN=${REGISTRY_HOST%:*}" -keyout "$tls/tls.key" -out "$tls/tls.csr" 2>/dev/null
printf 'subjectAltName=DNS:%s,IP:%s\nextendedKeyUsage=serverAuth\n' "${REGISTRY_HOST%:*}" "$node_ip" >"$tls/ext.cnf"
openssl x509 -req -in "$tls/tls.csr" -CA "$tls/ca.crt" -CAkey "$tls/ca.key" -CAcreateserial -days 2 \
	-extfile "$tls/ext.cnf" -out "$tls/tls.crt" 2>/dev/null
for ns in orkstack-infra orkstack; do kctl create namespace "$ns" >/dev/null; done
kctl -n orkstack-infra create secret tls registry-tls --cert="$tls/tls.crt" --key="$tls/tls.key" >/dev/null
kctl -n orkstack create configmap proof-ca --from-file=ca.crt="$tls/ca.crt" >/dev/null

log "building ork, orker and the shell and file activities from this tree"
for target in ork orker; do
	docker build -q -f deploy/source/Dockerfile --target "$target" -t "localhost/orkstack-k8s/$target:proof" . >/dev/null
done
"$tools/kind" load docker-image --name "$cluster" localhost/orkstack-k8s/ork:proof localhost/orkstack-k8s/orker:proof >/dev/null
for activity in shell file; do
	docker build -q -t "localhost/orkstack-k8s/activity-$activity:proof" "images/activity-$activity" >/dev/null
done

log "infrastructure: Temporal, SeaweedFS, the registry and ork"
kctl apply -k deploy/kubernetes/kind/infra >/dev/null
kctl -n orkstack-infra rollout status deploy/registry --timeout=300s >/dev/null
for activity in shell file; do
	docker save "localhost/orkstack-k8s/activity-$activity:proof" -o "$out/activity-$activity.tar"
	chmod 0644 "$out/activity-$activity.tar" # crane's image runs as an unprivileged user
	# crane, from its image, on kind's network: the registry answers on the
	# worker's NodePort with the certificate this run's authority signed.
	docker run --rm --network kind -v "$out:/out:ro" -e SSL_CERT_FILE=/out/tls/ca.crt "$CRANE_IMAGE" \
		push "/out/activity-$activity.tar" "$node_ip:30500/orkstack/activity-$activity:proof" 2>/dev/null
	rm -f "$out/activity-$activity.tar"
done
kctl -n orkstack-infra rollout status deploy/temporal deploy/seaweedfs --timeout=300s >/dev/null ||
	fail "Temporal or SeaweedFS never became ready"
kctl -n orkstack rollout status deploy/ork --timeout=300s >/dev/null || fail "ork never became ready"

log "== scripts/k8s-orker-check.sh on the cluster"
KUBECTL=$tools/kubectl ORKCTL=$tools/orkctl scripts/k8s-orker-check.sh \
	--kubeconfig "$kubeconfig" \
	--server "http://$node_ip:30080" \
	--orker-image localhost/orkstack-k8s/orker:proof \
	--pull-policy Never \
	--settings-from orkstack \
	--registry-host "$REGISTRY_HOST" \
	--registry-ca "$tls/ca.crt" \
	--out "$out/check" ||
	fail "scripts/k8s-orker-check.sh did not pass (exit $?): $(grep -E ' (FAIL|MISSING): ' "$out/check/check.log" | tail -n 1)"

log "== an attested Orker: a projected token, rotated by the kubelet"
# e63-design.md §9.4. An engine of its own (namespace orkstack-attest, its own
# Temporal namespace and bucket, so the lane's engine and its mode record are
# untouched), in observe mode, trusting this cluster's service-account issuer
# (kind.yaml) as an attestor. One Orker's engine credential is a projected
# token of 600 s; the kubelet rewrites it at 80% of its life. Its check runs
# every five minutes, so the check after the first token's exp plus the leeway
# can only succeed on a rotated token: past that, the Orker's row still says
# kubernetes and no refusal, and token-watch shows the token was rewritten.
# Control: an Orker given a token for another audience refuses to boot.
attest=$out/attest
mkdir -p "$attest"
issuer=$(kctl get --raw /.well-known/openid-configuration | jq -r .issuer)
[ "$issuer" = https://kind-orker.orkstack.test ] || fail "the cluster's service-account issuer is $issuer, not kind.yaml's"
kctl get --raw /openid/v1/jwks >"$attest/cluster-jwks.json"
kctl -n orkstack-infra exec deploy/seaweedfs -- curl -fsS -X PUT --aws-sigv4 aws:amz:us-east-1:s3 \
	--user orkstack:orkstack-secret http://localhost:8333/orkstack-attest >/dev/null ||
	fail "the attested step's bucket could not be made"
engine_host=ork-attest.orkstack-attest.svc.cluster.local
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
	-subj "/CN=$engine_host" -keyout "$attest/tls.key" -out "$attest/tls.csr" 2>/dev/null
printf 'subjectAltName=DNS:%s,IP:%s\nextendedKeyUsage=serverAuth\n' "$engine_host" "$node_ip" >"$attest/ext.cnf"
openssl x509 -req -in "$attest/tls.csr" -CA "$tls/ca.crt" -CAkey "$tls/ca.key" -CAcreateserial -days 2 \
	-extfile "$attest/ext.cnf" -out "$attest/tls.crt" 2>/dev/null
kctl create namespace orkstack-attest >/dev/null
kctl -n orkstack-attest create secret tls ork-attest-tls --cert="$attest/tls.crt" --key="$attest/tls.key" >/dev/null
# An engine in observe or enforce signs what it hands other engines.
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$attest/signing.key" 2>/dev/null
kctl -n orkstack-attest create secret generic ork-attest-signing --from-file=signing.key="$attest/signing.key" >/dev/null
kctl -n orkstack-attest create configmap proof-ca --from-file=ca.crt="$tls/ca.crt" >/dev/null
kctl -n orkstack-attest create configmap cluster-jwks --from-file=cluster-jwks.json="$attest/cluster-jwks.json" >/dev/null
kctl -n orkstack-attest create secret generic orkstack-s3 \
	--from-literal=ORK_S3_ACCESS_KEY=orkstack --from-literal=ORK_S3_SECRET_KEY=orkstack-secret >/dev/null
kctl -n orkstack-attest create configmap orkstack \
	--from-literal=ORK_TEMPORAL_ADDRESS=temporal.orkstack-infra.svc.cluster.local:7233 \
	--from-literal=ORK_TEMPORAL_NAMESPACE=ork-attest \
	--from-literal=ORK_ARTIFACT_BACKEND=s3 \
	--from-literal=ORK_S3_ENDPOINT=http://seaweedfs.orkstack-infra.svc.cluster.local:8333 \
	--from-literal=ORK_S3_BUCKET=orkstack-attest \
	--from-literal=ORK_S3_PATH_STYLE=true >/dev/null
kctl -n orkstack-attest create configmap ork-attest \
	--from-literal=ORK_AUTH_MODE=observe \
	--from-literal=ORK_AUTH_ISSUERS="issuers:
  cluster:
    issuer: $issuer
    kind: service
    attests: kubernetes
    pod_namespaces:
      - orkstack-attest
    dedicated: true
    audiences:
      - https://ork-attest.orkstack.test/orker
    algorithms:
      - RS256
    max_lifetime: 10m
    jwks_file: /etc/ork-attest/keys/cluster-jwks.json
" \
	--from-literal=ORK_AUTH_ORKERS="orkers:
  - subject: claims:cluster:sub=system:serviceaccount:orkstack-attest:orker
    pool: attest
    attested: kubernetes
" >/dev/null
kctl apply -k deploy/kubernetes/kind/attest/engine >/dev/null || fail "the attested step's engine could not be applied"
kctl -n orkstack-attest rollout status deploy/ork-attest --timeout=300s >/dev/null || fail "the attested step's engine never became ready"
attested_orkctl() { "$tools/orkctl" --server "https://$node_ip:30443" --ca-file "$tls/ca.crt" "$@"; }
kctl apply -k deploy/kubernetes/kind/attest/orker >/dev/null || fail "the attested Orker could not be applied"
kctl apply -k deploy/kubernetes/kind/attest/orker-wrong-audience >/dev/null || fail "the wrong-audience Orker could not be applied"
kctl -n orkstack-attest rollout status deploy/orker --timeout=600s >/dev/null || fail "the attested Orker never became ready"
booted=$(date +%s)
pod=$(kctl -n orkstack-attest get pods -l orkstack.test/attest=attested -o jsonpath='{.items[0].metadata.name}')
uid=$(kctl -n orkstack-attest get pod "$pod" -o jsonpath='{.metadata.uid}')
orker_id=cluster/orkstack-attest/$pod/$uid
first_iat=$(kctl -n orkstack-attest exec "$pod" -c token-watch -- cut -d. -f2 /var/run/orkstack/engine/token) ||
	fail "the attested Orker's token could not be read"

# The control: a wrong audience is refused at boot, naming the credential.
for _ in $(seq 1 60); do
	kctl -n orkstack-attest logs deploy/orker-wrong-audience -c orker --previous >"$attest/wrong-audience.log" 2>/dev/null &&
		[ -s "$attest/wrong-audience.log" ] && break
	sleep 5
done
# Refused for its credential, never for anything else the engine checks first.
! grep -q "does not answer to Host" "$attest/wrong-audience.log" ||
	fail "the wrong-audience Orker was refused for its Host header, not its credential"
expect "$attest/wrong-audience.log" "did not accept this Orker's credential \(token_file\): unauthenticated|orker\.engine\.auth\.attestor" \
	"an Orker given a token for another audience refuses to boot"

# At boot, then past the first token's exp + the leeway and one check.
attested_orkctl orker list --json >"$attest/orkers-at-boot.json"
jq -e --arg id "$orker_id" '.orkers[] | select(.orkerId == $id) | select(.attestor == "kubernetes")' \
	"$attest/orkers-at-boot.json" >/dev/null || fail "the attested Orker's row does not say kubernetes at boot"
log "ok: the attested Orker booted as $orker_id; waiting past its first token's life and one check (about 16 minutes)"
sleep $((booted + 16 * 60 - $(date +%s)))
attested_orkctl orker list --json >"$attest/orkers-after.json"
jq -e --arg id "$orker_id" '.orkers[] | select(.orkerId == $id) | select(.attestor == "kubernetes") |
	select((.credentialRefused // null) == null) | select((.cordoned // false) | not)' \
	"$attest/orkers-after.json" >/dev/null ||
	fail "past its first token's life, the attested Orker's row is not kubernetes, unrefused and uncordoned"
last_iat=$(kctl -n orkstack-attest exec "$pod" -c token-watch -- cut -d. -f2 /var/run/orkstack/engine/token) ||
	fail "the attested Orker's token could not be read again"
[ "$first_iat" != "$last_iat" ] || fail "the kubelet never rewrote the attested Orker's token"
log "ok: the kubelet rewrote the token, and the Orker's checks past the first one's life were accepted"
kctl -n orkstack-attest logs deploy/orker -c orker >"$attest/orker.log" 2>&1 || :
kctl -n orkstack-attest logs deploy/ork-attest >"$attest/engine.log" 2>&1 || :
kctl delete namespace orkstack-attest --wait=false >/dev/null

log "== Docker's rootless engine and a container's limits"
kctl apply -k deploy/kubernetes/kind/rootless-dind >/dev/null
kctl -n orkstack wait --for=condition=Ready pod/rootless-dind --timeout=300s >/dev/null ||
	fail "the rootless engine's pod never became ready"
kctl -n orkstack exec rootless-dind -- docker run --rm --memory 64m --cpus 0.5 --pids-limit 100 "$PROBE_IMAGE" \
	sh -c 'echo "memory.max: $(cat /sys/fs/cgroup/memory.max)"; echo "cpu.max: $(cat /sys/fs/cgroup/cpu.max)"' 2>/dev/null |
	tee "$out/rootless-limits.txt"
kctl -n orkstack logs rootless-dind >"$out/rootless-daemon.log"
expect "$out/rootless-limits.txt" '^memory.max: max$' "rootless engine: --memory 64m is not applied"
expect "$out/rootless-limits.txt" '^cpu.max: max ' "rootless engine: --cpus 0.5 is not applied"
expect "$out/rootless-daemon.log" 'Running in rootless-mode without cgroups' "rootless engine: the daemon says it runs without cgroups"
kctl delete -k deploy/kubernetes/kind/rootless-dind --ignore-not-found >/dev/null

log "PASS: the check held on kind, and the rootless engine drops limits; evidence in ${out#"$root"/}"
