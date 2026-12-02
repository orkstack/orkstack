# Add a provider as an image

Ship a credential or secret provider as an OCI image, and let tasks use it through a grant, without a release of OrkStack.

## Example

Declare the image by digest, beside your other providers, identically on `ork` and `orker`:

```yaml
providers:
  gcp:
    type: image
    uses: ghcr.io/acme/ork-provider-gcp@sha256:9c1e…
    audience: //iam.googleapis.com/projects/123456/locations/global/workloadIdentityPools/ork/providers/ork
    with:
      project: acme-prod
    max_lifetime: 1h
```

A grant names `gcp` as its provider, as it would name `aws` or `vault`. Each time a task's attempt needs a secret or a credential, an Orker runs the image once: the image reads the attempt's token and the request from files, writes its answer as files, and exits.

## What the image must do

- Carry the labels `org.orkstack.service.contract=1` and `org.orkstack.service.profile=provider/1`, and an interface (`kind: ServiceInterface`, `profile: provider`) that says which operations it answers.
- Answer each operation within its timeout, in `result.json`, and say how long a credential lives: never longer than `max_lifetime`.
- Keep what it needs between operations, a lease id to revoke, in `/orkstack/service/state`.

## Test it

```bash
orkctl service test ghcr.io/acme/ork-provider-gcp@sha256:9c1e… --profile provider --with-file with.yaml --locator db
```

It runs each operation the interface declares with a token made for the test, with no network unless you pass `--allow-network`, and checks the answers. The Bash example in `test/fixtures/provider-bash` passes it.

## See also

- [PROVIDER_CONTRACT.md, "Declaring one"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDER_CONTRACT.md#declaring-one): every key, and the rules boot holds it to
- [PROVIDER_CONTRACT.md, "One operation"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDER_CONTRACT.md#one-operation): the files an image reads and writes
- [PROVIDER_CONTRACT.md, "What an exit means"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDER_CONTRACT.md#what-an-exit-means): how an ending reaches the task
- [PROVIDERS.md, "The `image` type"](https://github.com/orkstack/orkstack/blob/main/docs/PROVIDERS.md#the-image-type): where it sits among the providers
