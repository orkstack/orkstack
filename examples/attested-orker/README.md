# attested-orker

An Orker that SPIRE attests, on `make up`, and the attestation ladder from
`observe` to `enforce` and back. THIS IS A RECIPE: what it shows is how the
stack is configured, not an Orkflow, so it runs the examples you already have.

## What `make up` sets up

`make up` runs SPIRE beside the stack (`scripts/stack.sh`, `test/tools/spirerun`):
a SPIRE server, an agent and spiffe-helper, from the images
`deploy/spire-server-image.txt`, `deploy/spire-agent-image.txt` and
`deploy/spiffe-helper-image.txt` pin. The helper keeps two files fresh under
`.data/identity/spire/out/`:

- `svid.jwt`, the Orker's JWT-SVID for `spiffe://orkstack.test/orker/main/orker-0`:
  the Orker's credential (`orker.engine.auth.method: token_file`,
  `attestor: spiffe`), read at every request, so a rotated SVID is sent as it is;
- `bundle.json`, the trust domain's JWT bundle: the keys of the engine's
  `spire` issuer (`attests: spiffe`, `jwks_file`).

The engine's `auth.orkers` marks pool `main` attested (`attested: spiffe`,
`claims:spire:sub=spiffe://orkstack.test/orker/main/*`), so the Orker's id is
`spire/main/orker-0`. `auth.orker_attestation` starts at `observe`, which
refuses nothing. `SPIRE=0 make up` gives the Orker the development issuer's
static token instead. The quickstart has no SPIRE: its Orker presents a static
token.

## The ladder

With the admin's token, `export ORK_TOKEN_FILE=.data/identity/admin.token`:

```sh
ORK_TOKEN_FILE=.data/identity/spire/out/svid.jwt orkctl whoami   # issuer spire, Orker spire/main/orker-0, the four Orker-only permissions at pool main
orkctl orker list                                               # the CREDENTIAL column says spiffe
orkctl admin auth status                                        # the mode and the Orker attestation
orkctl admin auth raise --orker-attestation                     # records observe for pool main (a minute)
make down && make up ORKER_ATTESTATION=enforce                  # the engine restarted at enforce
orkctl admin auth raise --orker-attestation                     # records enforce
orkctl orkflow create examples/decide-and-route.ork.yaml
orkctl run submit decide-and-route -w                           # still SUCCEEDED: the Orker is attested
```

At `enforce`, only an Orker SPIRE attests may mint a task's identity, commit an
engine-recorded result, use a payload key or host an event source at pool
`main`; any other is refused `ORKER_NOT_ATTESTED`: the development issuer's
`dev-orker` token (`.data/identity/orker.token`) then holds none of them there,
which `ORK_TOKEN_FILE=.data/identity/orker.token orkctl whoami` shows. A
running engine keeps its configuration, so a new rung takes `make down` first,
and `make up` keeps the rung it was last given (`.data/identity/orker-attestation`), because an engine
configured below the deployment's record refuses to boot.

Back down, the record first:

```sh
orkctl admin auth lower --orker-attestation observe
make down && make up ORKER_ATTESTATION=observe
```

## Reference

- [docs/AUTHENTICATION.md](../../docs/AUTHENTICATION.md), "Attested Orkers"
- [docs/DEPLOY.md](../../docs/DEPLOY.md), "Turning Orker attestation on, and off"
