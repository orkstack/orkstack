# Attest your Orkers

Let each Orker prove who it is with its pod's service-account token, or with its SPIRE identity, instead of a stored credential. Then a pool's Orkers can be checked by the platform, and a copied credential stops working at that pool.

Attestation needs authentication on: `auth.mode` must be `observe` or `enforce` ([Turn on authentication](/docs/operate/authentication/)). It is off by default.

## 1. Trust the attestor

Mark the issuer that the platform signs with `attests:`. This example is a Kubernetes cluster:

```yaml
auth:
  issuers:
    cluster:
      issuer: https://oidc.prod-east.acme.dev
      kind: service
      attests: kubernetes
      pod_namespaces:
        - orkstack-gpu
      dedicated: true
      audiences:
        - https://ork.acme.dev/orker
      algorithms:
        - RS256
      max_lifetime: 10m
      jwks_file: /etc/orkstack/cluster-jwks.json
```

The audience must be one the Orker's token carries, and it must not be the cluster's own API server. Give each cluster its own key file.

## 2. Name the pool's subject

Bind the pool to the attested service account, and say which attestor must vouch for it:

```yaml
auth:
  orkers:
    - subject: claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker
      pool: gpu
      attested: kubernetes
```

## 3. Point each Orker at its token

Each Orker reads its own attestor's token at every request, and says which attestor that is:

```yaml
orker:
  engine:
    url: https://orkstack.acme.dev
    auth:
      method: token_file
      token_file: /var/run/secrets/orkstack/token
      attestor: kubernetes
```

An Orker that names a different attestor than the engine does refuses to start.

## 4. Record the rung, then enforce it

Attestation moves one step at a time, with a rolling restart after each configuration change:

1. Set `auth.orker_attestation: observe` in every engine, and restart them. Nothing is refused. `observe` only counts and logs what enforce would refuse.
2. Move the pool's Orkers to their tokens, one pool at a time. Drain each old Orker first, because a moved Orker is a new pod and a new Orker id.
3. Record the pool with `orkctl admin auth raise --orker-attestation`. It refuses unless every engine holds the same configuration.
4. Check the gate. No Orker of the pool may be unattested:

   ```bash
   orkctl orker list -F pool=gpu -F attestor!=kubernetes
   ```

5. Set `auth.orker_attestation: enforce` in every engine, with `auth.mode: enforce`, restart them, and run `orkctl admin auth raise --orker-attestation` again.

The full order, and the way back, are in [DEPLOY.md](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#turning-orker-attestation-on-and-off).

## Check it

- `orkctl admin auth status` shows whether every engine holds the record. A line starting `below record:` names an engine to restart.
- An Orker the engine refuses at its pool cordons itself, and shows `cordoned (credential refused)` in `orkctl orker list`. It lifts the cordon by itself once the engine accepts its credential again.

## Limits

- Attestation covers the four Orker-only permissions at an attested pool: minting identity tokens, committing results, payload keys and event-source hosting. It does not cover an Orker's Temporal or object-storage credential.
- A copied attested token works until its life ends, `max_lifetime` plus the clock skew. Keep `max_lifetime` short, and disable the principal to stop it at once.
- Keep RBAC on token requests and exec into Orker pods with the operator. Anyone who can use them can act as an attested Orker.

## See also

- [AUTHENTICATION.md, "Attested Orkers"](https://github.com/orkstack/orkstack/blob/main/docs/AUTHENTICATION.md#attested-orkers): the issuer, the subject and the refusals at boot
- [AUTHENTICATION.md, "The Orker attestation"](https://github.com/orkstack/orkstack/blob/main/docs/AUTHENTICATION.md#the-orker-attestation): the mode record's member, and how raise and lower work
- [DEPLOY.md, "Attested Orkers"](https://github.com/orkstack/orkstack/blob/main/docs/DEPLOY.md#attested-orkers): one key file per cluster, and per-pod Orker ids
- [ACCESS.md, "How a request is decided"](https://github.com/orkstack/orkstack/blob/main/docs/ACCESS.md#how-a-request-is-decided): the rule that refuses an unattested caller
- [SECURITY_MODEL.md, "Attested Orkers"](https://github.com/orkstack/orkstack/blob/main/docs/SECURITY_MODEL.md#attested-orkers): what a stolen attested credential gets, and the controls it depends on
- [TROUBLESHOOTING.md](https://github.com/orkstack/orkstack/blob/main/docs/TROUBLESHOOTING.md): what `credential refused`, `ORKER_NOT_ATTESTED` and a refused raise mean
