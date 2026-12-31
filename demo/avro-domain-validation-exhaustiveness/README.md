# demo/avro-domain-validation-exhaustiveness

Guided, interactive walkthrough of the one failure mode unique to the Avro binding: **artifact poisoning at
the first record**. The proxy starts fine — every mistake here is a *schema-relative* verdict the startup
validation cannot see. At the first record under a schema id, the configured entries are compiled once per
candidate position signature the schema can produce; if that compilation fails, the artifact is poisoned —
permanently, cached, and identically for every record that follows, valid or not.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. The default registry is Apicurio.

## What you'll see

| Mistake in the config | Where it dies | Why |
|---|---|---|
| Missing `minMatches` / unknown `kind` token / uncompilable path | startup (`up.sh` exits 1) | binding-time validation — needs no schema |
| CEL predicate that doesn't type-check against the position's signature (`value > 500.0` on a string) | first record under the artifact, permanent | typed compile per candidate signature — needs the schema |
| Uncovered union branch (`kind: string` but not `kind: null`) | first record, permanent | exhaustiveness verdict at artifact build |
| Unreachable sub-check (`kind: null` against a bare string field) | first record, permanent | same complete pass — both failure classes reported together |
| Path that matches nothing in the schema | first record, permanent — whatever `minMatches` says | zero candidates is a configuration fault, never a legitimate absence |

And alongside those, one rescue: `kind: any`, the documented catch-all, which compiles and logs a warning per
artifact build that uses one.

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired. The plugin's configuration
contract — exhaustiveness, artifact poisoning, `kind: any` — is documented in the Proxy User reference and the
`manipulation-format-avro-generic` README; those are the contract, not this walkthrough.

## Requirements

This demo owns no requirements; it demonstrates the artifact-build contract of the Avro binding:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | An uncovered candidate poisons the artifact at first use; every later record under the same schema id fails identically, including valid ones | Part 1 |
| — | A zero-candidate path poisons the artifact whatever `minMatches` says | Part 3 (`proxy-config.zero-candidates.yaml`) |
| — | An unreachable sub-check is a configuration failure, reported with any uncovered candidate in one pass | Part 4 (`proxy-config.unreachable-subcheck.yaml`) |
| — | A CEL type error lands at artifact build, not startup — the asymmetry with the JSON binding | Part 5 (`proxy-config.cel-type-error.yaml`) |
| — | `kind: any` is the documented opt-out, logged per artifact build | Part 2 (`proxy-config.kind-any.yaml`) |
| — | The poison is per `(schemaId, flavor)` and cached; startup succeeds — detection is record-time by design | Parts 1–5 |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, every plugin on its classpath — and, uniquely here, *the configuration itself is expected
to be hostile*: the deliberately broken variants exist to be rejected. **Untrusted:** the broker, the schema
registry, the record bytes.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Anyone copying a `proxy-config.*` variant into production | Each file says `deliberately broken` in its header; none is a deployment shape; the failure mode is the feature |
| "Reusing" `kind: any` to silence exhaustiveness in production | The plugin logs a WARN per artifact build that uses one — the opt-out is visible in the log, never silent |

**Not a boundary:** the demo validates on produce only (INTO_CLUSTER); conformance runs ahead of the domain
checks in the `Chain`, exactly as composed in production use.
**Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in `demo/rig/pom.xml`.

## Architecture and decisions

- **One union, one schema, minimal data.** The fixture schema (`Subscription`) is two fields: `id` (a bare
  string) and `cardNumber` (`["null","string"]`). The exhaustiveness story is about the *config↔schema*
  relationship, not the data — every fixture is tiny and hand-checked.
- **The proxy starts fine.** Missing `minMatches` and unknown `kind` tokens die at startup; everything in the
  variant configs is a binding that succeeds and a *verdict* that needs the schema in play — so it lands at
  the first record under the artifact, permanently and cached per `(schemaId, flavor)`.
- **The poison is evaluated before any datum is inspected.** Artifact build runs after the framing parse and
  before the first position is matched — so the *valid* fixture rejects exactly like a broken one, and the
  failure message names the entry and the schema id, never the record.
- **Both failure classes are reported in one complete pass** (uncovered candidates and unreachable
  sub-checks, together); `minMatches: 0` rescues nothing here — zero candidates is a schema-level verdict.
- **A different artifact is unaffected.** Compilation and poisoning are per `(schemaId, flavor)`; a schema id
  whose entries all cover compiles independently. Schema drift (a union widening to a new branch) poisons the
  previously valid config the same way, until the config covers the new branch — by binding every branch, or
  by `kind: any`, never by weaker enforcement.
- **Every variant is a full config file** (norms: variants as files, never prose edits the reader must make).
  Broken ones carry a `deliberately broken` header and still pass startup.

## Using it — the walkthrough

Layout: `proxy-config.yaml` (the reference — covered) · five variants (four deliberately broken, one rescue) ·
`schemas/subscription.avsc` · `records/`.

### Part 0 — the reference config works

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.yaml
source demo/rig/work/registry.env
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
echo "subscription schema id: $SUB_ID"
demo/rig/record encode-avro --schema demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc \
  --value-json demo/avro-domain-validation-exhaustiveness/records/subscription-valid.json > /tmp/sub-valid.bin
demo/rig/record encode-avro --schema demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc \
  --value-json demo/avro-domain-validation-exhaustiveness/records/subscription-no-card.json > /tmp/sub-nocard.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1001 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1002 --schema-id "$SUB_ID" --value-file /tmp/sub-nocard.bin
```

Both print `ACCEPTED partition=0 offset=…` — every candidate covered, artifact builds, records flow.

### Part 1 — uncovered union branch (uncovered candidate)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.uncovered-union.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1003 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1004 --schema-id "$SUB_ID" --value-file /tmp/sub-nocard.bin
```

Both print `REJECTED …` — including the valid one. The artifact never built: the config covers the string
branch only, and the schema can produce `null`. The proxy log says exactly that:

```shell
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -4
```

The caused-by chain names the entry (`$.cardNumber`, code `card-number-format`), the schema id, and the
offending candidate: `candidate signature NULL is admitted by no sub-check (entry '$.cardNumber', code
'card-number-format') — cover every candidate, or use a 'kind: any' catch-all`. Run the send again — the
poison is cached per `(schemaId, flavor)`, so the failure is identical and instant.

### Part 2 — the documented rescue: `kind: any`

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.kind-any.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1005 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1006 --schema-id "$SUB_ID" --value-file /tmp/sub-nocard.bin
```

Both ACCEPTED. The catch-all compiled; the null branch now flows through unchecked. The artifact build logged
a warning — find it:

```shell
grep -i "kind: any" demo/rig/work/proxy.log | tail -3
```

That warning is the opt-out's price: the catch-all remedies coverage, never truth. Reach for it when the
schema is evolving under a pinned config, not to silence a config you could just fix.

### Part 3 — zero candidates (a path that can never match)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.zero-candidates.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1007 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
```

REJECTED. `$.card.number` selects into a record named `card` that does not exist here. Zero candidates poisons
the artifact regardless of multiplicity — `minMatches: 1` did not save it, and `minMatches: 0` would not
either; it is a schema-level verdict about the entry itself, not a per-record count.

### Part 4 — unreachable sub-check (a check that can never fire)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.unreachable-subcheck.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1008 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -3
```

REJECTED. The `kind: null` sub-check on `$.id` (a bare string) routes nothing — "sub-check at index 1 (kind:
[null]) is admitted by no candidate under the schema (entry '$.id', code 'id-format') — a check that can never
fire is a configuration failure". Note the entry *did* cover its own candidate; both failure classes are
reported in one complete pass, so a poisoned config tells you everything wrong in one go, not one thing per
restart.

### Part 5 — a CEL type error (the asymmetry with the JSON binding)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.cel-type-error.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1009 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -3
```

REJECTED. `value > 500.0` against a `STRING` candidate — cel-java finds no matching overload, the compile of
that candidate fails, and the artifact poisons. In the **JSON binding the same class of mistake dies at
startup** (untyped CEL, compiled once, no schema needed); here the predicate is compiled per candidate
signature, so it needs the schema — and lands at the first record. Detection time is a function of when the
compiler can see types.

### Part 6 — swap back, and know where you stand

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation-exhaustiveness/proxy-config.yaml
SUB_ID=$(demo/rig/register-schema.sh subscriptions-avro-value AVRO demo/avro-domain-validation-exhaustiveness/schemas/subscription.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key sub-1010 --schema-id "$SUB_ID" --value-file /tmp/sub-valid.bin
demo/rig/down.sh
```

The restart clears the artifact cache — a poisoned verdict does not survive an `up.sh`; the failure would
reappear at the first record, exactly as before. The diagnosis does not need remembering: the entry, the
schema id and the offending candidate are in the log.

**Schema drift, by extension.** Widen `cardNumber` to `["null","string","bytes"]` and register it under the
same subject: the previously valid config now poisons on the new branch — fail-closed until the config covers
it (an explicit `kind: bytes` sub-check or `kind: any`), never by weakening enforcement. That is the same
mechanism you just exercised, aimed at a moving schema.

## See also

- `demo/avro-domain-validation` — the flagship: the composed, correct configuration and every failure shape
- `demo/proxy-misconfiguration` — the startup-time half: unknown plugins, missing `minMatches`, JSON CEL errors
- `manipulation-format-avro-generic` — the plugin; its README carries exhaustiveness and poisoning in full
- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — failure semantics and the ordering rule
- `dev/adrs/0026-domain-validation-kind-discriminated-checks.md` — the kind-discriminated grammar and the exhaustiveness ruling
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
