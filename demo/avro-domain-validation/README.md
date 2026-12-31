# demo/avro-domain-validation

Guided, interactive walkthrough: the payload-scope `AvroDomainValidation` step checking business rules on
Resolved Avro order records in flight — after `SchemaResolution` strips the framing, `ReadAvro` decodes the member and a `SchemaValidation`
step has checked conformance in the same `Chain` — and rejecting the ones that break the rules with
`INVALID_RECORD`.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. The default schema registry is Apicurio; every
`--registry apicurio` below can be replaced with `--registry confluent`. This scenario is the framed
sibling of `demo/json-domain-validation`.

## What you'll see

- Conformance composed ahead of domain validation, the way the proxy composes them: a payload that does not
  conform to the registered schema fails as a `SchemaConformanceException` and never reaches the checks.
- A business-rule violation failing as a `ValidationException` — and that the two are distinguishable in the
  log and on the wire (`recordErrors`), while the Java client collapses both to `InvalidRecordException`.
- Predicates vs multiplicity (`maxMatches`), a cardinality failure on a map position (`minMatches: 1`), and an
  explicit union `null` branch carrying a cross-field `this` invariant (a card number is required over 500).
- The record bytes never appear in the failure output — the configured static message is all that surfaces.

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired (a single virtual cluster, a
single manipulation INTO_CLUSTER, one `ApplyTo` on `recordValue`, one `Chain`). The plugin's configuration
contract is documented in the Proxy User reference and the plugin's Javadoc — those are the contract, not
this walkthrough.

## Requirements

This demo owns no requirements; it demonstrates the Avro domain-validation path, composed after conformance:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Only schema-conformant, business-conformant records land; violations fail `INVALID_RECORD` under `onError: respond` | Parts 1–4; `proxy-config.yaml` |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Part 1; `--tombstone` |
| — | Predicates vs multiplicity on framed Avro; a malformed phone fails even below the limit; `maxMatches: 2` rejects three well-formed ones | Parts 1–3; `records/order-invalid-phone.json`, `records/order-three-phones.json` |
| — | A nullable union is one position with two explicit sub-checks; the `kind: null` branch carries a cross-field `this` invariant | Parts 1–3; `records/order-low-value-no-card.json` vs `records/order-high-value-no-card.json` |
| — | `minMatches: 1` bites only where the datum can genuinely carry no position — a map key; declared Avro fields always materialise | Parts 1–3; `records/order-no-region.json` (cardinality failure, locator `""`) |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the schema registry, and the
record bytes — the fixtures are hand-checked, and the walkthrough deliberately sends questionable ones.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; the failure semantics (`respond` → `INVALID_RECORD`) are documented here and in the module README — not a deployment shape |
| Crafted/non-conformant frames in the walkthrough reaching the proxy | Intentional — the conformance reject path cannot be exercised otherwise; documented, not a vulnerability |
| CEL predicates in the config | Compiled per candidate signature at artifact build (first record), evaluated by a closed, terminating engine (RE2-backed); the config is yours to audit — it is four rules |
| Hostile encoded fixtures in `records/` | Hand-checked, table in Part 1; nothing grows unbounded |

**Not a boundary:** validation happens on the produce path (INTO_CLUSTER); ordering (conformance → domain →
masking) is the Proxy User's to compose — this config shows it, the plugin cannot enforce it.
**Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in `demo/rig/pom.xml` to match the project's
`kroxylicious.version` pin.

## Architecture and decisions

- **Payload scope, nested in `ApplyTo`, composed in a `Chain`.** `SchemaValidation` runs first, then
  `AvroDomainValidation`. Domain checks belong on conforming data; a non-conformant payload fails as a
  `SchemaConformanceException` in the first step and never reaches the checks.
- **A nullable Avro union is one position, not an absence.** The reader materialises declared fields, so
  `$.cardNumber` matches once per record in both branches — the `kind: null` sub-check is mandatory, and here
  it carries the cross-field invariant `this['amount'] <= 500.0` (`this` binds the converted document as
  nested maps, in declaration order). An under-covered entry poisons the artifact at first use — that is
  `demo/avro-domain-validation-exhaustiveness`' subject.
- **`minMatches: 1` has fewer teeth in Avro than in JSON.** A declared scalar always exists once decoded, so
  the one place an Avro record can carry *no position* for a path is into a map (absent key) or an out-of-range
  array index — hence the `$.meta['region']` rule. A JSON document can simply lack `$.address.postcode`; an
  Avro Order cannot lack `postcode` without failing conformance.
- **Every candidate covered, on purpose.** Each entry's sub-checks cover every branch the schema can produce
  (`string`/`null` for the union), so the artifact builds. The sibling scenario breaks that on purpose, and shows the one sanctioned rescue.
- **The demo encoder is a strict teaching tool.** `demo/rig/record encode-avro` speaks records, unions,
  arrays, maps, enums and primitives; logical types (timestamps, decimals, dates) and `fixed`/`bytes` are out
  of scope for it — those positions are covered by the module's unit tests, not re-demoed here.
- **Checks compile at artifact build, not startup.** Startup catches binding mistakes (missing `minMatches`,
  bad `kind` tokens, path grammar); schema-relative verdicts land at the first record — see the sibling
  scenario and `demo/proxy-misconfiguration` for the detection-time split.

## Using it — the walkthrough

Layout: `proxy-config.yaml` · `schemas/order.avsc` · `records/`.

### Part 0 — start the rig

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-domain-validation/proxy-config.yaml
source demo/rig/work/registry.env   # exports $REGISTRY_URL
```

### Part 1 — meet the document set, and register the schema

| File | What's wrong with it (exactly one thing) |
|---|---|
| `records/order-valid.json` | nothing — `SW1A 1AA`, one phone, card present, region `LHR` |
| `records/order-two-phones.json` | nothing — exactly at the `maxMatches: 2` limit, card absent (cheap order) |
| `records/order-low-value-no-card.json` | nothing — card null, amount 42 (null branch, invariant holds) |
| `records/order-bad-postcode.json` | postcode fails the GB-format predicate |
| `records/order-no-region.json` | `meta` has no `region` key — `minMatches: 1` fails (cardinality; the path matches nothing) |
| `records/order-bad-region.json` | region `lhr` fails the `^[A-Z]{3}$` predicate |
| `records/order-three-phones.json` | each phone well-formed; three of them — `maxMatches: 2` fails |
| `records/order-invalid-phone.json` | phone fails the predicate (`call-me`); count is fine |
| `records/order-high-value-no-card.json` | card null on a 750 order — the null-branch cross-field invariant fails |
| `records/order-bad-card.json` | card fails the 12–19 digit predicate |

```shell
AVRO_ID=$(demo/rig/register-schema.sh orders-avro-domain-value AVRO demo/avro-domain-validation/schemas/order.avsc)
echo "avro=$AVRO_ID"
```

Encode the valid order once by hand to see the tool work, then produce each document:

```shell
demo/rig/record encode-avro --schema demo/avro-domain-validation/schemas/order.avsc \
  --value-json demo/avro-domain-validation/records/order-valid.json > /tmp/order-valid.bin
for f in order-valid order-two-phones order-low-value-no-card order-bad-postcode order-no-region order-bad-region order-three-phones order-invalid-phone order-high-value-no-card order-bad-card; do
  printf '%-24s ' "$f"
  demo/rig/record encode-avro --schema demo/avro-domain-validation/schemas/order.avsc \
    --value-json "demo/avro-domain-validation/records/$f.json" > "/tmp/$f.bin" \
    && demo/rig/record send --bootstrap localhost:9199 --topic orders --key "$f" \
         --schema-id "$AVRO_ID" --value-file "/tmp/$f.bin"
done
```

Expected outcomes:

| Record | Outcome | Why |
|---|---|---|
| `order-valid` | ACCEPTED | conforms; every rule holds |
| `order-two-phones` | ACCEPTED | at the `maxMatches: 2` limit |
| `order-low-value-no-card` | ACCEPTED | null branch, `this['amount'] <= 500.0` holds |
| `order-bad-postcode` | REJECTED | `gb-postcode` — predicate |
| `order-no-region` | REJECTED | `region-present` — cardinality (locator `""`) |
| `order-bad-region` | REJECTED | `region-present` — predicate |
| `order-three-phones` | REJECTED | `phones-max` — `maxMatches: 2` |
| `order-invalid-phone` | REJECTED | `phones-max` — predicate |
| `order-high-value-no-card` | REJECTED | `card-number` — null-branch invariant |
| `order-bad-card` | REJECTED | `card-number` — string-branch predicate |

And the tombstone (default presence behaviour — no gate configured):

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key A-1011 --tombstone
```

```text
ACCEPTED partition=0 offset=…
```

### Part 2 — ordering, and which failure is which

The `Chain` runs conformance first. Send bytes that are not conformant Avro under the registered id — the
domain checks never see the record, and the failure is a `SchemaConformanceException`, not a
`ValidationException`:

```shell
# The JSON document itself, framed with the AVRO id — decodes nowhere:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-raw \
  --schema-id "$AVRO_ID" --value-file demo/avro-domain-validation/records/order-valid.json

# Truncated Avro — the frame is fine, the bytes don't decode:
head -c 8 /tmp/order-valid.bin > /tmp/truncated.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-trunc \
  --schema-id "$AVRO_ID" --value-file /tmp/truncated.bin

# An id the registry never heard of (permanent):
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-999 \
  --schema-id 999 --value-file /tmp/order-valid.bin
```

Each prints `REJECTED InvalidRecordException: …`. The exception *type* — conformance fault vs business-rule
fault — is not visible to the Java client; it rides the wire in `recordErrors` (produce v8+, not exposed to
Java) and in the proxy log.

### Part 3 — see what the proxy logged

```shell
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -12
```

Each rejected record leaves one `Manipulation failed` WARN line; the caused-by chain carries the
`ValidationException` (or `SchemaConformanceException`) whose message is the bounded, joined problems — the
configured `code` (`gb-postcode`, `phones-max`, `region-present`, `card-number`), the RFC 6901 `locator`
(`/postcode`, `/phones/2`, `/meta/region`, `/cardNumber`; `""` for the cardinality failure in
`order-no-region`), and the static message from the config — and **no bytes from the records**. Cardinality
problems are emitted first, then check failures in encounter order, capped at 10. (The rig ships a WARN-only
`log4j2.xml`; without it, log4j's default ERROR-only root would hide these lines.)

### Part 4 — consume what landed

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

You should see only the ACCEPTED keys: `order-valid`, `order-two-phones`, `order-low-value-no-card` and the
`A-1011` tombstone. Binary Avro prints as mojibake; that is expected.

### Part 5 — off-script

- Edit any `records/*.json`, re-produce, see what the proxy says. Try a postcode with a Unicode lookalike —
  the RE2 pattern is strict ASCII.
- Change `maxMatches: 2` → `1` in `proxy-config.yaml` and re-run Part 1 — `order-two-phones` flips to REJECTED.
  (`demo/rig/up.sh --config …` restarts the proxy.)
- Branch coverage is not optional: delete the `kind: null` sub-check from `card-number`, restart, and watch
  the *first record* fail as a configuration poison — that is the whole subject of
  `demo/avro-domain-validation-exhaustiveness`.
- Tighten the requirement: add `maxMatches: 0` on a path that must never match (e.g. a `giftNote` string) and
  try to produce a record that trips it.
- Produce directly to `localhost:9092` — the broker never hears of the rules. That is the system behaving as
  built, not a flaw.
- Schema evolution question: what happens to a config when the schema gains a new union branch? See the
  sibling scenario's off-script note.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the configuration surface, failure semantics,
  and the ordering rule (conformance → domain → masking)
- `manipulation-format-avro-generic` — the plugin this scenario exercises; its README carries the full rules
- `demo/avro-domain-validation-exhaustiveness` — the other half: what happens when the config cannot cover the schema
- `demo/json-domain-validation` — the JSON sibling (unframed schemaless, and framed JSON Schema; predicates vs multiplicity)
- `demo/schema-registry-validate` — the conformance step this scenario composes ahead of the checks
- `demo/proxy-misconfiguration` — when and how a broken proxy configuration is detected
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
