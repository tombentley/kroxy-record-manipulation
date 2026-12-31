# demo/json-domain-validation

Guided, interactive walkthrough: the payload-scope `JsonDomainValidation` step validating JSON order records
in flight against configured business rules — a GB postcode format (required on every record) and at most
two well-formed phone numbers — rejecting the ones that break the rules with `INVALID_RECORD`.

Two configurations ship here. `proxy-config.yaml` is the **unframed** (schemaless) mode: the member is
strict JSON, parsed and checked, no registry involved. `proxy-config.framed.yaml` is the **schemaful**
equivalent — the same domain rules, on Confluent-framed JSON, composed behind a `SchemaValidation`
step that enforces the registered JSON Schema first; the registry-backed sibling of
`demo/avro-domain-validation`. Parts 0–4 use the unframed config; Part 5 walks the framed one.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. The framed variant needs a registry; the unframed
walkthrough runs registry-free.

## What you'll see

- The two failure shapes side by side: a *predicate* failure (bad postcode format) and a *multiplicity*
  failure (three phones, each individually well-formed).
- `minMatches` governing absence vs presence, and `maxMatches` bounding multiplicity — including a
  `maxMatches: 0`-style absence assertion you can lift from the docs and try.
- That the record bytes never appear in the failure output — the configured static message is all that
  surfaces, on the wire in `recordErrors` and in the proxy log.
- In the schemaful variant (`proxy-config.framed.yaml`): conformance and domain validation composed the
  way the proxy composes them — a schema-invalid record fails as a `SchemaConformanceException` and never
  reaches the domain checks, and the two failure types are distinguishable in the log.
- That framed JSON still has no schema position typing: `kind:` is a runtime node-class filter, there is
  no artifact-build exhaustiveness, and the schema only ever feeds a best-effort warning — a different
  contract from framed Avro.

## Public API

**None.** Nothing here is an API; the configuration is hard-wired (one virtual cluster, one manipulation
INTO_CLUSTER, one `ApplyTo` on `recordValue`). The plugin's configuration contract is documented in the
Proxy User reference and the plugin's own README — those are the contract, not this walkthrough.

## Requirements

This demo owns no requirements; it demonstrates the JSON domain-validation path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Only business-rule-conformant records land; rule-breaking records fail `INVALID_RECORD` under `onError: respond` | Parts 2–3, 5; `proxy-config.yaml`, `proxy-config.framed.yaml` |
| UC-3 / FR-SR-01 | In the framed variant, conformance runs ahead of the domain checks in a `Chain`; a schema-invalid record fails as `SchemaConformanceException` and the domain rules never see it | Part 5; `proxy-config.framed.yaml`, `schemas/order.schema.json` |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Part 2; `--tombstone` |
| — | `minMatches: 1` rejects a record missing `$.address.postcode`; the `maxMatches: 2` multiplicity rejects three well-formed phones | Part 2; `records/order-no-postcode.json`, `records/order-three-phones.json` |
| — | The failing sub-check's static configured message is what surfaces — no payload bytes in the failure | Parts 3, 5 |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the schema registry
(the framed variant) and the record bytes.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; the failure semantics (`respond` → `INVALID_RECORD`) are documented here and in the module README — not a deployment shape |
| Hostile records in the fixtures | The documents are hand-checked and printed; nothing grows unbounded |
| CEL predicates in the config (`value.matches('…')`) | Compiled at startup, evaluated by a closed, terminating engine (RE2-backed); the config is yours to audit — it is three lines of it |
| Hostile or broken schema document served by the registry (framed variant) | The schema feeds only a best-effort warning: analysis is bounded (expansion budget, depth caps), its failures are swallowed to debug, and it is never an error and never poisons anything; conformance itself is `SchemaValidation`'s job, and that step failing closed is the intended posture |

**Not a boundary:** validation is produce-side only (INTO_CLUSTER), and business-rule validation is meant to
run *after* conformance — the Proxy User composes ordering; the plugin cannot enforce it. The unframed
config has no conformance step (no registry in play); the framed variant is the composed shape.
**Not a boundary:** unframed mode treats a frame-magic-byte-prefixed payload as invalid JSON (fail closed) —
correct, but surprising if you point a Confluent-framed client at this config. And framed mode treats
unframed bytes as a framing failure — the converse surprise.
**Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in `demo/rig/pom.xml` to match the project's
`kroxylicious.version` pin.

## Architecture and decisions

- **Payload scope, not record scope.** Validation is a payload-scope stage inside `ApplyTo`; presence is the
  member's own case — a tombstone transits reference-identical, reached by composition, not by a special case.
- **Two parse modes, one discriminator: `service:`.** Absent — unframed strict JSON (`proxy-config.yaml`), the
  self-contained path. Present — framed JSON (`proxy-config.framed.yaml`): the pipeline composes
  `Chain[SchemaResolution → ReadJson → SchemaValidation → JsonDomainValidation]` — the head strips the framing once and the
  schema identity rides the payload from there; `JsonDomainValidation` itself never sees the frame. The registry
  is consulted for schema *resolution* only. Conformance is `SchemaValidation`'s job, never this plugin's
  — the plugin uses the resolved schema solely for a best-effort pinned-type warning. A framed member without
  the resolving/read steps ahead fail permanently naming the missing step.
- **Framed JSON is not framed Avro.** There is no schema position typing, so checks still compile at plugin
  initialization against an untyped environment — startup catches binding mistakes in both modes. There is no
  artifact-build exhaustiveness and no zero-candidate poisoning (contrast `demo/avro-domain-validation`);
  `kind:` is a runtime node-class filter and `minMatches: 1` the only hard presence guard. When the framed
  schema pins a selected position to a CEL-mappable type no sub-check covers, the proxy logs a WARN naming
  the entry — and that is all.
- **The demo schema deliberately under-constrains.** `schemas/order.schema.json` requires `orderId` and a
  non-negative `amount` and forbids unknown properties — but postcode format and phone multiplicity are
  *absent* from it, because those are the domain rules' job. A schema that said more would shadow the checks
  the walkthrough exists to exercise.
- **Two ways to fail, exercised side by side.** `gb-postcode` fails on the *predicate* (bad format) or on
  *cardinality* (nothing at the path — `minMatches: 1`); `phones-max` fails on the predicate (`call-me`) or
  on cardinality (`maxMatches: 2`, three well-formed numbers). They are independent checks with independent
  messages; when both fail you get both problems.
- **CEL is compiled at startup**, not per record; a broken predicate is a configuration failure discovered at
  startup, not mid-traffic.
- **The record tool (`demo/rig/record`) is the only client-side Java** — for consistency with the other
  scenarios and because the console producer cannot emit tombstones. Unframed JSON could have been produced
  with `kafka-console-producer`; the demo keeps one path so the muscle memory transfers.

## Using it — the walkthrough

### Part 0 — start the rig

```shell
demo/rig/up.sh --config demo/json-domain-validation/proxy-config.yaml
```

No `--registry` flag needed: this config has no `__REGISTRY_URL__`, so the rig starts Kafka and the proxy
only. (`demo/rig/down.sh` when finished.)

### Part 1 — meet the document set

| File | What's wrong with it (exactly one thing) |
|---|---|
| `records/order-valid.json` | nothing — `SW1A 1AA`, one phone |
| `records/order-two-phones.json` | nothing — exactly at the `maxMatches: 2` limit |
| `records/order-bad-postcode.json` | postcode fails the GB-format predicate |
| `records/order-no-postcode.json` | no postcode anywhere — `minMatches: 1` fails |
| `records/order-three-phones.json` | each phone well-formed; three of them — `maxMatches: 2` fails |
| `records/order-invalid-phone.json` | phone fails the predicate (`call-me`); count is fine |

### Part 2 — produce, and watch the two failure shapes

Produce each document, one at a time, and watch the outcome line:

```shell
for f in order-valid order-two-phones order-bad-postcode order-no-postcode order-three-phones order-invalid-phone; do
  printf '%-24s ' "$f"
  demo/rig/record send --bootstrap localhost:9199 --topic orders --key "$f" --value-file "demo/json-domain-validation/records/$f.json"
done
```

```text
order-valid              ACCEPTED partition=0 offset=…
order-two-phones         ACCEPTED partition=0 offset=…
order-bad-postcode       REJECTED InvalidRecordException: …
order-no-postcode        REJECTED InvalidRecordException: …
order-three-phones       REJECTED InvalidRecordException: …
order-invalid-phone      REJECTED InvalidRecordException: …
```

And the tombstone (the default presence behaviour — no gate configured):

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key A-1005 --tombstone
```

```text
ACCEPTED partition=0 offset=…
```

### Part 3 — see what the proxy logged

Java clients collapse the failure to the partition error code (`InvalidRecordException`); the per-problem
detail rides `recordErrors` (produce v8+, not exposed to Java) and the WARN line the proxy logs for each
rejected record:

```shell
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -10
```

Each `Manipulation failed` line carries the topic, partition, direction, policy, category, step index and
plugin; the caused-by chain carries the `ValidationException` whose message is the bounded, joined problems —
the configured `code` (`gb-postcode`, `phones-max`), the RFC 6901 `locator` (`/address/postcode`,
`/phones/2`; `""` for cardinality failures), and the static message from the config — `postcode is not a GB
format`, `phone must be 10-15 digits…` — and **no bytes from the records**. (The demo ships a WARN-only
`log4j2.xml` for the proxy; without it, log4j's default ERROR-only root would hide these lines.)

### Part 4 — consume what landed

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

Only `order-valid`, `order-two-phones` and the tombstone arrive. The rest died at the proxy.

### Part 5 — the schemaful variant: JSON Schema in a registry

`proxy-config.framed.yaml` is the same two rules on Confluent-framed JSON, composed the way the proxy
composes them: `SchemaValidation` enforces the registered JSON schema first; `JsonDomainValidation` checks the
rules on what conforms (the member case — a resolved tree vs unframed bytes — selects the read path; there is
no mode key). The schema
(`schemas/order.schema.json`) deliberately says only what the domain rules cannot: `orderId` required,
`amount` required and non-negative, `phones` an array of strings, no unknown properties — postcode format
and phone multiplicity are absent from it on purpose.

Switch the rig (the framed config references `__REGISTRY_URL__`, so up.sh starts or reuses Apicurio):

```shell
demo/rig/up.sh --registry apicurio --config demo/json-domain-validation/proxy-config.framed.yaml
source demo/rig/work/registry.env   # exports $REGISTRY_URL
JSON_ID=$(demo/rig/register-schema.sh orders-json-domain-value JSON demo/json-domain-validation/schemas/order.schema.json)
echo "json=$JSON_ID"
```

Two more fixtures exist for this variant (the six from Part 1 all conform to the schema, so the domain
rules behave exactly as in Part 2):

| File | What's wrong with it |
|---|---|
| `records/order-negative-amount.json` | `amount: -5` — violates `minimum: 0` in the JSON schema |
| `records/order-amount-as-string.json` | `amount: "129.50"` — violates `type: number` |

Produce the full set — the framing is the file bytes with a magic byte and id prepended (no encoder
involved, the frame carries the document text itself):

```shell
for f in order-valid order-two-phones order-bad-postcode order-no-postcode order-three-phones order-invalid-phone order-negative-amount order-amount-as-string; do
  printf '%-24s ' "$f"
  demo/rig/record send --bootstrap localhost:9199 --topic orders --key "$f" \
    --schema-id "$JSON_ID" --value-file "demo/json-domain-validation/records/$f.json"
done
```

Expected outcomes — the same six as Part 2, plus the two conformance failures:

| Record | Outcome | Why |
|---|---|---|
| `order-negative-amount` | REJECTED | `SchemaConformanceException` — `minimum: 0`; never reaches the domain checks |
| `order-amount-as-string` | REJECTED | `SchemaConformanceException` — `amount` must be `number` |

The ordering is the point. Conformance and domain faults are both `INVALID_RECORD` on the wire and both
collapse to `InvalidRecordException` for the Java client, but the proxy log tells them apart — the WARN
lines for the two new fixtures carry a `SchemaConformanceException` in the caused-by chain (raised by the
first `Chain` step); the four Part 2 rejections carry a `ValidationException` (raised by the second):

```shell
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -16
```

The tombstone transits untouched, as before:

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key A-1008 --tombstone
```

```text
ACCEPTED partition=0 offset=…
```

And the two framed-mode facts worth taking away:

- The checks compiled at startup, before the registry was consulted — a broken predicate fails startup in
  framed mode exactly as in unframed mode. (Framed *Avro* instead compiles per candidate signature at the
  first record — that split is the subject of `demo/avro-domain-validation` and its sibling.)
- The registry schema is used only for a best-effort warning: when a schema pins a position an entry
  selects to a CEL-mappable type no sub-check admits (or a sub-check admits no pinned position), the proxy
  logs a WARN naming the entry — never an error, never poisoning. Part 6 has you trigger it.

Re-run Part 4's consumer to see the framed run's keys alongside the unframed run's — duplicates are
expected. (Produced without `--schema-id`, the Part 1 documents would fail at the framing check instead —
the two modes fail closed against each other's input.)

### Part 6 — off-script

- Edit `records/order-valid.json` — e.g. `"amount": 1e400`, a postcode with a Unicode lookalike, a `phones`
  entry that is a JSON number instead of a string (a `kind: string` entry skips non-string nodes silently;
  `minMatches`/`maxMatches` still count them). Re-produce; see what the proxy says.
- Change the multiplicity: `maxMatches: 2` → `1` and re-run Part 2 — `order-two-phones` flips to REJECTED.
  (Edit `proxy-config.yaml`, then `demo/rig/up.sh --config …` again to restart the proxy.)
- Add a third rule: require a `customerId` property with a pattern. Copy an existing entry, restart, and watch
  a previously-valid record start failing.
- Try `maxMatches: 0` on `$.fax` — absence asserted: any fax number anywhere in the document fails.
- Point the same config at framed traffic: send a Confluent-framed record at this proxy and watch it fail as
  invalid JSON (unframed mode is fail-closed against framed bytes — correctly).
- In the framed variant, change the `gb-postcode` entry's `kind: string` to `kind: int` in
  `proxy-config.framed.yaml` and restart the proxy with the framed config. Produce
  `order-valid`: the record is still ACCEPTED (`kind:` is a runtime node-class filter — no string node
  admits an int sub-check, so the check silently never fires), but the proxy logs a WARN naming the entry:
  the framed schema pins `$.address.postcode` to `STRING`, which no sub-check covers. That warning is the
  whole of the schema's influence in framed JSON — contrast `demo/avro-domain-validation-exhaustiveness`,
  where the analogous under-coverage poisons the artifact at the first record.
- Send `records/order-no-postcode.json` at the framed config: still REJECTED by the domain step, because
  the demo schema deliberately leaves `address` optional — `minMatches: 1` is the only hard presence guard,
  in both modes.
- Make a *config* mistake instead of a record mistake: delete the `minMatches` line, restart, and read the
  startup failure naming the entry. That's the subject of `demo/proxy-misconfiguration`.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — configuration schema, failure semantics,
  and the ordering rule (conformance → domain → masking)
- `manipulation-format-json-jackson2` — the plugin this scenario exercises; its README carries the full rules
- `demo/avro-domain-validation` — the framed-Avro sibling: same composition, but schema-relative typing and
  first-record exhaustiveness instead of the JSON ruling
- `demo/json-redaction` — what runs after the check: the destroy side of the ordering rule (masking, never checking)
- `demo/schema-registry-validate` — the conformance step the framed variant composes ahead of the checks
- `demo/proxy-misconfiguration` — when and how a broken proxy configuration is detected
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
