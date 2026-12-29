# demo/avro-mask

Guided, interactive walkthrough: the payload-scope `AvroMask` step redacting framed Avro payment records
in flight — the cardholder name, the PAN and every CVV replaced as records enter the cluster, the
replacements coerced to the position's schema so the re-framed record is still valid against the same
registered schema — and the three places a broken mask configuration dies: startup, the first record,
and every record.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. The default schema registry is Apicurio; every
`--registry apicurio` below can be replaced with `--registry confluent`.

## What you'll see

- Replacements coerced to the position's schema and the member re-encoded under the **same schema id** it
  arrived with — the masked record is schema-valid by construction, and the framing is untouched.
- A deep scan (`$..cvv`) selecting at any depth, and plain positions (`$.card.number`, `$.card.holder`);
  positions the masks don't select are never copied.
- Conformance composed **ahead** of the mask: a payload that does not conform never reaches it — ordering
  is composition, not a plugin guarantee.
- A tombstone passing through uninspected (the absent member is returned reference-identical, no mask runs).
- Where a broken mask dies, by detection time: **startup** (`withBase64` that doesn't decode), **first
  record** (a path that can never match the schema poisons the artifact), **every record** (a replacement
  that cannot coerce to the position's schema). A failing member is never forwarded half-masked.
- The legible signal in `kafka-console-consumer`'s mojibake: the long ASCII runs (`0000000000000000`,
  `***`) where the PAN and the holder were.

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired (a single virtual cluster, a
single manipulation INTO_CLUSTER, one `ApplyTo` on `recordValue`, one `Chain`). The plugin's configuration
contract is documented in the Proxy User reference (`AvroMask`) and the plugin's Javadoc — those are the
contract, not this walkthrough.

## Requirements

This demo owns no requirements; it demonstrates the Avro masking path, composed after conformance:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Masked positions are coerced to the position's schema; the member is re-encoded under the same schema id; untouched siblings are not copied | Parts 2–3; `proxy-config.yaml` |
| — | `..name` is a deep scan — every cvv, at any depth | Parts 2–3 (`$..cvv` in `proxy-config.yaml`) |
| — | Conformance composes ahead of masking; a non-conformant payload never reaches the mask | Part 4 |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Part 2; `--tombstone` |
| — | Detection-time split: startup binding (`withBase64`), first record (zero-candidate artifact poison), every record (uncoercible literal); a failing member is never forwarded half-masked | Parts 5a–5c (`proxy-config.bad-base64.yaml`, `proxy-config.zero-candidates.yaml`, `proxy-config.coercion-failure.yaml`) |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the schema registry, the
record bytes — the fixtures are hand-checked, and they carry the documented test PANs (`4111…`, `5500…`) and
dummy expiry dates only.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; the failure semantics (`respond` → `INVALID_RECORD`) are documented here and in the module README — not a deployment shape |
| Masking mistaken for encryption | Masking replaces values with a stand-in anyone can predict — it is **redaction, not confidentiality**; the masked bytes are still fully readable to anyone with broker access |
| This config's mask list mistaken for a complete redaction policy | The demo masks exactly three positions — a PAN in `notes` or `meta` is **not** masked; a real policy enumerates every copy of the secret. The demo shows mechanism, not policy |
| Fixtures carrying PAN-like values or card data | The 4111/5500 test PANs and the expiry dates are the documented dummy values; never put real PANs or card data in fixtures |
| A compromised client replaying unmasked data direct to the broker | **No mitigation** — out of scope by design: produce-side only (INTO_CLUSTER); the 9092 bypass is demonstrated in Part 3 |

**Not a boundary:** validation and masking happen on the produce path (INTO_CLUSTER); nothing here stops a
producer pointed at 9092 directly. **Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in
`demo/rig/pom.xml` to match the project's `kroxylicious.version` pin.

## Architecture and decisions

- **Payload scope inside `ApplyTo`, composed in a `Chain`:** `Deframe` (head — strips framing once, at the
  head) → `SchemaRegistryValidate` (conformance) → `AvroMask`. Anything that reads the value must run before
  the step that destroys it; the steps cannot enforce ordering, the `Chain` order does it here. The plugin
  itself cannot enforce it — the Proxy User's responsibility, stated in the reference's ordering rule.
- **Replacements are coerced to the position's schema, never to the wire.** A string stand-in coerces into a
  string position directly; union positions try declaration-order branches. A member whose paths select
  nothing is returned reference-identical — zero encode cost. A member with at least one matched position is
  re-encoded under the same schema id; the carried shell codec re-frames at the `ApplyTo` boundary.
- **`$..cvv` is Tier-0 grammar** — a deep scan, no regex, no expression language; it costs O(nodes) per
  record under the walk cap. Matched positions are mutated in place; untouched siblings are never copied;
  overlapping masks are last-write-wins.
- **Zero-candidate masks poison the artifact at the first record** (cached per `(schemaId, flavor)`), not at
  startup — schema-relative verdicts need the schema, which only exists at first use. Record-level absence of
  an optional position (a map key no datum carries, an explicit null) is normal and passes; poison fires only
  when *no* record under the schema could ever match. The sibling for the validation flavour of this failure
  is `demo/avro-domain-validate-exhaustiveness`.
- **The fixtures carry exactly one logical type, `date`** — `card.expiry`, an ISO-8601 `yyyy-MM-dd` string in
  the JSON fixtures, an epoch day on the wire. The rig's encoder/decoder handle it end to end (along with the
  other int/long/string-backed logical types); the bytes/fixed-backed ones (`decimal`, `withBase64` positions,
  `fixed`) are still out — those stories are exercised by the module's unit tests, not re-demoed. The fixtures
  otherwise stick to plain primitives, an enum, a nested record and a map.
- **`kafka-console-consumer` cannot decode Confluent-framed Avro** — the walkthrough shows the raw mojibake on
  purpose; the legible runs (`0000000000000000`, `***`, the still-visible `leave at the door` note) are the
  evidence.

## Using it — the walkthrough

Layout: `proxy-config.yaml` (the happy path) · `proxy-config.bad-base64.yaml` ·
`proxy-config.zero-candidates.yaml` · `proxy-config.coercion-failure.yaml` (the broken variants) ·
`schemas/payment.avsc` · `records/`.

### Part 0 — start the rig

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-mask/proxy-config.yaml
source demo/rig/work/registry.env   # exports $REGISTRY_URL
```

### Part 1 — meet the document set, and register the schema

| File | What it carries |
|---|---|
| `records/payment-valid.json` | Visa test PAN `4111111111111111`, CVV `123`, holder `Ada Lovelace`, `amount` `12050` (= 120.50 in minor units), card `expiry` `2029-12-31` (a `logicalType: date`, the last day of the expiry month), `notes` set |
| `records/payment-null-notes.json` | Mastercard test PAN `5500005555555559`, CVV `321`, holder `Grace Hopper`, `amount` `4200` (= 42.00), card `expiry` `2030-08-31`, `notes: null` — an explicit null is just data |

```shell
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-mask/schemas/payment.avsc)
echo "avro=$AVRO_ID"
```

Both documents, encoded once by hand to see the tool work:

```shell
demo/rig/record encode-avro --schema demo/avro-mask/schemas/payment.avsc \
  --value-json demo/avro-mask/records/payment-valid.json > /tmp/payment-valid.bin
demo/rig/record encode-avro --schema demo/avro-mask/schemas/payment.avsc \
  --value-json demo/avro-mask/records/payment-null-notes.json > /tmp/payment-null-notes.bin
```

### Part 2 — produce through the proxy, and one record straight to the broker

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-1 \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-2 \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-null-notes.bin
# the very same record, straight to the broker — the proxy never sees it:
demo/rig/record send --bootstrap localhost:9092 --topic orders --key pay-direct \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
# a tombstone — the absent member passes uninspected, no mask runs:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-tomb --tombstone
```

Each prints `ACCEPTED partition=0 offset=…` (your offsets will differ).

### Part 3 — consume and compare

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

The bytes are Confluent-framed Avro, so they print as mojibake — expected. The legible runs are the proof:

| Key | What you'll see |
|---|---|
| `pay-direct` | `4111111111111111` and `Ada Lovelace` inline in the mojibake — unmasked; the broker was never told |
| `pay-masked-1` | `0000000000000000` and `***` where the PAN and holder were; `leave at the door`, `region`/`LHR` still legible; `id`, `amount`, loyalty tier and `meta` unchanged |
| `pay-masked-2` | `0000000000000000` and `***`; the `notes` slot is Avro null — nothing legible there |
| `pay-tomb` | the key with a null value |

The CVV stand-in is three zero bytes and easy to lose in the noise — judge the PAN and holder runs, and the
fact that nothing outside the selected positions changed.

### Part 4 — ordering: conformance before masking

Send bytes that are not conformant Avro under the registered id — the mask never sees the record, and the
failure is a conformance fault, not a masking fault:

```shell
# The JSON document itself, framed with the AVRO id — decodes nowhere:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-raw \
  --schema-id "$AVRO_ID" --value-file demo/avro-mask/records/payment-valid.json
```

`REJECTED InvalidRecordException: …`. The exception type is not visible to the Java client; it rides the wire
in `recordErrors` and in the proxy log:

```shell
grep -E 'Manipulation failed' demo/rig/work/proxy.log | tail -3
```

The caused-by chain names `SchemaConformanceException`, not a mask failure — the mask never ran. Swap the
`SchemaRegistryValidate` and `AvroMask` steps in `proxy-config.yaml` and the checks would read stand-ins
instead of values; the reference's ordering rule exists for exactly this reason.

### Part 5 — where a broken mask configuration dies

Detection time is part of the plugin's contract. One config per failure class:

**5a. Startup — `withBase64` that does not decode** (`proxy-config.bad-base64.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-mask/proxy-config.bad-base64.yaml
```

The proxy exits during startup; `up.sh` reports it and points at `demo/rig/work/proxy.log`, which names
`masks[0]` and the base64 decode failure. Nothing binds the port — binding-time misconfiguration is caught
before any record can flow. (Base64 is decoded at configuration time because decoding it later would just
move the same failure into the produce path.)

**5b. First record — a path that can never match the schema poisons the artifact**
(`proxy-config.zero-candidates.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-mask/proxy-config.zero-candidates.yaml
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-mask/schemas/payment.avsc)   # same id back
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-poison \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-poison-2 \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
```

Both `REJECTED InvalidRecordException: …`. The first failure names `masks[0]` (path `$.card.pan`), the schema
id, and `the artifact is poisoned` — at the first record, not at startup, because the verdict is
schema-relative and the schema only exists at first use. The second fails **identically** — the verdict is
cached per `(schemaId, flavor)`; restarting the proxy alone does not save you while the config is broken. A
genuinely different schema is a different artifact and is unaffected. Fix the path and bring the main config
back up:

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-mask/proxy-config.yaml
```

**5c. Every record — a replacement that cannot coerce to the position's schema**
(`proxy-config.coercion-failure.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-mask/proxy-config.coercion-failure.yaml
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-mask/schemas/payment.avsc)   # same id
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-coerce \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
```

`REJECTED InvalidRecordException: …`; the log names `masks[3]`, locator `/amount`, and
`cannot be coerced to long` — the configured path, the locator and the expected type, never a value.
Entries 0–2 (PAN, cvv, holder) matched and the tree was mutated in memory — and the member still never
reached the broker: any failure aborts the member, so no record leaves half-masked. (Bring the main config
back up with `up.sh --config demo/avro-mask/proxy-config.yaml` when you're done.)

**The split in one line:** startup = binding mistakes (bad path grammar, bad base64, missing `masks`, both or
neither replacement); first record = schema-relative verdicts (zero-candidate poison); every record =
position/value mismatch (coercion). `demo/proxy-misconfiguration` covers the startup half in depth.

### Part 6 — off-script

- Change the stand-ins in `proxy-config.yaml` and re-run Part 2: `$..cvv` → `with: "XXX"`. (`withBase64`
  binds only to `bytes`/`fixed` positions — this schema has none, so setting it on `$.card.number` compiles
  but fails every record with a coercion error at the position; the bytes/fixed stories are covered by
  `manipulation-avro-mask`'s unit tests.)
- Replace a whole subtree: swap the two card-field masks for
  `- { path: $.card, with: { number: "0000000000000000", cvv: "000", holder: "***", expiry: 21914 } }` —
  recursively coerced (`21914` is the epoch day for 2029-12-31 — an int on the wire, even with the
  `logicalType: date`).
- Replace a nullable position with Avro null: add `- { path: $.notes, with: null }` — the explicit null
  coerces into the null branch of the union.
- Mask an enum: add `- { path: $.loyaltyTier, with: BRONZE }` — the symbol must exist in the enum.
- A no-op mask: add `- { path: $.meta['absent-key'], with: "***" }` — matches nothing in any record, is never
  an error (a map key is always a candidate, so no poison), records pass untouched.
- Flip `when: { direction: INTO_CLUSTER }` to `OUT_OF_CLUSTER` — the mask now redacts on the way *out* of the
  proxy (consumers behind the proxy see the stand-ins; producers see the real PANs).
- Produce straight to `localhost:9092` — the broker never hears of the masks. That is the system behaving as
  built, not a flaw.
- Compose validation ahead of masking with a business rule that reads the PAN
  (`^[0-9]{12,19}$`, cf. `demo/avro-domain-validate`) — it passes before the mask runs, and would fail on the
  stand-in if the order were swapped.

## See also

- [Proxy User reference](../../docs/proxy-user-reference.adoc) — the `AvroMask` entry, the coercion table and
  the ordering rule (conformance → domain validation → masking)
- `manipulation-avro-mask` — the plugin this scenario exercises; its README carries the threat model and the
  zero-candidate poison policy in full
- `manipulation-avro-path` — the walk and the schema-enumeration mode the poison policy consumes
- `demo/schema-registry-validate` — the conformance step this scenario composes ahead of the mask
- `demo/avro-domain-validate` — the validate-then-destroy pairing, with domain checks in the same `Chain`
- `demo/avro-domain-validate-exhaustiveness` — artifact poisoning taught on the validation side
- `demo/json-remove-properties` — the JSON sibling (unframed; JSONPath redaction)
- `demo/proxy-misconfiguration` — the startup-detection half of this demo's Part 5 in depth
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
