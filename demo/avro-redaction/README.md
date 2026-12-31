# demo/avro-redaction

Guided, interactive walkthrough: the payload-scope `AvroRedaction` step redacting framed Avro payment records on
the fetch path, for one designated consumer subject (`analytics`). The topic holds **pristine** payment
records; redaction is on the way out. `fraud-investigator` sees everything. The three places a broken mask
dies — startup, first record, every record — surface as fetch-partition failures.

Run from the repository root. Needs: podman, curl, jq, JDK 21+, Maven (`mvn install -DskipTests` once); default registry Apicurio (`--registry apicurio` → `--registry confluent` to swap).

## What you'll see

- Redaction **per consumer subject**: `User(analytics)` matched by `clientSubject` gets the masked view;
  any other authenticated subject pristine; anonymous clients cannot traverse this path at all.
  `pay-direct` — produced bypassing the proxy — is masked identically.
- Replacements coerced to the position's schema; member re-encoded under the **same schema id** —
  schema-valid by construction, framing untouched.
- Deep scan (`$..cvv`), plain positions (`$.card.number`, `$.card.holder`), a logical-date int
  (`$.card.expiry` → `1970-01-01`); the unselected showcase is carried by `id`, `amount`, `loyaltyTier`,
  `notes`, `meta` alone.
- `record consume` prints pretty JSON (ISO dates), not mojibake.
- A tombstone passes through uninspected — absent member returned reference-identical, no mask runs.
- Where a broken mask dies: **startup** (bad `withBase64`), **first record** (schema-relative poison),
  **every record** (uncoercible literal), **non-conformant bytes** (head fails closed). A failing member
  never crosses; the failed partition is rewritten wholesale (`records=null` + `INVALID_RECORD`).

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired (one virtual cluster,
fetch-path direction, one `clientSubject` criterion, `SaslInspection` ahead of `RecordManipulation`).
The plugin's configuration contract is the Proxy User reference and the plugin's Javadoc.

## Requirements

This demo owns no requirements; it demonstrates the Avro redaction path on the fetch path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Masked positions coerced; member re-encoded under the same schema id; `clientSubject` positively matches — `analytics` masked, `fraud-investigator` pristine | Parts 2–3; `proxy-config.yaml` |
| — | `$..cvv` deep scan; `date` rides the wire as an epoch day, prints ISO both directions | Parts 1–3 |
| — | Mask literals are wire-typed, not calendar-typed — an integer literal coerces into the `logicalType: date` int position (`with: 0` → epoch day 0); ISO strings never coerce into int positions | Parts 2–3; `proxy-config.yaml`; `RedactionCoercionTest#integerCoercesToStampAndDayLogicalTypes`, `#stringAndBooleanNeverCoerceToInt` |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Parts 2–3; `--tombstone` |
| — | Detection-time split, fetch path: startup (`withBase64`), first record (poison), every record (coercion), non-conformant bytes (head fails closed); failed partition rewritten `records=null` + `INVALID_RECORD` | Parts 4a–4d |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User, the proxy
runtime, and every plugin on its classpath. **Untrusted:** the broker, the registry, the record bytes —
the fixtures are hand-checked; they carry the documented test PANs (`4111…`, `5500…`) and dummy expiry
dates only.

| Threat | Mitigation |
|---|---|
| Local ports (9092/9093/9094/8080/8081/9199), unauthenticated or dummy-credential reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Demo SCRAM-SHA-512 dummy credentials committed to the repo and embedded on the command line (shell history) | **No mitigation** by design — dummy, worthless elsewhere, must never be reused; rotating means editing `demo/rig/lib.sh` and recreating the broker |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; failure semantics (partition rewritten `records=null` + `INVALID_RECORD`) documented here and in the module README — not a deployment shape |
| Masking mistaken for encryption | Masking is **redaction, not confidentiality** — stand-ins are predictable; masked bytes are fully readable to anyone with broker access |
| This config's mask list mistaken for a complete redaction policy | Four positions only — a PAN in `notes` or `meta` is **not** masked; a real policy enumerates every copy |
| Overclaiming deny-by-default redaction | `clientSubject` matches **positively only** (`withName`) — there is no negation. Unmatched or absent principals see raw data; that is inherent to positive matching, not a bug, and not deny-by-default. A deny-list is a filter feature, not a demo tweak |
| A client bypassing the proxy on the fetch path (`:9092` direct) | **By design** — direct access is unauthenticated and pristine; redaction exists at the proxy boundary only, and it does not defeat the mask for proxied consumers: `analytics`' fetch is masked however the record was produced |

**Not a boundary:** the proxy fronts the `SASL_PLAINTEXT` listener — anonymous reads exist only as direct,
pristine `:9092` access; this pins `kroxylicious-runtime` **0.25.1** to the project's `kroxylicious.version` pin.

## Architecture and decisions

- **The fetch path, per consumer.** Produce stores pristine records; redaction happens at the proxy on the
  way out. Identity comes from `SaslInspection` (ahead of `RecordManipulation`): SASL *passthrough
  inspection* — the broker remains the authenticator; the proxy holds no credentials — yielding
  `User(<sasl authorized id>)`; the gateway's filter chain order does the ordering.
- **Payload scope inside `ApplyTo`, composed in a `Chain`:** `SchemaResolution` (head) → `ReadAvro` → `AvroRedaction`. ReadAvro fails a
  non-conformant payload at the head (`SchemaConformanceException`, permanent); the conformance-then-destroy
  ordering lesson lives on in `demo/avro-domain-validation` (*See also*).
- **Replacements coerced to the position's schema, never to the wire** (a string stand-in coerces into a
  string position directly; union positions try declaration order). Unmatched members return
  reference-identical; matched ones re-encode under the same schema id. `$..cvv` is Tier-0 grammar — a deep
  scan, no regex; O(nodes) per record under the walk cap.
- **`respond` on the fetch path** rewrites each failed partition in place — `records=null` +
  `INVALID_RECORD`; sibling partitions deliver (here: one, so the batch fails wholesale). The consumer sees
  the partition error (Part 4); no half-masked member, no partial batch.
- **Zero-candidate masks poison the artifact at the first record** (cached per `(schemaId, flavor)`), not at
  startup — the validation flavour lives in `demo/avro-domain-validation-exhaustiveness`.
- **The fixtures carry exactly one logical type, `date`** — `card.expiry`; epoch day on the wire, ISO in JSON.
  The bytes/fixed-backed logical types (`decimal`, `withBase64`, `fixed`) are out — the unit tests exercise them.
- **`record consume` decodes for real** — frame stripped, schema fetched by id, ISO dates and Base64 bytes;
  undecodable members print a labelled hex/ASCII fallback; a partition-level fetch error (KIP-467) prints a
  `FAILED` line naming the offset. Fetch-path cost, noted honestly: each poll decodes every member exactly
  once per consumer (at `ReadAvro`); the redaction step itself never re-decodes — the price of
  redaction-on-read; the proxy boundary is the enforcement point.

## Using it — the walkthrough

Layout: `proxy-config.yaml` (happy path) · `proxy-config.bad-base64.yaml` · `proxy-config.zero-candidates.yaml` · `proxy-config.coercion-failure.yaml` (broken variants) · `schemas/payment.avsc` · `records/`.

```shell
# dummy SCRAM credentials, committed to the repo by design:
FRAUD='org.apache.kafka.common.security.scram.ScramLoginModule required username="fraud-investigator" password="fraud-investigator";'
ANA='org.apache.kafka.common.security.scram.ScramLoginModule required username="analytics" password="analytics";'
```

### Part 0 — start the rig

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-redaction/proxy-config.yaml
source demo/rig/work/registry.env   # exports $REGISTRY_URL
```

### Part 1 — meet the document set, and register the schema

| File | What it carries |
|---|---|
| `records/payment-valid.json` | Visa test PAN `4111111111111111`, CVV `123`, holder `Ada Lovelace`, `amount` `12050` (= 120.50 minor units), card `expiry` `2029-12-31` (`logicalType: date`, last day of the month), `notes` set |
| `records/payment-null-notes.json` | Mastercard test PAN `5500005555555559`, CVV `321`, holder `Grace Hopper`, `amount` `4200` (= 42.00), card `expiry` `2030-08-31`, `notes: null` — an explicit null is just data |

```shell
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-redaction/schemas/payment.avsc)
echo "avro=$AVRO_ID"
```

```shell
# encode both by hand to see the tool work:
demo/rig/record encode-avro --schema demo/avro-redaction/schemas/payment.avsc \
  --value-json demo/avro-redaction/records/payment-valid.json > /tmp/payment-valid.bin
demo/rig/record encode-avro --schema demo/avro-redaction/schemas/payment.avsc \
  --value-json demo/avro-redaction/records/payment-null-notes.json > /tmp/payment-null-notes.bin
```

### Part 2 — produce pristine records, and one straight to the broker

The producing identity plays no part in this scenario (any SCRAM user works — we use `fraud-investigator`):

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-1 \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-2 \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-null-notes.bin
# the very same record, straight to the broker — the proxy never sees it:
demo/rig/record send --bootstrap localhost:9092 --topic orders --key pay-direct \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
# a tombstone — the absent member passes uninspected, no mask runs:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-tomb --tombstone \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD"
```

Each prints `ACCEPTED partition=0 offset=…` (your offsets will differ). The bytes in the topic are **pristine** — redaction happens on the way out.

### Part 3 — consume and compare (the centrepiece)

```shell
# two views of the same topic, one command apart:
# the redacted view — the designated consumer subject:
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$ANA"
# the pristine view — the investigator:
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD"
# the direct path — no proxy, no SASL (the broker's :9092 PLAINTEXT listener):
demo/rig/record consume --bootstrap localhost:9092 --registry-url "$REGISTRY_URL" --topic orders
```

`consume` prints a header line (partition, offset, key) then pretty-printed JSON — ISO dates, real strings.
The first record, as `analytics`, carries `"number" : "0000000000000000"`, `"cvv" : "000"`,
`"holder" : "***"`, the pristine `id`, `amount` (`12050`), `loyaltyTier` (`GOLD`), `notes` and `meta`, and
`"expiry" : "1970-01-01"` — the mask writes epoch day 0 — and nothing outside the selected positions changed.

> **The date stand-in is an int on the wire.** The mask knows wire types, not calendars: dates on the wire
> are ints, so the YAML literal is `with: 0` — epoch day 0 — and the position's
> `logicalType: date`, not the YAML literal, is what supplies the stand-in's meaning. ISO strings never
> coerce into `int` positions (`RedactionCoercionTest#stringAndBooleanNeverCoerceToInt`); integer literals do
> (`RedactionCoercionTest#integerCoercesToStampAndDayLogicalTypes`). The re-encoded record stays schema-valid
> under the same schema id with the stand-in in place, and `record consume` renders it `1970-01-01` —
> legible redaction, never a plausible expiry.

| Key | `analytics` | `fraud-investigator` | direct `:9092` |
|---|---|---|---|
| `pay-masked-1` | PAN/CVV/holder/expiry redacted; `id`, `amount`, `loyaltyTier`, `notes`, `meta` unchanged; same schema id | pristine (`4111…`, `Ada Lovelace`, `123`, `2029-12-31`) | pristine |
| `pay-masked-2` | same shape with `expiry` `1970-01-01`; `notes` null | pristine (`5500…`, `Grace Hopper`, `321`, `2030-08-31`) | pristine |
| `pay-direct` | **redacted identically** — never went through the proxy on the way in; it is in the path on the way out | pristine | pristine |
| `pay-tomb` | `tombstone (null value)` | `tombstone (null value)` | `tombstone (null value)` |

The schema id is the registered one in every case — had the mask re-framed under another id, `consume` would
fail to resolve it and print `UNDECODABLE`; it doesn't: same schema id, as the plugin's contract promises.
The `pay-direct` view is the headline — bypassing the proxy on the produce side defeats nothing. The
anonymous leg is the honest caveat: no anonymous client traverses the proxy; anonymous bytes go direct,
pristine by construction.

### Part 4 — where a broken configuration dies (fetch path)

Detection time is part of the plugin's contract — and on the fetch path the blast radius is the batch's
partition: a failing member fails it wholesale, `respond` rewrites it to `records=null` with `INVALID_RECORD`,
and `consume` prints `FAILED` naming the offset (treat the message, not the class). Only the matched
subject runs the chain, so only its fetch fails — `fraud-investigator` keeps reading throughout.
Part 4d is deliberately last: it bricks the partition for the matched subject.

**4a. Startup — `withBase64` that does not decode** (`proxy-config.bad-base64.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-redaction/proxy-config.bad-base64.yaml
```

The proxy exits during startup; `up.sh` reports it and points at `demo/rig/work/proxy.log`, naming
`masks[0]` and the base64 failure. Nothing binds the port. Direction plays no part at startup; the same
failure would die the same way INTO_CLUSTER. Bring the main config back up with
`up.sh --config demo/avro-redaction/proxy-config.yaml`.

**4b. First record — a path that can never match the schema poisons the artifact** (`proxy-config.zero-candidates.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-redaction/proxy-config.zero-candidates.yaml
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-redaction/schemas/payment.avsc)   # same id back
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-poison \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$ANA"
```

The send is `ACCEPTED` — the produce path is untouched. The consume fails: `FAILED IllegalStateException:
Unexpected error code 87 while fetching at offset 0 …` — nothing crosses (the partition fails wholesale). The
first failure names `masks[0]` (path `$.card.pan`), the schema id, and `the artifact is poisoned`. Cached
per `(schemaId, flavor)`: restarting the proxy alone does not save you while the config is broken (it
re-poisons at first use); a different schema is a different artifact, unaffected. Fix the path and bring the
main config back up with `up.sh --config demo/avro-redaction/proxy-config.yaml`.

**4c. Every record — a replacement that cannot coerce to the position's schema** (`proxy-config.coercion-failure.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-redaction/proxy-config.coercion-failure.yaml
AVRO_ID=$(demo/rig/register-schema.sh payments-avro-value AVRO demo/avro-redaction/schemas/payment.avsc)   # same id
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-coerce \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$AVRO_ID" --value-file /tmp/payment-valid.bin
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$ANA"
```

`FAILED`, as in 4b — the log names the mask's path `$.amount`, locator `/amount`, and `cannot be coerced
to long` (the failing entry is `masks[3]` in the config): the configured path, the locator and the expected
type, never a value. Entries 0–2 (PAN, cvv, holder) matched
and the tree was mutated in memory; `masks[4]` (the expiry stand-in, the same well-formed shape as the main
config) sits behind the failing entry and is never reached. No record crossed; the partition is rewritten
wholesale. No member ever crosses half-masked. (Bring the main config back up with `up.sh --config demo/avro-redaction/proxy-config.yaml`.)

**4d. Non-conformant bytes — the head fails closed, and the mask never runs** (the main config; this is deliberately last)

```shell
demo/rig/up.sh --registry apicurio --config demo/avro-redaction/proxy-config.yaml
# the JSON document itself, framed with the AVRO id — decodes nowhere:
demo/rig/record send --bootstrap localhost:9092 --topic orders --key ord-raw \
  --schema-id "$AVRO_ID" --value-file demo/avro-redaction/records/payment-valid.json
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$ANA"
```

The proxy does not police writes — the raw bytes are in the topic. The fetch fails at the resolving head:
`SchemaConformanceException`, a conformance fault, **not a mask failure** — the mask never ran. For the
matched subject this record bricks the partition for every later consume of `orders` — fail-closed at
partition granularity, the fetch-path twin of the produce-side KIP-467 short-circuit (see *Error handling*
in the [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc)). Unmatched subjects are not touched:
`fraud-investigator` never runs the chain and keeps reading. The way past it here is `demo/rig/down.sh`,
or `--fresh`. Part 4d is deliberately last.

**The split in one line:** startup = binding mistakes; first record = schema-relative verdicts; every record =
position/value mismatch (coercion); non-conformant bytes = the head fails closed.
`demo/proxy-misconfiguration` covers the startup half in depth.

### Part 5 — off-script

- Change the stand-ins in `proxy-config.yaml` and re-run Part 3: `$..cvv` → `with: "XXX"`. (`withBase64`
  binds only to `bytes`/`fixed` positions — this schema has none; those stories live in the unit tests.)
- Replace a whole subtree: swap the `$.card` masks for
  `- { path: $.card, with: { number: "0000000000000000", cvv: "000", holder: "***", expiry: 0 } }` —
  recursively coerced, the same epoch-day-0 stand-in as `masks[3]` in `proxy-config.yaml`.
- Replace a nullable position with Avro null: add `- { path: $.notes, with: null }` — the explicit null
  coerces into the null branch of the union.
- Mask an enum: add `- { path: $.loyaltyTier, with: BRONZE }` — the symbol must exist in the enum.
- A no-op mask: add `- { path: $.meta['absent-key'], with: "***" }` — matches nothing in any record, is never
  an error (a map key is always a candidate, so no poison), records pass untouched.
- Widen the subject criterion: `withNameMatching: "analyt.*"` — or drop `clientSubject` entirely to redact
  for every authenticated consumer. (You cannot negate it — there is no deny-list; see the threat model.)
- Produce straight to `localhost:9092` — the broker never hears of the mask, and `analytics`' fetch is
  masked anyway (Part 2's `pay-direct`).
- Compose validation ahead of masking with a business rule that reads the PAN
  (`^[0-9]{12,19}$`, cf. `demo/avro-domain-validation`) — it runs before the mask destroys the PAN.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the `AvroRedaction` entry, the coercion table,
  the ordering rule and the fetch-path failure semantics
- `manipulation-format-avro-generic` — the plugin; its README carries the threat model and the zero-candidate poison
  policy in full; its `.path` package (`AvroPathBinding`, `AvroSchemaEnumeration`) is the walk and the enumeration the poison policy consumes
- `demo/avro-domain-validation` — the conformance-then-destroy ordering lesson; `demo/avro-domain-validation-exhaustiveness` is the artifact poisoning, validation side
- `demo/json-redaction` — the JSON sibling: same walkthrough shape, verbatim splice instead of coercion, the warning tier instead of artifact poisoning
- `demo/json-property-deletion` — the JSON removal sibling (unframed; JSONPath)
- `demo/proxy-misconfiguration` — the startup-detection half of Part 4 in depth
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
