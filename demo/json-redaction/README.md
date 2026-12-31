# demo/json-redaction

Guided, interactive walkthrough: the payload-scope `JsonRedaction` step redacting framed JSON payment records on the fetch path, for one designated consumer subject (`analytics`) — the JSON sibling of `demo/avro-redaction`. The topic holds **pristine** payment records; redaction is on the way out. `fraud-investigator` sees everything. A second config, `proxy-config.schemaless.yaml`, is the schemaless head-of-pipeline shape (produce-side, no registry anywhere). And the two places a broken mask dies — startup, and the first record — surface as a startup failure and a warning, never as poisoning.

Run from the repository root. Needs: podman, curl, jq, JDK 21+, Maven (`mvn install -DskipTests` once); default registry Apicurio (`--registry apicurio` → `--registry confluent` to swap).

## What you'll see

- Redaction **per consumer subject**: `User(analytics)` matched by `clientSubject` gets the masked view;
  any other authenticated subject pristine; anonymous clients cannot traverse this path at all.
  `pay-direct` — produced bypassing the proxy — is masked identically.
- Framed JSON behind the registry: `SchemaResolution` (head) → `ReadJson` → `JsonRedaction`; member re-encoded under the **same schema id**; framing untouched.
- Replacements spliced **verbatim** — any JSON value: a string, a number, `true`, a whole subtree (`with: { … }`), or an explicit JSON null (`with: null`). There is **no coercion** — JSON has no position typing, so there is nothing to coerce against. No `withBase64`, no `encoding`, no `treeType`.
- `$..cvv` deep scan; plain positions (`$.card.number`, `$.card.holder`); a whole-subtree stand-in available (see Part 6); the unselected showcase is carried by `id`, `amount`, `loyaltyTier`, `notes`, `meta` alone.
- `record consume` prints pretty JSON.
- A tombstone passes through uninspected — absent member returned reference-identical, no mask runs.
- The schemaless shape (Part 4): `ReadJson` at the head, produce-side, no registry — masked JSON lands in the topic; `kafka-console-consumer` shows what landed.
- Where a broken mask dies: **startup** (an uncompilable path) and **the first record — as one WARN** (a dead path under a closed schema; the affected position flows unmasked, never an error, never poisoning). Contrast `demo/avro-redaction`, where the analogous first-record verdict poisons the artifact. JSON Schema is an open world, so the dead-mask analysis is best-effort and over-approximates to *candidate* everywhere it cannot decide; what it can decide logs a warning and nothing else.

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired (one virtual cluster, one manipulation, `SaslInspection` ahead of `RecordManipulation` in the framed config). The plugin's configuration contract is the Proxy User reference and the plugin's Javadoc.

## Requirements

This demo owns no requirements; it demonstrates the JSON redaction path on the fetch path (and, in the schemaless config, on the produce path):

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Masked positions spliced verbatim; member re-encoded under the same schema id; `clientSubject` positively matches — `analytics` masked, `fraud-investigator` pristine | Parts 2–3; `proxy-config.yaml` |
| — | `$..cvv` deep scan; the unselected showcase untouched byte for byte | Parts 1–3 |
| — | Framed JSON: the framing id is unchanged by masking; the Confluent frame on the wire is the one produced | Part 3; `proxy-config.yaml` |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Parts 2–3; `--tombstone` |
| — | The schemaless head-of-pipeline shape: `ReadJson` at the head, no registry, produce-side | Part 4; `proxy-config.schemaless.yaml` |
| — | Detection-time split — startup (`proxy-config.bad-path.yaml`, dies naming `masks[0]`) vs the first record (`proxy-config.dead-mask.yaml`, one WARN naming the entry and the schema id, records flow); the Avro contrast is artifact poisoning, absent here | Parts 5a–5b |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User, the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the registry, the record bytes — the fixtures are hand-checked; they carry the documented test PANs (`4111…`, `5500…`) and dummy expiry dates only.

| Threat | Mitigation |
|---|---|
| Local ports (9092/9093/9094/8080/8081/9199), unauthenticated or dummy-credential reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Demo SCRAM-SHA-512 dummy credentials committed to the repo and embedded on the command line (shell history) | **No mitigation** by design — dummy, worthless elsewhere, must never be reused; rotating means editing `demo/rig/lib.sh` and recreating the broker |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; failure semantics (partition rewritten `records=null` + `INVALID_RECORD`) documented here and in the module README — not a deployment shape |
| Masking mistaken for encryption | Masking is **redaction, not confidentiality** — stand-ins are predictable; masked bytes are fully readable to anyone with broker access |
| This config's mask list mistaken for a complete redaction policy | Four positions only — a PAN in `notes` or `meta` is **not** masked; a real policy enumerates every copy |
| Overclaiming deny-by-default redaction | `clientSubject` matches **positively only** (`withName`) — there is no negation. Unmatched or absent principals see raw data; that is inherent to positive matching, not a bug, and not deny-by-default. A deny-list is a filter feature, not a demo tweak |
| A client bypassing the proxy on the fetch path (`:9092` direct) | **By design** — direct access is unauthenticated and pristine; redaction exists at the proxy boundary only, and it does not defeat the mask for proxied consumers: `analytics`' fetch is masked however the record was produced |
| A hostile or broken schema document served by the registry | The schema feeds only the best-effort dead-mask analysis — analysis bounded (expansion budget, depth caps), its failures swallowed to debug, never an error, never poisoning — and the mask itself never consults it; conformance is a separate step's job and is not composed by this demo's minimal chain |
| A broken mask passing silently | A dead mask is **not** silent — one WARN names the entry and the schema id; what it is not is a failure. The records flow; the WARN is the alarm. Pick it up from `proxy.log` (Part 5b) |

**Not a boundary:** the proxy fronts the `SASL_PLAINTEXT` listener — anonymous reads exist only as direct, pristine `:9092` access; this pins `kroxylicious-runtime` **0.25.1** to the project's `kroxylicious.version` pin.

## Architecture and decisions

- **The fetch path, per consumer.** Produce stores pristine records; redaction happens at the proxy on the way out. Identity comes from `SaslInspection` (ahead of `RecordManipulation`): SASL *passthrough inspection* — the broker remains the authenticator; the proxy holds no credentials — yielding `User(<sasl authorized id>)`; the gateway's filter chain order does the ordering.
- **Payload scope inside `ApplyTo`, composed in a `Chain`:** `SchemaResolution` (head) → `ReadJson` → `JsonRedaction`. ReadJson fails a non-conformant payload at the read step (`SchemaConformanceException`, permanent); the conformance-then-destroy lesson lives on in `demo/json-domain-validation` (*See also*).
- **Verbatim splice, no coercion — the designed asymmetry with `demo/avro-redaction`.** The `with` literal (bound as a JSON value) is spliced into every selected position exactly as configured, any JSON value including `null`. JSON has no position typing, so there is nothing to coerce against and masks cannot fail on content. The Avro demo coerces against the position's schema and can fail every record on an uncoercible literal; this demo cannot, and its broken-config Parts differ accordingly (5a startup, 5b the warning tier).
- **In-place mutation.** Matched slots are mutated on the read step's fresh, member-owned tree; unselected positions are never copied. A member no path selects is returned reference-identical. Deliberately not the `JsonPropertyDeletion`/`JsonPatchApplication` copy rule — a mask, not a patch; documented in the plugin's Javadoc and the module README.
- **Re-tag, never retarget.** A matched member is re-tagged with a shell equivalent to the carried one (a framed member's own framing shell — same family, same schema id — or the shared bare `JsonCodec` for an unframed member); the framing id is unchanged and the boundary re-encodes once.
- **The dead-mask warning is the JSON instance of the Avro poison, with deliberately opposite semantics** (`proxy-config.dead-mask.yaml`, Part 5b). Avro decides "zero candidates" and poisons the artifact permanently (closed world, schema is load-bearing). JSON cannot decide in general — open objects, remote `$ref`s, `not` — so the analysis over-approximates to *candidate* everywhere it cannot decide, and logs one WARN per schema id when it can decide against. Never an error, never poisoning, never per-record.
- **The schemaless shape is produce-side here** (`proxy-config.schemaless.yaml`): `ReadJson` at the head, no registry, `INTO_CLUSTER`, consumed with `kafka-console-consumer`. Flipping it to the fetch path is the one-line `when:` edit named in the config's comments (consumer-side then wants SASL to authenticate subjects against).
- **`record consume` decodes framed JSON.** The rig tool was extended for this scenario: when the registry reports `schemaType: JSON` for the id, `consume` pretty-prints the member as JSON instead of decoding it as Avro (a payload that is not JSON prints the labelled hex/ASCII fallback and does not stop the run). Avro members decode as before; `decode-avro` still decodes AVRO only. See `demo/rig/README.md`.
- **A tombstone passes through uninspected** — the absent member is returned reference-identical before any walk runs.
- **Fixtures carry exactly one stand-in story per position.** `expiry` is a string (`"2029-12-31"`) because JSON has no date type; the stand-in `"1970-01-01"` is just a string. There is no logical-type rendering to watch — that is the JSON difference, not a missing feature.

## Using it — the walkthrough

Layout: `proxy-config.yaml` (fetch path, framed — happy path) · `proxy-config.schemaless.yaml` (produce-side, unframed — Part 4) · `proxy-config.bad-path.yaml` · `proxy-config.dead-mask.yaml` (broken variants — Part 5) · `schemas/payment.schema.json` · `records/`.

```shell
# dummy SCRAM credentials, committed to the repo by design:
FRAUD='org.apache.kafka.common.security.scram.ScramLoginModule required username="fraud-investigator" password="fraud-investigator";'
ANA='org.apache.kafka.common.security.scram.ScramLoginModule required username="analytics" password="analytics";'
```

### Part 0 — start the rig

```shell
demo/rig/up.sh --registry apicurio --config demo/json-redaction/proxy-config.yaml
source demo/rig/work/registry.env   # exports $REGISTRY_URL
```

### Part 1 — meet the documents, and register the schema

| File | What it carries |
|---|---|
| `records/payment-valid.json` | Visa test PAN `4111111111111111`, CVV `123`, holder `Ada Lovelace`, `amount` `12050` (= 120.50 minor units), `expiry` `2029-12-31`, `notes` set |
| `records/payment-null-notes.json` | Mastercard test PAN `5500005555555559`, CVV `321`, holder `Grace Hopper`, `amount` `4200` (= 42.00), `expiry` `2030-08-31`, `notes: null` — an explicit null is just data |

```shell
JSON_ID=$(demo/rig/register-schema.sh payments-json-value JSON demo/json-redaction/schemas/payment.schema.json)
echo "json=$JSON_ID"
```

### Part 2 — produce pristine records, and one straight to the broker

The producing identity plays no part in this scenario (any SCRAM user works — we use `fraud-investigator`):

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-1 \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$JSON_ID" --value-file demo/json-redaction/records/payment-valid.json
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-masked-2 \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$JSON_ID" --value-file demo/json-redaction/records/payment-null-notes.json
# the very same record, straight to the broker — the proxy never sees it:
demo/rig/record send --bootstrap localhost:9092 --topic orders --key pay-direct \
  --schema-id "$JSON_ID" --value-file demo/json-redaction/records/payment-valid.json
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

`consume` prints a header line (partition, offset, key) then pretty-printed JSON — the framed JSON member, parsed and re-printed (not validated — conformance is not this tool's or this plugin's job here). The first record, as `analytics`, carries `"number" : "0000000000000000"`, `"cvv" : "000"`,
`"holder" : "***"`, `"expiry" : "1970-01-01"`, and the pristine `id`, `amount` (`12050`), `loyaltyTier` (`GOLD`), `notes` and `meta` — and nothing outside the selected positions changed.

| Key | `analytics` | `fraud-investigator` | direct `:9092` |
|---|---|---|---|
| `pay-masked-1` | PAN/CVV/holder/expiry redacted; `id`, `amount`, `loyaltyTier`, `notes`, `meta` unchanged; same schema id | pristine (`4111…`, `Ada Lovelace`, `123`, `2029-12-31`) | pristine |
| `pay-masked-2` | same shape; `notes` null | pristine (`5500…`, `Grace Hopper`, `321`, `2030-08-31`) | pristine |
| `pay-direct` | **redacted identically** — never went through the proxy on the way in; it is in the path on the way out | pristine | pristine |
| `pay-tomb` | `tombstone (null value)` | `tombstone (null value)` | `tombstone (null value)` |

The schema id is the registered one in every case — had the mask re-framed under another id, `consume` would fail to resolve it and print `UNDECODABLE`; it doesn't: same schema id, as the plugin's contract promises. The `pay-direct` view is the headline — bypassing the proxy on the produce side defeats nothing. The anonymous leg is the honest caveat: no anonymous client traverses the proxy; anonymous bytes go direct, pristine by construction.

### Part 4 — the schemaless shape (produce-side, no registry)

`proxy-config.schemaless.yaml` is the same masks on an unframed pipeline: `ReadJson` at the head, `JsonRedaction` behind it, no registry anywhere. Produce **through** the proxy — the masks run on the way in:

```shell
demo/rig/down.sh   # if the framed run is up
demo/rig/up.sh --config demo/json-redaction/proxy-config.schemaless.yaml   # no --registry: this config needs none
for f in payment-valid payment-null-notes; do
  demo/rig/record send --bootstrap localhost:9199 --topic orders-schemaless --key "$f" \
    --value-file "demo/json-redaction/records/$f.json"
done
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders-schemaless --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

Every record lands masked — `"number" : "0000000000000000"`, `"cvv" : "000"` — with `id`, `amount`, `notes`, `meta` untouched, and the bytes are re-encoded JSON. There is no schema document in play, so there is no dead-mask warning on this path: the analysis needs a schema to consult. A record that is not JSON at all fails closed (`ReadJson` throws, `onError: respond` → producer sees `InvalidRecordException`) — try `--value-string 'this is not json'`.

(The topic name differs from Parts 2–3 only so the two runs don't interleave; `down.sh` + `up.sh` gives a clean slate either way.)

### Part 5 — where a broken configuration dies (fetch path)

Detection time is part of the plugin's contract. In this scenario both halves run against the same records and the same schema; 5b is the twist — the typo that poisons the artifact in `demo/avro-redaction` is here a warning.

**5a. Startup — a path that does not compile** (`proxy-config.bad-path.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/json-redaction/proxy-config.bad-path.yaml
```

The proxy exits during startup; `up.sh` reports it and points at `demo/rig/work/proxy.log`, naming `masks[0]` and the path-compile error. Nothing binds the port. Bring the main config back up with `up.sh --config demo/json-redaction/proxy-config.yaml`.

**5b. The first record — a path that can never match the schema: one WARN, records flow** (`proxy-config.dead-mask.yaml`)

```shell
demo/rig/up.sh --registry apicurio --config demo/json-redaction/proxy-config.dead-mask.yaml
source demo/rig/work/registry.env
JSON_ID=$(demo/rig/register-schema.sh payments-json-value JSON demo/json-redaction/schemas/payment.schema.json)   # same id back
demo/rig/record send --bootstrap localhost:9199 --topic orders --key pay-dead \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$FRAUD" \
  --schema-id "$JSON_ID" --value-file demo/json-redaction/records/payment-valid.json
demo/rig/record consume --bootstrap localhost:9199 --registry-url "$REGISTRY_URL" --topic orders \
  --sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config "$ANA"
grep -E 'masks\[0\]' demo/rig/work/proxy.log | tail -3
```

The consume shows `pay-dead` with the PAN fully readable — `$.card.pan` matched nothing, exactly as the WARN says — while the other three masks (`$..cvv`, `$.card.holder`, `$.card.expiry`) behave exactly as in the happy path. `proxy.log` carries exactly one WARN naming `masks[0]`, the path (`$.card.pan`) and the schema id — the analysis ran once for the artifact, not per record, and never touched the record path. This is the designed opposite of `demo/avro-redaction`'s zero-candidate poison: same typo, opposite semantics — a warning, not an artifact. (Fix the path and bring the main config back up with `up.sh --config demo/json-redaction/proxy-config.yaml`.)

**The split in one line:** startup = binding mistakes the config language can see; the first record = schema-relative verdicts, as a warning — and there is no third case, because masking cannot fail on content.

### Part 6 — off-script

- Change the stand-ins in `proxy-config.yaml` and re-run Part 3: `$..cvv` → `with: "XXX"`.
- Replace a whole subtree: swap the card masks for
  `- { path: $.card, with: { number: "0000000000000000", cvv: "000", holder: "***", expiry: "1970-01-01" } }` —
  the object replaces the whole position, exactly as configured.
- Splice an explicit JSON null: add `- { path: $.notes, with: null }` — a present literal; the position becomes JSON null anywhere it matches.
- Splice a non-string: `- { path: $.amount, with: 0 }`.
- Replace the `meta` object: `- { path: $.meta, with: { owner: "***" } }` — a subtree replaced wholesale; sibling members of the root are untouched.
- A no-op mask: add `- { path: $.meta['absent-key'], with: "***" }` — matches nothing in any record and is never an error; `meta` is open with respect to keys (`additionalProperties` is a string schema), so the key is always a candidate and no warning is logged either. Records pass untouched.
- Widen the subject criterion: `withNameMatching: "analyt.*"` — or drop `clientSubject` entirely to redact for every authenticated consumer. (You cannot negate it — there is no deny-list; see the threat model.)
- Produce straight to `localhost:9092` — the broker never hears of the mask, and `analytics`' fetch is masked anyway (Part 2's `pay-direct`).
- Compose validation ahead of masking with a business rule that reads the PAN (`^[0-9]{12,19}$`, cf. `demo/json-domain-validation`) — it runs before the mask destroys the PAN; put it between `ReadJson` and `JsonRedaction` in the `Chain`.
- Send framed bytes at `proxy-config.schemaless.yaml` — unframed mode is fail-closed against framed bytes (`ReadJson` cannot parse the frame; verified: `REJECTED InvalidRecordException`), and framed mode is fail-closed against unframed bytes. Each fails closed against the other's input.
- Send a record that is not JSON at all at the framed config: produce fails `INVALID_RECORD` at the read step, before the mask runs — the mask never sees the member.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the `JsonRedaction` entry, the ordering rule and the fetch-path failure semantics
- `manipulation-format-json-jackson2` — the plugin; its README carries the threat model and the dead-mask warning policy in full
- `demo/avro-redaction` — the Avro sibling: same walkthrough shape, with coercion and artifact poisoning in place of the verbatim splice and the warning tier
- `demo/json-domain-validation` — composing a check ahead of a destroy; `demo/json-property-deletion` — the removal sibling
- `demo/proxy-misconfiguration` — the startup-detection half of Part 5 in depth
- `demo/rig` — the shared Kafka/registry/proxy infrastructure (and the `consume` tool's framed-JSON support)
