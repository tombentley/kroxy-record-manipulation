# demo/schema-registry-validate

Guided, interactive walkthrough: the payload-scope pipeline rejecting records whose
values don't conform to a registry schema — while conforming records, tombstones and out-of-scope members
pass through. This is the flagship demo of the set; the other scenarios reuse the same rig.

Two topics, one pipeline each — a pipeline names one read step, and the AVRO and JSON readers cannot both
read the same member:

- `orders` — AVRO members: `SchemaResolution` (framing stripped once, at the head) → `ReadAvro` → `SchemaValidation`
- `orders-json` — JSON members: `SchemaResolution` → `ReadJson` → `SchemaValidation`

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root (so the plugin jars are in `~/.m2`). The default
schema registry is Apicurio (Confluent-compatibility API); every `--registry apicurio` below can be
replaced with `--registry confluent` to run the same walkthrough against Confluent Schema Registry.

## What you'll see

- Valid framed Avro and framed JSON Schema records accepted; non-conformant ones rejected with
  `INVALID_RECORD` — and you will craft rejections by hand to feel where the line is.
- Which failures are caught at *startup* vs at *record time* (the latter here; the startup cases are in
  `demo/proxy-misconfiguration`).
- The default presence behaviour (tombstones pass) and the one-line change that fail-closes them.
- That validation is by *schema id* (in the frame, at the resolving head; in the carried identity, from there
  on), not by subject or topic — and that producing directly to the broker bypasses it entirely.

## Public API

**None.** Nothing here is an API; the configuration is deliberately hard-wired (a single virtual cluster,
two manipulations INTO_CLUSTER selected by topic, one `ApplyTo` targeting `recordValue` each). The plugin's
configuration contract is documented in the Proxy User reference (see *See also*) — that document, not this
README, is the contract.

## Requirements

This demo owns no requirements; it demonstrates, end to end, the schema-conformance validation path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| UC-3 / FR-SR-01…03 | Schema-conformant records pass; unframed and non-conformant payloads are rejected with `INVALID_RECORD` naming the guilty step | Parts 2–4; `proxy-config.yaml` (the `orders` and `orders-json` manipulations) |
| FR-SR-02 | Tombstone passes through — the default; reached by composition, no gate configured | Part 5; `proxy-config.fail-closed-tombstones.yaml` shows the explicit fail-closed form |
| FR-SR-04 | `SchemaRegistryClientFactory` as a named service | `proxy-config.yaml`; `url` carries either registry base path |
| FR-ERR-03 | `onError: respond` short-circuits; guilty partition carries `INVALID_RECORD` | Parts 2–4; `proxy-config.yaml` |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the schema registry, and
the record bytes — including the deliberately hostile hand-framed ones the walkthrough produces.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) hold an unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — everything binds localhost; do not expose these ports, do not reuse the topology; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired demo topology, single virtual cluster, no credentials model; documented as untrusted template material here and in `proxy-config.yaml` |
| Hand-framed (crafted) records reaching the proxy | Intentional — the reject path cannot be exercised any other way; the client hand-frames on purpose and that is documented, not a vulnerability |
| Apicurio default storage is in-memory H2 — schemas vanish on container removal | Accepted for the demo (re-registered every run); not a production posture; see `demo/rig/README.md` |

**Not a boundary:** the demo validates on produce only (INTO_CLUSTER). Validation before masking, after
conformance — the ordering story — is the Proxy User's to compose.
**Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in `demo/rig/pom.xml` to match the project's
`kroxylicious.version` pin; mixing versions is how you get `Unknown plugin instance` at startup.

## Architecture and decisions

- **Framing is resolved once, at the head of the pipeline.** `ApplyTo` (member target `recordValue`) nests a
  `Chain`: `SchemaResolution` (strips the framing once — the schema identity rides the payload from there)
  then a read step (`ReadAvro` on `orders`, `ReadJson` on `orders-json` — one read step per pipeline, the
  member is decoded exactly once) then `SchemaValidation` (conformance, against the entry the payload now
  carries — no registry call, no re-parse). No plugin edits the record — on success the member passes through
  reference-identical.
- **Presence is the member's own case.** No gate configured ⇒ the tombstone transits untouched. The
  fail-closed form nests FailOnNull in a Chain (`proxy-config.fail-closed-tombstones.yaml`).
- **Format modules are co-installed** (`manipulation-format-avro-generic`, `manipulation-format-json-jackson2`)
  because the proxy discovers the built-in AVRO/JSON Schema compilers through its plugin registry.
- **Apicurio is the default registry** — it serves the Confluent ccompat API on `/apis/ccompat/v7` (the
  4-byte CONFLUENT_PAYLOAD framing, `contentId`), which the proxy speaks with a base-path `url` and no code
  changes (see the reference's Apicurio section). `--registry confluent` switches images and URL; the demo
  code paths are identical.
- **Validation failures are permanent; the registry being unreachable is temporary.** A record whose schema id
  is unknown is rejected (`INVALID_RECORD`) and negative-cached; a registry that is down leaves the producer
  blocked/retrying (see `demo/proxy-misconfiguration` for the startup-vs-record-time story).
- **The record tool (`demo/rig/record`) is the only client-side Java** — the stock Kafka console producer
  cannot send true tombstones or pre-crafted binary frames, and the pre-canned Avro fixtures need a real Avro
  encoder. Everything else is CLI: `kafka-console-*` via `podman exec`, `curl`, `jq`.

## Using it — the walkthrough

Layout: `proxy-config.yaml` · `proxy-config.fail-closed-tombstones.yaml` · `schemas/` · `records/`.

### Part 0 — start the rig

```shell
demo/rig/up.sh --registry apicurio --config demo/schema-registry-validate/proxy-config.yaml
```

Starts Kafka and the Apicurio registry (on first run; afterwards the running containers are reused —
pass `--fresh` for a clean slate), builds the proxy classpath, starts the proxy on localhost:9199
configured from `proxy-config.yaml` (with `__REGISTRY_URL__` substituted).
`demo/rig/work/proxy.log` carries the proxy log; `demo/rig/work/registry.env` the registry URL.

```shell
source demo/rig/work/registry.env   # exports $REGISTRY_URL (optional: register-schema.sh reads the file itself)
echo "$REGISTRY_URL"   # http://localhost:8080/apis/ccompat/v7
```

### Part 1 — register the schemas

```shell
AVRO_ID=$(demo/rig/register-schema.sh orders-avro-value AVRO demo/schema-registry-validate/schemas/order.avsc)
JSON_ID=$(demo/rig/register-schema.sh orders-json-value JSON demo/schema-registry-validate/schemas/order.schema.json)
CUST_ID=$(demo/rig/register-schema.sh customers-json-value JSON demo/schema-registry-validate/schemas/customer.schema.json)
echo "avro=$AVRO_ID json=$JSON_ID customer=$CUST_ID"
```

Registration is the same REST call for both registries (Apicurio's ccompat surface implements it); the
response id goes straight into shell variables — no copy-paste of magic numbers.

Sanity-check with curl and jq (note: the id is what the frame carries; the subject is bookkeeping):

```shell
curl -s "$REGISTRY_URL/subjects" | jq .
curl -s "$REGISTRY_URL/schemas/ids/$AVRO_ID" | jq '{schemaType, schema}'
```

### Part 2 — framed Avro: valid, and crafted rejections

All the AVRO sends go to `orders` (the AVRO chain). Encode the valid order (Avro binary, wrap in Confluent
framing, send through the proxy):

```shell
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-valid.json > /tmp/order-valid.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-1 \
  --schema-id "$AVRO_ID" --value-file /tmp/order-valid.bin
```

```text
ACCEPTED partition=0 offset=0
```

Now the failure modes, one at a time — each is a *record-time* rejection (startup failures are covered in
`demo/proxy-misconfiguration`):

```shell
# Framed, but truncated payload — the frame's schema id is fine; the bytes don't decode:
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-valid.json | head -c 6 > /tmp/truncated.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-trunc \
  --schema-id "$AVRO_ID" --value-file /tmp/truncated.bin

# Framed with the AVRO id, but the bytes are not Avro at all (this is the JSON document, raw):
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-2 \
  --schema-id "$AVRO_ID" --value-file demo/schema-registry-validate/records/order-amount-as-string.json

# Framed with a schema id that is not registered (permanent, negative-cached):
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-999 \
  --schema-id 999 --value-file /tmp/order-valid.bin

# Unframed payload — no magic byte, nothing to validate against:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-plain \
  --value-string 'hello, this is not framed'

# Empty value — fail closed:
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-empty --empty
```

Each of those prints `REJECTED InvalidRecordException: …`. Java clients collapse the failure to the
partition error code; the per-problem detail (the `code`, the RFC 6901 locator, the configured static
message — never payload bytes) rides the wire in `recordErrors` (produce v8+), and each rejected record
also leaves one `Manipulation failed` WARN line in `demo/rig/work/proxy.log` with the caused-by chain
carrying that detail.

For the Avro path, note what the encoder does for you: `order-amount-as-string.json` fails at
*encode* time (`error: $.amount: expected a JSON number`, exit 2) — that's why the raw-file sends above
frame the JSON bytes by hand. Some rejections exist only on one side of the wire; that's the point of having
both.

### Part 3 — framed JSON Schema: valid, and invalid in specific ways

All the JSON sends go to `orders-json` (the JSON chain — the same proxy, the other manipulation).
The JSON Schema path frames the document text itself — no encoder involved:

```shell
# valid order
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-1 \
  --schema-id "$JSON_ID" --value-file demo/schema-registry-validate/records/order-valid.json

# amount as a string — schema requires number
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-2 \
  --schema-id "$JSON_ID" --value-file demo/schema-registry-validate/records/order-amount-as-string.json

# missing required property
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-3 \
  --schema-id "$JSON_ID" --value-file demo/schema-registry-validate/records/order-missing-amount.json

# negative amount — violates minimum: 0 in the JSON schema (the AVRO schema cannot say this — see the asymmetry table in Part 4)
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-4 \
  --schema-id "$JSON_ID" --value-file demo/schema-registry-validate/records/order-negative-amount.json

# extra property — additionalProperties: false
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-5 \
  --schema-id "$JSON_ID" --value-file demo/schema-registry-validate/records/order-extra-property.json
```

And the customer schema, for a second, unrelated document shape:

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key cust-1 \
  --schema-id "$CUST_ID" --value-file demo/schema-registry-validate/records/customer-valid.json
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key cust-2 \
  --schema-id "$CUST_ID" --value-file demo/schema-registry-validate/records/customer-missing-email.json
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key cust-3 \
  --schema-id "$CUST_ID" --value-file demo/schema-registry-validate/records/customer-bad-email.json
```

Which outcomes which document gets — the point of the fixture library:

| Record (JSON path) | Outcome | Why |
|---|---|---|
| `order-valid.json` | ACCEPTED | conforms |
| `order-amount-as-string.json` | REJECTED | `amount` must be `number` |
| `order-missing-amount.json` | REJECTED | `amount` is required |
| `order-negative-amount.json` | REJECTED | `minimum: 0` |
| `order-extra-property.json` | REJECTED | `additionalProperties: false` |
| `customer-valid.json` | ACCEPTED | conforms |
| `customer-missing-email.json` | REJECTED | `email` is required |
| `customer-bad-email.json` | REJECTED | `pattern` mismatch |

### Part 4 — what actually landed

Read both topics straight from the broker (bypassing the proxy):

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders-json --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

You should see exactly the keys that were ACCEPTED so far: `ord-1` on both (once in Part 2 — AVRO, once in
Part 3 — JSON) and `cust-1` (Part 3, on `orders-json`). Values print as raw bytes — binary Avro looks like mojibake;
that is expected. (With Confluent tooling installed, `kafka-json-schema-console-consumer` decodes the JSON
ones if pointed at the same registry; nothing in this demo depends on it. Repeat Part 4 after Parts 5–6 to
see `ord-tombstone` and `ord-direct`.)

The Avro-vs-JSON asymmetry, learned by doing. The JSON column sends the raw document framed; the AVRO
column encodes with the Avro encoder first (the AVRO chain expects Avro binary — raw JSON documents fail
at the read step with `payload failed to decode`):

```shell
# AVRO side — the JSON-only rules vanish at encode time:
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-negative-amount.json > /tmp/order-negative.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-neg-avro \
  --schema-id "$AVRO_ID" --value-file /tmp/order-negative.bin
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-extra-property.json > /tmp/order-extra.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-extra-avro \
  --schema-id "$AVRO_ID" --value-file /tmp/order-extra.bin
```

| Record | to `orders` (AVRO chain) | to `orders-json` (JSON chain) |
|---|---|---|
| `order-valid.json` | ACCEPTED | ACCEPTED |
| `order-negative-amount.json` | ACCEPTED — Avro can't express `minimum: 0` | REJECTED |
| `order-extra-property.json` | ACCEPTED — the Avro writer ignores unknown properties | REJECTED |
| `order-amount-as-string.json` (raw bytes) | REJECTED — not decodable against the schema | REJECTED |

### Part 5 — tombstones, and the fail-closed variant

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-tombstone --tombstone
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-tombstone --tombstone
```

```text
ACCEPTED partition=0 offset=…
```

A null value is not validated — it transits untouched (the default presence behaviour). Now restart the rig
with the fail-closed configuration, which nests `FailOnNull` ahead of `SchemaValidation` in a `Chain`:

```shell
demo/rig/down.sh
demo/rig/up.sh --registry apicurio --config demo/schema-registry-validate/proxy-config.fail-closed-tombstones.yaml
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-tombstone --tombstone
demo/rig/record send --bootstrap localhost:9199 --topic orders-json --key ord-tombstone --tombstone
```

```text
REJECTED <ExceptionClass>: …   # FailOnNull rejects the absent value before validation runs
```

Swap back to `proxy-config.yaml` for the rest of the demos.

### Part 6 — bypassing the proxy

Validation happens only on the path through the proxy. This is the system behaving as built, not a flaw:

```shell
demo/rig/record send --bootstrap localhost:9092 --topic orders --key ord-direct \
  --schema-id 999 --value-file /tmp/order-valid.bin
```

Accepted — the broker never heard of the registry. Any producer pointed at 9199 gets validated; anything
pointed at 9092 doesn't. (Consumers are always pointed at the broker; the proxy is a produce-path filter here.)

### Part 7 — off-script

Ideas, roughly in order of increasing weirdness — all of them *work*, which is the point of the rig:

- Edit any `records/*.json`, re-produce, see what the proxy says. Try `amount: 1e400` in the JSON path.
- `--schema-id 999` (Part 2) twice: the second time fails instantly — unknown ids are negative-cached.
- `--empty` vs `--tombstone` vs `--value-file /dev/null` — three different "no payload" shapes, three outcomes.
- Send the *customers* documents to `orders` (the AVRO chain, framed with `$AVRO_ID`) and the AVRO bytes to
  `orders-json` — the id in the frame is all the resolving step checks; the read step is what rejects bytes
  that don't decode against the schema.
- Run the whole walkthrough against Confluent Schema Registry: `--registry confluent` everywhere (and
  `source demo/rig/work/registry.env` again — the URL and suffix differ).
- `podman logs demo-registry`, `curl "$REGISTRY_URL/subjects"`, `curl "$REGISTRY_URL/schemas/ids/$AVRO_ID"` —
  the registry is just REST; poke at it.
- Change `proxy-config.yaml`: move validation OUT_OF_CLUSTER, add a `recordKey` `ApplyTo` alongside, or gate
  on `inTopic`. Restart with `up.sh` and see what changes.
- Bring your own schema: drop an `.avsc`/`.json` into `schemas/`, register it, craft documents with
  `jq`/`printf`, produce. You have rebuilt the fixture library by hand.

When you're done: `demo/rig/down.sh`.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the configuration surface, failure semantics,
  and the Apicurio/ccompat notes; the Javadoc and that reference are the contract, not this README
- `demo/rig` — the shared Kafka/registry/proxy infrastructure these demos run on
- `demo/json-domain-validation` — business-rule validation (unframed schemaless, or framed JSON Schema in a registry)
- `demo/proxy-misconfiguration` — when and how a broken proxy configuration is detected
- `manipulation-steps` — the `SchemaValidation` plugin this scenario exercises
