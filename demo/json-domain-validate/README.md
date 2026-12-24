# demo/json-domain-validate

Guided, interactive walkthrough: the payload-scope `JsonDomainValidate` step validating JSON order records
in flight against configured business rules — a GB postcode format (required on every record) and at most
two well-formed phone numbers — rejecting the ones that break the rules with `INVALID_RECORD`.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. No schema registry is involved: this scenario runs
the plugin's **unframed** mode (the member is strict JSON, parsed and checked, no framing bytes).

## What you'll see

- The two failure shapes side by side: a *predicate* failure (bad postcode format) and a *multiplicity*
  failure (three phones, each individually well-formed).
- `minMatches` governing absence vs presence, and `maxMatches` bounding multiplicity — including a
  `maxMatches: 0`-style absence assertion you can lift from the docs and try.
- That the record bytes never appear in the failure output — the configured static message is all that
  surfaces, on the wire in `recordErrors` and in the proxy log.

## Public API

**None.** Nothing here is an API; the configuration is hard-wired (one virtual cluster, one manipulation
INTO_CLUSTER, one `ApplyTo` on `recordValue`). The plugin's configuration contract is documented in the
Proxy User reference and the plugin's own README — those are the contract, not this walkthrough.

## Requirements

This demo owns no requirements; it demonstrates the JSON domain-validation path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Only business-rule-conformant records land; rule-breaking records fail `INVALID_RECORD` under `onError: respond` | Parts 2–3; `proxy-config.yaml` |
| FR-PLG-05 | Tombstone passes through — the default presence behaviour, reached by composition; no gate configured | Part 2; `--tombstone` |
| — | `minMatches: 1` rejects a record missing `$.address.postcode`; the `maxMatches: 2` multiplicity rejects three well-formed phones | Part 2; `records/order-no-postcode.json`, `records/order-three-phones.json` |
| — | The failing sub-check's static configured message is what surfaces — no payload bytes in the failure | Part 3 |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker and the record bytes.

| Threat | Mitigation |
|---|---|
| Local ports (9092/9199) unauthenticated broker/proxy reachable from the host network | **No mitigation** by design — localhost only; do not expose; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired single-cluster topology; the failure semantics (`respond` → `INVALID_RECORD`) are documented here and in the module README — not a deployment shape |
| Hostile records in the fixtures | The seven documents are hand-checked and printed; nothing grows unbounded |
| CEL predicates in the config (`value.matches('…')`) | Compiled at startup, evaluated by a closed, terminating engine (RE2-backed); the config is yours to audit — it is three lines of it |

**Not a boundary:** validation is produce-side only (INTO_CLUSTER), and business-rule validation is meant to
run *after* conformance — the Proxy User composes ordering. With no registry in play there is no conformance
step; in a framed deployment you would run `SchemaRegistryValidate` first.
**Not a boundary:** unframed mode treats a frame-magic-byte-prefixed payload as invalid JSON (fail closed) —
correct, but surprising if you point a Confluent-framed client at this config.
**Not a boundary:** this pins `kroxylicious-runtime` **0.25.1** in `demo/rig/pom.xml` to match the project's
`kroxylicious.version` pin.

## Architecture and decisions

- **Payload scope, not record scope.** Validation is a payload-scope stage inside `ApplyTo`; presence is the
  member's own case — a tombstone transits reference-identical, reached by composition, not by a special case.
- **Unframed mode is the self-contained path.** No registry, no framing — strict JSON in, decision out.
  Framing is decided by the presence of a `service:` key in the step config (here: absent).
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
demo/rig/up.sh --config demo/json-domain-validate/proxy-config.yaml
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
  demo/rig/record send --bootstrap localhost:9199 --topic orders --key "$f" --value-file "demo/json-domain-validate/records/$f.json"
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

### Part 5 — off-script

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
- Make a *config* mistake instead of a record mistake: delete the `minMatches` line, restart, and read the
  startup failure naming the entry. That's the subject of `demo/proxy-misconfiguration`.

## See also

- [Proxy User reference](../../docs/proxy-user-reference.adoc) — configuration schema, failure semantics,
  and the ordering rule (conformance → domain → masking)
- `manipulation-json-validate` — the plugin this scenario exercises; its README carries the full rules
- `demo/schema-registry-validate` — the conformance sibling (framed, registry-backed)
- `demo/proxy-misconfiguration` — when and how a broken proxy configuration is detected
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
