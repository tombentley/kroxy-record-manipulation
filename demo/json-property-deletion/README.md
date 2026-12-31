# demo/json-property-deletion

Guided, interactive walkthrough: the payload-scope `JsonPropertyDeletion` step redacting JSON records in
flight — dropping a card CVV and a `secret` property as records enter the cluster — while everything else
passes through untouched.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. No schema registry is involved.

## What you'll see

- A record-scope-vs-payload-scope contrast against `demo/inject-header`: this plugin edits the *member*
  inside `ApplyTo`; `InjectHeader` stamps the *record*.
- Redaction by JSONPath, no-op paths, and the fail-closed "payload is not JSON" case.
- That records which change come out re-encoded (watch the bytes differ), and records nothing matched
  passes through untouched.

## Public API

**None.** Hard-wired demo topology; the plugin's configuration contract is documented in the Proxy User
reference (see *See also*).

## Requirements

This demo owns no requirements; it demonstrates the JSON redaction path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Configured JSONPath properties are removed in flight; everything else is preserved | Parts 2–3; `proxy-config.yaml` |
| — | A path matching nothing is a no-op (never an error) | Part 2 (`txn-no-secret.json`) |
| — | A payload that is not JSON fails the step; `onError: respond` → producer sees `InvalidRecordException` | Part 4 |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker and the record bytes.

| Threat | Mitigation |
|---|---|
| Local ports (9092/9199) unauthenticated broker/proxy reachable from the host network | **No mitigation** by design — localhost only; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired demo topology, not a deployment shape; redaction semantics documented here and in the module README |
| Fixture records carrying PAN-like values | The 4111 test PAN is the documented dummy value; not a real card; don't put real PANs in fixtures |
| Removing `card.cvv` but leaving `card.number` readable | Intentional — the demo shows mechanism, not policy; `$..cvv`-style deep scans and full PAN removal are the same one-line edit (see Part 5) |

**Not a boundary:** validation is produce-side only (INTO_CLUSTER). Redaction *out of* the cluster is the
same config with `when: { direction: OUT_OF_CLUSTER }` — a one-line change, and the natural deployment shape.

## Architecture and decisions

- **Payload scope inside `ApplyTo`**, member target `recordValue`; one `ApplyTo` per member — add a second
  with `recordKey` to redact keys too.
- **JSONPath, compiled at startup.** A path that doesn't start with `$`, or an invalid expression, fails
  startup with a message naming the entry — the detection story for that case lives in
  `demo/proxy-misconfiguration`.
- **No re-encode unless something was removed.** If nothing matched, the member passes through
  reference-identical (fast path) — which means redacted and unredacted records are indistinguishable from
  the consumer's side except by content.
- **`onError: respond`** maps the failure to `InvalidRecordException` at the producer; the broker never sees
  the record.

## Using it — the walkthrough

### Part 0 — start the rig

```shell
demo/rig/up.sh --config demo/json-property-deletion/proxy-config.yaml
```

### Part 1 — meet the documents

| File | Secrets present |
|---|---|
| `records/txn-full.json` | `card.number`, `card.cvv`, `secret` |
| `records/txn-no-secret.json` | `card.number`, `card.cvv` only |
| `records/txn-clean.json` | none — nothing to remove |

### Part 2 — produce through the proxy

```shell
for f in txn-full txn-no-secret txn-clean; do
  printf '%-14s ' "$f"
  demo/rig/record send --bootstrap localhost:9199 --topic orders --key "$f" \
    --value-file "demo/json-property-deletion/records/$f.json"
done
```

```text
txn-full         ACCEPTED partition=0 offset=…
txn-no-secret    ACCEPTED partition=0 offset=…
txn-clean        ACCEPTED partition=0 offset=…
```

### Part 3 — consume and diff against what you sent

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

The values you sent are unframed JSON, so they print as JSON. What landed:

| Key | `card.cvv` | `card.number` | `secret` |
|---|---|---|---|
| txn-full | **gone** | `4111 1111 1111 1111` (visible) | **gone** |
| txn-no-secret | **gone** | visible | n/a |
| txn-clean | n/a | n/a | n/a |

The `4111…` PAN is deliberately left readable — the demo removes exactly what it is told to remove and no
more.

### Part 4 — the not-JSON case

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key txn-plain \
  --value-string 'this is not json at all'
```

```text
REJECTED InvalidRecordException: …
```

The step failed (`payload is not JSON`), `onError: respond` short-circuited, the broker never saw the
record.

### Part 5 — off-script

- Add `$.card.number` to the `remove:` list, restart (`up.sh` again), re-produce `txn-full` — the PAN is now
  gone too.
- Try a deep scan: `$..cvv` removes every cvv anywhere in the document — same one-line edit.
- A typo'd path that doesn't start with `$` (e.g. `card.cvv`) fails **startup** — swap it in, run
  `up.sh --config …`, read the error. That's `demo/proxy-misconfiguration` from the other side.
- Wrap the step in `Chain` with `RemoveMemberOnNull` ahead of it — what happens to tombstones now?
  (Contrast with the default: absent member transits untouched, reference-identical, no step runs.)
- Change `when: { direction: INTO_CLUSTER }` to `OUT_OF_CLUSTER`, produce, and notice the filter now redacts
  on the way *out* of the proxy instead (consumers on the broker side see redacted records; you see the
  traffic from the other side).

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the `JsonPropertyDeletion` entry and the
  membership grammar
- `demo/inject-header` — the record-scope sibling (stamping, not removing)
- `demo/json-redaction` — the replace-with-stand-in sibling (masking, not removal)
- `demo/schema-registry-validate` — the conformance sibling (framed, registry-backed)
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
