# demo/inject-header

Guided, interactive walkthrough: the record-scope `InjectHeader` plugin stamping every record entering
the cluster with a static header — the record-scope counterpart to the payload-scope transformations in
the other scenarios.

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. No schema registry is involved.

## What you'll see

- The simplest possible manipulation: one header, static value, every record.
- The record-scope vs payload-scope contrast: no `ApplyTo`, no member target — the step runs on the
  record itself, which is why header injection cannot live inside `ApplyTo`.
- The `replace` / `whenAbsent` policies made visible: produce a record that already carries the header
  and watch it replaced.

## Public API

**None.** Hard-wired demo topology; the plugin's configuration contract is documented in the Proxy User
reference (see *See also*).

## Requirements

This demo owns no requirements; it demonstrates the header-injection path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Every matched record gains the configured header, in flight | Part 2; `proxy-config.yaml` |
| — | Default policies: an existing occurrence is replaced; otherwise a header is appended | Part 3 |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker and the record bytes.

| Threat | Mitigation |
|---|---|
| Local ports (9092/9199) unauthenticated broker/proxy reachable from the host network | **No mitigation** by design — localhost only; `demo/rig/down.sh` removes the containers |
| Anyone "reusing" the YAML as a production template | Hand-wired demo topology, not a deployment shape; semantics documented in the reference |
| Header value baked into the demo is a lie (`edge-proxy`) | It is a demo marker, exactly as documented; static values cannot leak payload data by construction |

**Not a boundary:** the header is stamped INTO_CLUSTER only. Stamping OUT_OF_CLUSTER traffic is the same
one-line `when:` change — the natural place for an egress marker.

## Architecture and decisions

- **Record scope, top level.** `InjectHeader` is a record-scope step, so it appears directly in
  `steps:` — not nested in `ApplyTo` (which binds payload-scope steps to a member). Putting a
  record-scope plugin inside `ApplyTo` fails startup; see `demo/proxy-misconfiguration`.
- **`replace: last` / `whenAbsent: addLast` are the defaults** — shown, not hidden: Part 3 produces a
  record that already carries `x-received-by` and observes it replaced.
- **Whether the record already carries the header is tested against the pipeline-so-far state** — earlier
  manipulations' edits are visible, the wire record is not.

## Using it — the walkthrough

### Part 0 — start the rig

```shell
demo/rig/up.sh --config demo/inject-header/proxy-config.yaml
```

### Part 1 — produce a plain record

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key A-1 \
  --value-string '{"orderId": "A-1"}'
```

```text
ACCEPTED partition=0 offset=…
```

### Part 2 — consume and look at the headers

```shell
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 \
  --property print.key=true --property print.headers=true
```

The record now carries `x-received-by:edge-proxy` in its headers. The value was stamped at the proxy,
not by any client.

### Part 3 — the record already carries the header

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key A-2 \
  --header x-received-by=the-original-client \
  --value-string '{"orderId": "A-2"}'
```

Consume again: the header now reads `edge-proxy` — the default `replace: last` policy replaced the
client's occurrence (not appended a second one).

Now edit `proxy-config.yaml` to add `replace: none` to the step's config (existing headers left
untouched, first configured wins), restart (`demo/rig/up.sh --config …`), re-produce the same record,
and watch the original value survive. Other knobs worth trying in the same way: `whenAbsent: noop`
(only updates an existing header, never adds one) and `replace: first`.

### Part 4 — off-script

- Produce a record with several occurrences of the header (`--header x-received-by=a --header x-received-by=b`)
  and see which one `replace: last` replaces.
- Set `when: { direction: OUT_OF_CLUSTER }` and consume at the proxy instead of from the broker — headers
  stamped on the way out.
- Chain `InjectHeader` with a `Chain`+`FailOnNull` pair, or drop it into another scenario's config —
  it composes with everything.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — the `InjectHeader` entry (`replace`,
  `whenAbsent`, and the member-targets grammar)
- `demo/json-remove-properties` — the payload-scope sibling (editing a member inside `ApplyTo`)
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
