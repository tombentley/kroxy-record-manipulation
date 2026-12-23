# demo/json-domain-validate

One-off demo: the payload-scope `JsonDomainValidate` step validating JSON order records in flight against
configured business rules — a GB postcode format (required on every record) and at most two well-formed phone
numbers — rejecting the ones that break the rules with `INVALID_RECORD`.

## What this directory does

A self-contained demonstration — not a build module of the reactor, not published, not usable as a template for
production. It stands up a real KRaft broker **in-VM**, a real in-process Kroxylicious proxy carrying the
manipulation filter with one nested `ApplyTo` → `JsonDomainValidate` step, and a producer pushing five orders
through the proxy. It then consumes the topic through the proxy and shows exactly what landed. It exercises the
plugin's **unframed** mode end to end — no schema registry in play, no containers, no network beyond localhost;
`pom.xml` co-installs the proxy runtime, the filter, the plugin and its dependencies.

## Public API

**None.** Nothing here is an API, nothing is linked against, and the configuration is deliberately hard-wired
(a single virtual cluster, a single manipulation on `INTO_CLUSTER`, one filter with two validation entries).

## Requirements

This demo owns no requirement IDs. It demonstrates, end to end, the JSON domain-validation path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Only business-rule-conformant records are produced through the proxy; rule-breaking records fail `INVALID_RECORD` under `onError: respond` | `DemoMain.java` (expected output printed at the end), `proxy` config in `DemoMain` |
| FR-PLG-05 | Tombstone (absent value) passes through — the default presence behaviour, reached by composition; no gate configured | `DemoMain.java` (record A-1005, `null` value) |
| — | `minMatches: 1` rejects a record missing `$.address.postcode`; the `maxMatches: 2` multiplicity rejects three phone numbers even though each is individually well-formed | `DemoMain.java` (records A-1003, A-1004) |
| — | The failing sub-check's static configured message is what surfaces — no payload bytes in the failure | `DemoMain.java`, `manipulation-json-validate` README |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it, the
proxy runtime, and every plugin on its classpath (classpath ownership is the project's accepted top-level risk,
not an assumption this demo adds to). **Untrusted:** the broker and the record bytes on the wire.

| Threat | Mitigation |
|---|---|
| Demo proxy accepting any local connection without authentication | **No mitigation** — everything is bound to localhost inside one JVM; do not expose ports; the run is seconds long |
| Anyone "reusing" the YAML/config as a production template | Hand-wired single-cluster topology; the failure semantics (`respond` → `INVALID_RECORD`) are documented here and in the module README — not a deployment shape |
| Hostile records in the demo | The five records are hand-checked and printed; nothing grows unbounded |
| Plugin/classpath injection | The classpath is built from this project's jars plus pinned upstream artifacts, same as any local build |

**Not a boundary:** the demo validates on produce only (`INTO_CLUSTER`). Ordering against a conformance step
(conformance → domain → masking) is the Proxy User's to compose — run `SchemaRegistryValidate` before this
plugin when schema enforcement is wanted; this plugin never re-checks conformance.
**Not a boundary:** this demo pins `kroxylicious-runtime` **0.25.1** to match the project's `kroxylicious.version`
pin — as the record model is internal and unstable, mixing versions is how you get `Unknown plugin instance` at
startup.

## Architecture and decisions

- **Payload scope, not record scope.** The validation is an ordinary payload-scope stage inside `ApplyTo`
  (record-scope `JsonDomainValidateEnforce` does not exist): key and value are validated by separate blocks,
  and presence is the member's own case, not a configuration key — the tombstone transits reference-identical.
- **Unframed mode is the demoable case.** No schema registry, no framing — the self-contained path. The framed
  mode (Confluent framing `require` → `schemaForIdAsync` → strict parse → domain checks only, ref-counted and
  poison-cached per (id, flavor), with a best-effort pinned-type warning from the framed schema) is exercised by
  the module's unit tests (`manipulation-json-validate`, `JsonDomainValidateFramedTest`) and by the ITs.
- **Standalone classpath build.** `pom.xml` is not a module of the parent reactor; it builds just enough
  classpath (proxy runtime + the manipulation jars from `~/.m2`) to run the proxy in-process on the host, plus
  the in-VM Kafka broker (`io.kroxylicious.testing:testing-impl`, a real KRaft broker — the same one the
  integration tests use). `DemoMain.java` is the launcher — Kroxylicious publishes no runnable app at this
  version.
- **The demo self-verifies.** Exit code `0` when exactly the valid order and the tombstone land in the topic and
  the three rule-breaking orders were rejected; `1` otherwise.
- **Podman is not needed and not used.** The broker runs in-JVM; the proxy runs in-process; only localhost
  ports in the ephemeral range are bound, and they close when the demo exits.

## Using it

```shell
mvn install -DskipTests   # in the repo root, so the plugin jars are in ~/.m2
cd demo/json-domain-validate
mvn compile exec:java
```

Expected output: each record's accept/reject outcome, then the two records that landed (`A-1001` and the
tombstone), then `OK: exactly the valid order and the tombstone landed; the three rule-breaking orders were
rejected.` The exit code is `0` on success.

Layout: `src/main/java/DemoMain.java` · `pom.xml`.

## See also

- [docs/proxy-user-reference.adoc](../../docs/proxy-user-reference.adoc) — the Proxy User's reference
- `manipulation-json-validate` — the plugin this demo exercises
- `manipulation-it` — the integration tests against a real proxy and Kafka cluster
- `demo/schema-registry-validate` — the schema-registry sibling demo (Confluent-framed validation)
