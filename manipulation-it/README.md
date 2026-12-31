# manipulation-it

Integration tests: a real in-VM Kafka cluster behind a real in-process Kroxylicious proxy, with the plugin jars on
the classpath. No Docker, no external processes — `mvn verify` runs everything.

## What this module does

This module owns no production code — there is no `src/main`. It exists to prove, end to end against a real Kafka
and a real proxy, the claims the unit suites make about failure semantics, ordering, budgets and enforcement: that
a `fail` policy closes the connection and forwards nothing; that fetch/share-fetch responses carry records with
garbage excised or passthrough applied; that a throttled budget manifests as paused reads rather than OOM; that
the validation plugin (nested in `ApplyTo`) rejects non-conformant records with `INVALID_RECORD` naming the guilty batch.

## Public API

**None.** There is no published API, nothing is linked against, and the artifact exists only to host the test
tree. Internal to this project; may change in any release.

## Requirements

Owns none; provides the evidence for them. The ITs pin the externally visible contract of the whole system:

| What the ITs prove | Requirements covered |
|---|---|
| `FailClosedIT` — `fail` closes the connection, forwards nothing | FR-ERR-02, NFR-SAFE-01 |
| `FetchSideIT` — drop/passthrough/respond arms on fetch; guilty partitions only | FR-ERR-04, UC-6 |
| `OrderingIT` — batches emitted in wire order despite scrambled completion | FR-ENG-04 |
| `BudgetThrottleIT` — over-subscription throttles via paused reads; never drops | FR-RES-01/02, NFR-RES-01 |
| `SchemaValidationIT` — rejects bad records (`INVALID_RECORD` + `recordErrors`); registry outage yields `UNKNOWN_SERVER_ERROR`; tombstone default and `FailOnNull` gate; header-framed records fail closed on a confluent pipeline; key and value validated independently through separate `ApplyTo` steps | FR-SR-01…04, FR-ERR-03/04, UC-3 |
| `SchemaResolutionIT` — the head of every framed pipeline in-VM: the magic-byte and the header family; resolution-only and resolve+read+validate pipelines; value bytes on the wire exactly the payload for header framing (id header present exactly once, unchanged); key and header-framed value resolved independently in one record; a re-framed member re-encodes byte-identically under the target id; a header-framed JSON member passes byte-identical; a file-configured AVRO pipeline runs with no registry anywhere in the config; a registry-reference schema probe-and-resolve round-trip | none (the framing-pipeline change owns no requirement IDs; evidence for ADR 0027 and ADR 0029) |
| `AvroDomainValidationIT` — valid framed Avro record produces and consumes byte-identical with the key untouched; a violating record is short-circuited (`INVALID_RECORD`) and never reaches the broker, with the payload value designed to leak asserted absent from the failure; unrelated topic passing the same record succeeds; a zero-candidate configuration poisons the artifact permanently; an entry with `minMatches: 1` rejects a record whose path matches nothing; `maxMatches: 0` asserts absence | none (the domain-validation family owns no requirement IDs; evidence for the domain-validation work, ADR 0028) |
| `JsonDomainValidationIT` — both modes produce-side: unframed strict JSON (no registry) and framed (`SchemaResolution` + `ReadJson` ahead); valid record readable with key and value untouched (byte-identical framed); a violating record is short-circuited (`INVALID_RECORD`, hostile value asserted absent from the failure); unrelated topic passes the same record; framed member without the resolving steps fails permanently; framed bytes in unframed mode fail as malformed JSON; `minMatches: 1` rejects an absent position and `minMatches: 0` accepts it; `maxMatches: 1` rejects a duplicated position and `maxMatches: 0` asserts absence | none (the domain-validation family owns no requirement IDs; evidence for the domain-validation work, ADR 0028) |
| `AvroRedactionIT` — masked framed Avro record produces and consumes through the proxy: the configured position carries the stand-in, everything else (including the key, the unmasked positions and the framing id) is unchanged; a second mask leaves its position masked in the same pass; non-conformant, unframed and unknown-id records are short-circuited (`INVALID_RECORD`); a mask whose literal cannot coerce to the position type fails the member permanently | none (the masking work owns no requirement IDs; evidence for ADR 0024/0025, and ADR 0027/0029 for the resolving head) |
| `JsonRedactionIT` — masked JSON (both pipeline shapes: schemaless `ReadJson`-at-head, and framed `SchemaResolution → ReadJson → JsonRedaction`) produces and consumes through the proxy: the configured positions carry the stand-ins, everything else (including the key, the unmasked positions and the framing id) is unchanged; records whose value is not JSON are short-circuited (`INVALID_RECORD`), as is a member whose pipeline skipped the read step; a path that can enumerate zero candidate positions against a closed schema logs one WARN naming the entry and the schema id and the record still flows | none (the masking work owns no requirement IDs; evidence for ADR 0024, and ADR 0026 for the warning tier — the JSON instance of the best-effort warning idiom) |
| `ApplyToPresenceIT` — a tombstone transits byte-identical by default; a `FailOnNull` gate fails it permanently; a `RemoveMemberOnNull` gate clears every occurrence of the named header (valued and null-valued) and a zero-byte value to a tombstone; a `SynthesizeIfNull` gate's bytes are transformed by the downstream stage | FR-PLG-01, FR-ERR-03 |
| `MultiManipulationIT` — a failing manipulation with `passthrough` contributes nothing; earlier manipulations' edits stand; later manipulations apply on the raw record (#25) | FR-PIPE-01, FR-CFG-04, FR-ERR-04 |
| `JsonMaskIT` — property removal end-to-end | UC-1, FR-PLG-04 |
| `InjectHeaderIT` — static header stamping | UC-2, FR-PLG-03 |
| `RecompressionIT` — batch recompression | FR-BATCH-01, UC-4 |

## Threat model

This module has no runtime surface: it is test scaffolding, excluded from the deployed classpath by convention.
Its value is that it attacks the real trust boundaries (client ↔ proxy ↔ broker ↔ registry) with hostile input and
verifies the fail-closed behaviour — it is where the threat model becomes executable.

| Threat | Mitigation |
|---|---|
| Any threat to production behaviour | **None needed** — this artifact is never deployed; it exists to *attack* the production path deterministically |
| In-VM Kafka/proxy leaking into a developer's environment | Per-class lifecycle via `io.kroxylicious.testing`; torn down after each suite; nothing binds a fixed production port |

**Not a boundary:** it talks to real (in-VM) components; a test that leaves a thread or broker running can flake a
build — tests are self-contained and torn down per class/suite.

## Architecture and decisions

- **In-VM everything.** Kafka runs as a local cluster via `io.kroxylicious.testing`'s JUnit 5 extension
  (`kafka_2.13` test-scope); the proxy runs in-process with the plugin jars directly on its classpath; the
  registry is an in-process mock (`MockRegistry`) — no containers, no ports, no flakes from environment drift.
- **Test-plugins are the exercisers.** `ScriptedFailurePlugin`, `LatencyPlugin`, `RecordingPlugin` provide the
  deterministic hooks the scenarios need.
- **ITs are for semantics, not coverage.** Fast paths stay in unit tests; ITs pin only what cannot be asserted
  without the full stack (connection close, response rewrite, throttle vs drop, registry outage).
- **Failing is safe to skip locally but must not be skipped in CI.** `mvn verify -DskipITs` exists for the inner
  loop; the CI job runs them.

## Using it

Run the whole suite with `mvn verify` from the repo root (ITs included), or just this module with
`mvn verify -pl manipulation-it`, or skip with `-DskipITs`. Writing a new IT: extend `BaseIT`, use the
`@ExtendWith(KafkaClusterExtension...)` shape (see an existing suite), tag it `@Tag("integration")`, configure the
proxy YAML inline, and assert on what the *client* observes — that is the contract under test.

## See also

- [manipulation-docs/proxy-user-reference.adoc](../manipulation-docs/proxy-user-reference.adoc) — the semantics these ITs pin
- `manipulation-test-plugins` — the deterministic hooks the ITs configure
