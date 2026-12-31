# Plan — AvroRedaction demo, fetch path: per-consumer redaction, real decoding, a tighter Chain

> **Amended 2026-12-30 (payload-pipeline-split, PR 6):** the head is `SchemaResolution → ReadAvro` (the `Deframe` name is gone; `ReadAvro` owns the declared-items bound and the pre-flight walk); references to the redundant `SchemaRegistryValidate` in the `Chain` now read `SchemaValidation`.


**Status:** proposed 2026-12-29. Supersedes the current `demo/avro-redaction/` shape added in 9a9a625.
Design was settled in the 2026-12-29 evaluation (direction flip, subject targeting, decode tool,
`SchemaRegistryValidate` removal); this plan is the execution.
Amended 2026-12-29 (owner): demo schema improvement added as its own task — money in minor units,
card expiry as a logical date.
Amended 2026-12-29 (owner): extra task T5 — showcase masking of the logical-date expiry.

**Goal.** Re-aim `demo/avro-redaction/` at the use case the plugin is actually built for: the topic holds
**pristine** payment records and redaction happens **on the fetch path**, shown for **one designated
consumer subject** (a SCRAM user `analytics`), with the consumer **decoding the Avro back to text** instead
of staring at mojibake. The demo schema is improved in the same pass: `amount` becomes integer minor units
(no floating-point money) and the card gains an expiry date — a logical date, initially **unmasked**,
with masking of it showcased in T5.
As part of the same rewrite, drop the redundant `SchemaRegistryValidate` from the `Chain` (Deframe
enforces conformance at the head; see Settled decision 3).

**Non-goals.**

- **No deny-list masking** ("everyone except the privileged subject"). `when.clientSubject` matches
  positively only (`withName` / `withNameIn` / `withNameMatching` in `manipulation-filter`'s
  `SubjectMatch`; no negation). The demo shows an allow-list — this consumer gets the redacted view —
  and must not overclaim a deny-by-default posture. If a deny-list ever becomes required, that is a
  filter feature, not a demo tweak.
- **No revival of INTO_CLUSTER masking here.** INTO_CLUSTER masking loses its only showcase with this
  flip (owner accepted this 2026-12-29). The mechanism is unchanged and covered by `manipulation-avro-redaction`
  tests and the ordering sibling demos; we do not keep a second scenario just to re-show it.
- **No authentication for other demos.** The SASL listener and SCRAM users are additive, unused by every
  other scenario, and the registry is untouched.
- **No Protobuf in the decode tool** (the tool is structured so `decode-protobuf` can join later).
- **No logical types beyond `date`** in the fixtures. The rig tool gains `date` support because this task
  requires it; the pre-existing exclusion of `bytes`/`fixed` logical types (e.g. `decimal`, `withBase64`
  positions) stands — those stay exercised in the module's unit tests, not re-demoed.
- **No changes to reactor modules** — no SPI, filter, plugin or proxy changes. `demo/` only.
- **No mTLS/PKI in the plan** — recorded as the fallback route (Risks), not as work.

## Settled decisions (verified 2026-12-29)

1. **Direction flip, unconditionally, in all four configs** (`proxy-config.yaml` and the three broken
   variants): `when: { direction: OUT_OF_CLUSTER }`. Produce stores pristine records; fetch redacts.
   With the flip, bypassing the proxy on the produce side (`localhost:9092`) no longer defeats the redaction
   for proxied consumers — the `pay-direct` record is masked identically for `analytics`. That is the
   stronger story and the reason for the demo's existence.
2. **Subject targeting via SASL passthrough inspection, not mTLS.** The broker gains a `SASL_PLAINTEXT`
   listener (`:9093`) next to the existing PLAINTEXT one, mechanism SCRAM-SHA-512, two users (`analytics`,
   `fraud-investigator`). The demo proxy's Chain gains a `SaslInspection` filter **ahead of**
   `RecordManipulation` (new rig dependency `io.kroxylicious:kroxylicious-sasl-inspection:0.25.1` — exact
   kroxylicious pin, on Central; must be on the rig classpath or the proxy dies with
   "Unknown plugin instance"). Default subject builder (`User(saslAuthorizedId)`) is enough; matched via:

   ```yaml
   when:
     direction: OUT_OF_CLUSTER
     clientSubject:
       containsPrincipal:
         withType: io.kroxylicious.proxy.authentication.User
         withName: analytics
   ```

   Why not mTLS: no new dependency (transport subject builder is built into the runtime) and so no extra
   filter, but it needs a throwaway CA + server cert + per-client certs, cert plumbing into the console
   consumer, and it demonstrates certificate identity rather than the Kafka-native ACL mental model.
   Why not PLAIN: `SaslInspection` disables PLAIN by default (plaintext passwords in proxy memory); SCRAM
   needs no JAAS files (secrets live in broker metadata). Why this route at all over "mask for everyone":
   per-consumer views are the production use case.
   Anonymous consumers and `fraud-investigator` see raw data — inherent to positive matching; the demo
   documents it as such, it is not a bug to fix.
3. **`SchemaRegistryValidate` removed from the `Chain`** — all four configs become
   `Deframe → AvroRedaction`. Deframe's Javadoc: a payload not conforming to its schema fails the member as
   `SchemaConformanceException` at the head (screening-free pipelines are explicitly supported), so
   `SchemaRegistryValidate` re-checks the one thing the head just enforced — and as the owner noted,
   validation belongs INTO_CLUSTER anyway. The conformance-then-destroy ordering lesson lives on in
   `demo/avro-domain-validation` (referenced from the README), and Part 4 of the current walkthrough
   ("ordering: conformance before masking") is retired, not reworked.
4. **Real decoding in the consumer, via a new rig tool verb — not the console consumer.**
   `kafka-console-consumer --property value.deserializer=…` was evaluated and rejected: the apache/kafka
   image ships **no Avro serde**; the class must be `podman cp`'d into `/opt/kafka/libs` of every fresh
   container (version-shadowing risk against the container's clients), output is one-line `toString()`,
   and there is no fallback for the deliberately-broken fixtures that Parts 4–5 exist to show.
   Instead, `SendRecord.java` gains two verbs:
   - `consume --bootstrap H:PORT [--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config '…'] --registry-url URL --topic T [--max-records N] [--timeout-ms M]`
     — subscribe from earliest; per record: strip the Confluent frame, fetch the schema **by id** from
     `$REGISTRY_URL/schemas/ids/{id}` (Confluent: yes; Apicurio ccompat: verify at bring-up),
     `GenericDatumReader`, pretty-print as JSON via `JsonEncoder`. Undecodable members print a labelled
     hex/ASCII fallback; partition-level `respond` failures (KIP-467, the fetch-path twin of the KIP-467
     produce short-circuit already used for Parts 5b/5c) surface as a `FAILED` line naming the offset.
   - `decode-avro --schema FILE.avsc|--registry-url URL --schema-id N --frame-file F` — offline decode
     for symmetry with `encode-avro` (useful in Part 1).
   No new Maven dependencies (avro and kafka-clients are already on the rig classpath). kcat rejected
   (new system dependency). T1 lands with logical dates printing as raw epochDay ints; the schema task
   (T3) upgrades the decoder to ISO dates.
5. **README is rewritten in the same change** (AGENTS.md: README trails code or it's a bug). Keep the
   existing skeleton and section order; walkthrough rewritten end-to-end. `demo/README.md` index lines
   updated in the same PRs.
6. **Schema: no floating-point money; expiry as a logical date.** The rig already restricts fixtures to
   plain primitives because its encoder can't emit logical types — so the schema task also lifts exactly
   one restriction, `logicalType: date`, end to end in the rig tool:
   - `amount`: `double` → `long`, integer **minor currency units** (e.g. cents); field name kept, doc
     states the unit and an example (`12050` == 120.50). Fixtures become `12050` / `4200`. Rejected:
     `bytes` + `decimal` logical type — viable once logical-type support exists, but it drags
     precision/scale attributes and `BigDecimal` handling into a demo whose mask paths never touch
     `amount`; revisit only if the schema is ever copied as a production template. Rejected: `int`
     (too narrow).
   - Card gains `expiry`: `{ "type": "int", "logicalType": "date" }`, holding the **last day of the
     expiry month** (`2029-12-31`) — a logical date is what an expiry maps to cleanly, and it exercises a
     real logical type in a masked record. It ships **unmasked** in the base scenario (it is the one
     unselected card field; unselected-position showcase). T5 then adds it to the masks as the
     logical-date redaction showcase; see the task list.
   - Rig tool changes (T3, building on T1): `encode-avro`'s strict JSON→Avro converter learns
     `logicalType: date` (ISO-8601 `yyyy-MM-dd` string → `LocalDate.toEpochDay`, path-carrying errors like
     the rest of its strict converter); the `consume` decoder registers
     `TimeConversions.DateConversion` on its `GenericData` so pretty-printed output shows ISO dates
     (`GenericData.addLogicalTypeConversion`, verified present in avro 1.12.2).
   - Fixtures and `proxy-config.coercion-failure.yaml` updated: `/amount`'s replacement can never coerce
     to a `long` (e.g. the string `not-a-number`); the comment blocks and `README.md` Part 5c wording
     (`cannot be coerced to long`) follow. Stale fixture values (`120.5`, `"amount": 42`) grepped for
     at implementation time.
   - README lines that call the fixtures "plain primitives" are reworded: exactly one logical type,
     `date`, is in play; the `bytes`/`fixed` exclusion stands (non-goal above).

## Module impact

No reactor module changes; no API/SPI/docs contract changes (`docs/_modules/ref-when.adoc` already
documents `clientSubject`). Files touched, by task:

- T1: `demo/rig/send/SendRecord.java`, `demo/rig/record`, `demo/rig/README.md` (layout listing only).
- T2: `demo/rig/lib.sh`, `demo/rig/up.sh` (SASL_PLAINTEXT listener `:9093` next to PLAINTEXT `:9092`;
  idempotent SCRAM user bootstrap via `kafka-configs --alter --entity-type users`), `demo/rig/send/SendRecord.java`
  (`--sasl-*` options for `send` and `consume`), `demo/rig/README.md` (ports/threat model), `demo/rig/pom.xml`
  (+1 dependency).
- T3: `demo/avro-redaction/schemas/payment.avsc`, `demo/avro-redaction/records/*.json`,
  `demo/avro-redaction/proxy-config.coercion-failure.yaml`, `demo/rig/send/SendRecord.java` (logical-type support),
  `demo/avro-redaction/README.md` (targeted line edits: fixtures table, Part 5c, "plain primitives" bullet,
  threat-model fixture rows — the expiry is dummy fixture data like the test PANs) — the end-to-end
  rewrite stays in T4.
- T4: `demo/avro-redaction/proxy-config*.yaml` (×4), `demo/avro-redaction/README.md`, `demo/README.md`.
- T5: `demo/avro-redaction/proxy-config*.yaml` (×4, one mask appended each), `demo/avro-redaction/README.md`
  (surgical line edits only).

## Task breakdown (one PR each)

1. **Rig decode tool** — the `consume` and `decode-avro` verbs above, wrapper script update, rig README
   layout line. Independently useful; lands with no scenario changes. Manual verification against the
   existing fixtures (encode → consume) under both registries.
2. **Rig SASL support** — `:9093` SCRAM listener, user bootstrap, `--sasl-*` client options, rig README
   (new port, demo credentials-in-repo row in the threat model, "no mitigation by design" wording),
   `demo/rig/pom.xml` (`kroxylicious-sasl-inspection:0.25.1`). Bring-up verification: produce/consume as
   both users, plus anonymous.
3. **Demo schema improvement** — Decision 6: `amount` to `long` minor units; card gains the unmasked
   logical-`date` `expiry`; rig tool `date` conversion both directions (encode strict, decode ISO);
   fixtures and `proxy-config.coercion-failure.yaml` updated; targeted README line edits so README matches
   the changed schema in the same PR (AGENTS.md). Lands before T4 — the README rewrite must document the
   final schema once, not be revisited.
4. **Demo rework** — flip all four configs to `OUT_OF_CLUSTER` with the `SaslInspection` filter and the
   `clientSubject` criterion (happy-path config), drop `SchemaRegistryValidate`, rewrite
   `demo/avro-redaction/README.md` end-to-end: pristine-in-topic story, two-consumer/two-view comparison as the
   centrepiece (`record consume --as analytics` vs `--as fraud-investigator`), failures on the fetch path
   (startup / poison / every record — how each surfaces to a consumer now), Part 4 retired, threat model
   gains the positive-match caveat and the "fetch-path redaction applies however the record arrived"
   change to the bypass row, requirements table, `See also` (drop `schema-registry-validate`, point
   ordering at `avro-domain-validation`). Update `demo/README.md` scenario lines.
5. **Showcase logical-date redaction** — add `expiry` to the masks to show the coercion engine's actual
   contract, which is wire-typed, not calendar-typed. **The mask literal is an epochDay int**:
   `- { path: $.card.expiry, with: 0 }` (`0` = 1970-01-01 — an unmistakable stand-in, never a plausible
   expiry). ISO strings are **rejected** for `int` positions by the coercion engine
   (`stringAndBooleanNeverCoerceToInt`; integer literals coerce into `logicalType: date` int positions,
   cf. `RedactionCoercionTest.integerCoercesToStampAndDayLogicalTypes`), so `with: "2029-12-31"` would fail
   every record at 5c-style coercion time — deliberately *not* how the demo shows this. Teaching points
   for the README: (a) the mask knows wire types, not calendars — dates are ints on the wire, and the
   stand-in's meaning is supplied by the position's logical type, not by the YAML literal; (b) the
   re-encoded record stays schema-valid under the same id with the stand-in in place; (c) the `consume`
   tool (T1/T3) renders it as `1970-01-01` — legible redaction, no epochDay parenthetical in prose beyond
   one callout box. Wiring: main `proxy-config.yaml` gains `expiry` as `masks[3]`; the three broken
   variants gain it appended **last** (`masks[4]` in `coercion-failure` — its failing `masks[3]` keeps
   the README's 5c story intact; `masks[3]` appended in `bad-base64` and `zero-candidates`, whose failure
   indices are `masks[0]`/binding-time and unaffected). `fraud-investigator` view shows the fixture date;
   `analytics` shows `1970-01-01`. Requirements table gains a row citing the coercion-table evidence
   (`RedactionCoercionTest#integerCoercesToStampAndDayLogicalTypes`). README line edits: Part 2/3 outputs
   table, masks comment header, the "positions the mask doesn't select" bullet (the unselected showcase
   is now carried by `id`/`amount`/`loyaltyTier`/`notes`/`meta` alone).
   Rejected: ISO-string coercion into date positions (engine is wire-typed; would be new module behaviour,
   and coercion is deliberately wire-level); per-module logical-date awareness for mask literals (out of
   scope, and it would hide exactly the wire-type contract the demo now shows); a separate fifth config
   file (unnecessary surface for one extra mask).
6. **Close out** — delete this plan; distil an ADR only if a durable pattern emerged (candidate: "rig demos
   may add broker listeners for subject-targeted scenarios" — decide then; one line in AGENTS.md at most).

T1 and T2 are independent; T3 requires T1 only (its decoder/decode path gets the ISO-date upgrade);
T4 requires T1–T3; T5 requires T3 and T4 (README lines are edited surgically after the rewrite; the
decode path must render the stand-in date); T6 requires T5.

## Acceptance criteria

- `record consume` as `analytics` prints pretty JSON: `number = 0000000000000000`, `cvv = 000`,
  `holder = ***`; `id`, `amount`, `loyaltyTier`, `notes`, `meta` unchanged; record still framed under the
  **same schema id**; as `fraud-investigator` the same fetch prints pristine values; as an anonymous
  (plaintext, no SASL) consumer, pristine values (no `clientSubject` match) — all three verified under
  **both** registries.
- The `pay-direct` record (produced via `:9092`, bypassing the proxy) is **masked** for `analytics`.
- `ord-raw` (non-conformant bytes under the id) fails the fetch partition with a hard error and the mask
  never runs; the proxy log names a conformance failure, not a mask failure.
- 5a (bad base64) still dies at startup; 5b poisons at the first record and fails identically on the second
  (cached per `(schemaId, flavor)`); 5c fails the record with a partition error the consumer sees; no
  half-masked member crosses in any of them.
- Tombstone passes through uninspected.
- `git diff` touches only `demo/` and `dev/plans/`.
- Schema: `amount` is a `long` of minor units in `payment.avsc` and both fixtures (`12050`, `4200`); the
  Card record carries `expiry` as `logicalType: date` (last day of the expiry month); through T4 it is not
  among the masks (T5 adds it, below); `consume` prints ISO dates (`"2029-12-31"`), not epochDay ints;
  `payment-valid.json` re-encodes to schema-valid bytes against the registered id.
- 5c's log line names `cannot be coerced to long` at locator `/amount`.
- T5: `analytics` sees `"expiry": "1970-01-01"`; `fraud-investigator` sees the fixture's date; the record
  re-encodes schema-valid under the same id; in `coercion-failure` the failing entry is still `masks[3]`;
  in `zero-candidates` the poisoned entry is still `masks[0]`; in `bad-base64` detection is still at
  binding time.
- Walkthrough README keeps the AGENTS.md section order; threat model carries the trusted/untrusted split,
  the positive-match caveat, and the updated bypass row; length no greater than the current file.
- Failure messages name positions, never values.

## Risks

- **Unverifiable in the environment where this plan was written (no podman).** Bring-up must confirm:
  the apache/kafka env vars for the extra SCRAM listener; idempotence of the `kafka-configs` user bootstrap;
  Apicurio ccompat's `GET /schemas/ids/{id}`; the exact client-visible exception for KIP-467 fetch
  recordErrors (expected: `InvalidRecordException` naming the position/offset — T1 must not depend on the
  specific type, just print `FAILED` and the message).
  **[T2, checked offline: the image's built-in `server.properties` binds `CONTROLLER://:9093`, so a SASL
  listener cannot take :9093 as planned without moving the controller — the rig passes an explicit listener
  config instead (`KAFKA_LISTENERS=PLAINTEXT://:9092,SASL_PLAINTEXT://:9093,CONTROLLER://:9094`, plus
  `KAFKA_ADVERTISED_LISTENERS`, `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`, `KAFKA_CONTROLLER_LISTENER_NAMES`,
  `KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094`, `KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT`,
  `KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512` and the single-broker replication-factor overrides) and
  leaves `CLUSTER_ID` to the image's built-in default. Overriding any `KAFKA_*` means the built-in config
  is not used, so every required setting is supplied explicitly. A broker container created before this
  change has no :9093 and is rejected loudly by `up.sh` (not silently reused) — `demo/rig/down.sh` or
  `--fresh` recreates it. `kafka-configs --alter --entity-type users --add-config 'SCRAM-SHA-512=[password=...]'`
  is the documented SCRAM bootstrap; re-applying rewrites the same dynamic config (idempotent).]**
  **[T2, bring-up 2026-12-29 (podman available): one env var was still missing — the image's
  `/etc/kafka/docker/configure` runs under `set -o nounset` and requires `KAFKA_OPTS` as soon as an
  advertised listener is SASL; unset, the container dies with the cryptic `configure: line 18: !1:
  unbound variable`. It must name a JAAS file carrying a `KafkaServer` entry, or the SASL listener cannot
  start. `up.sh` now generates a dummy `work/kafka_server_jaas.conf` (mounted read-only at
  `/etc/kafka/secrets/`) and passes `KAFKA_OPTS` — the entry is a formality for SCRAM: the server
  authenticates clients against broker metadata (the bootstrapped users), the inter-broker listener is
  PLAINTEXT, and nothing ever reads the dummy credentials. Verified: broker starts, SCRAM round-trips on
  :9093 for both users. Bring-up also ran inside an osbx sandbox, whose pasta netns cannot reach
  host-bound ports (localhost in the sandbox is not the host's localhost), so `--network host` containers
  are unreachable from where the proxy and record tool run; the rig gained `RIG_NETWORK_MODE`
  (default `host`) — sandbox runs export `RIG_NETWORK_MODE=container:<the-sandbox-container>` and the
  rig's containers then share the sandbox's netns. A broker already running under a different mode is
  rejected loudly, like the pre-SASL broker before it.]**
  **[T1, checked offline: kafka-clients 4.3.1 has no fetch-path reference to `InvalidRecordException` at
  all. Partition-level fetch errors reach the fetch collector's `handleInitializeErrors`; named branches
  cover NOT_LEADER_OR_FOLLOWER / REPLICA_NOT_AVAILABLE / KAFKA_STORAGE_ERROR / FENCED_LEADER_EPOCH /
  OFFSET_NOT_AVAILABLE / UNKNOWN_TOPIC_* / INCONSISTENT_TOPIC_ID / OFFSET_OUT_OF_RANGE /
  TOPIC_AUTHORIZATION_FAILED / UNKNOWN_LEADER_EPOCH / UNKNOWN_SERVER_ERROR / CORRUPT_MESSAGE, and any
  other code (e.g. INVALID_RECORD) hits the fallback branch, which throws `IllegalStateException` naming
  the offset (`Unexpected error code %d while fetching offset %d from %s`); CORRUPT_MESSAGE throws
  `KafkaException` naming it too. `poll()` therefore throws a `RuntimeException` whose message carries the
  offset — what `consume` prints. Bring-up confirms which class arrives; the tool does not depend on the
  type. Apicurio documents full support for `GET /schemas/ids/{id}` on ccompat v7 (self-contained schemas
  return as-is).]**
- **SCRAM-through-the-proxy** is known-good upstream (kroxylicious system tests) but unverified here; if it
  fails at bring-up, the fallback is mTLS at the gateway + `DefaultTransportSubjectBuilderService`
  (built into the runtime; no new dependency; heavier PKI). That is a plan amendment in the executing PR,
  not a silent pivot.
- **Logical-date handling in the rig tool.** `encode-avro` must reject non-ISO-date strings with a
  path-carrying error (it is a strict converter by design), and the `consume` decoder's ISO rendering
  depends on `GenericData.addLogicalTypeConversion(new TimeConversions.DateConversion())` (verified
  present in avro 1.12.2) plus `JsonEncoder` honouring conversions; if the printed form breaks, print the
  raw epochDay and record the deviation — the schema change does not depend on pretty dates.
  **[T3, checked offline: avro 1.12.2's `JsonEncoder` ignores logical types entirely — with
  `TimeConversions.DateConversion` registered on the shared `GenericData` the datum is a `LocalDate` but
  the printed form is still the raw epoch day, and the fast-reader path is order-sensitive (a read before
  registration permanently yields raw ints). The decoder therefore renders the pretty-print itself — a
  `(schema, datum) → JsonNode` walk driven by a logical-type dispatch table: ISO-8601 output for every
  int/long/string-backed logical type (`date`, `time-*`, `timestamp-*`, `local-timestamp-*`, `uuid`) and
  Base64 for `bytes`/`fixed`; unknown or bytes/fixed-backed logical types (`decimal`, `duration`) fall
  through to the raw wire rendering on decode and are refused with a path-carrying error on encode; no
  conversion registration, so output is order-insensitive. ISO rendering verified by offline encode→decode
  round-trips of the whole supported family; fixtures remain `date`-only as planned.]**
- **`SaslInspection` on the rig classpath** — anything missed there is `Unknown plugin instance` at startup,
  which `up.sh` already turns into a pointed error.
- **Fetch-path cost** (re-decode per poll per consumer) is noted in the README's deliberate-limitations
  section; not a blocker.
- **Positive-match caveat** — reviewers must not "fix" the demo into overclaiming deny-by-default
  redaction.
  **[T4, checked offline: the four configs now front `localhost:9093` (the SASL listener), not 9092 —
  verified against kafka 4.3.1 bytecode that SASL is unworkable on the PLAINTEXT listener the config used to
  target: on a PLAINTEXT channel an SaslHandshake request reaches `KafkaApis.handleSaslHandshakeRequest`,
  which always answers ILLEGAL_SASL_STATE (the network layer consumes SASL frames only on SASL channels),
  and pre-authentication requests on a SASL channel never reach `KafkaApis` at all (channel not READY).
  So SCRAM-through-proxy forced the gateway's target to :9093, which in turn means an anonymous
  (PLAINTEXT, no SASL) client cannot traverse the proxy at all — the acceptance criterion's anonymous leg
  is documented as the direct `:9092` path (pristine, by construction) rather than as a through-proxy
  no-match; through the proxy there is no anonymous leg to run. Producer and consumer SCRAM clients are
  exercised via `--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config` on `record send`/`record consume`.
  Fetch-path `respond` rewrites the failed partition to `records=null` + INVALID_RECORD (code 87,
  confirmed in kafka-clients 4.3.1 bytecode: `FetchCollector.handleInitializeErrors` falls through to
  IllegalStateException for unlisted codes), so `consume` prints a `FAILED` line naming the offset; failure
  ordering in the walkthrough keeps the non-conformant fixture last because it bricks the partition for
  everyone. Offline verification only (no Podman in the authoring session): the four configs deserialize
  against the project's own config records (direction, clientSubject, masks, Deframe/AvroRedaction chain); the
  walkthrough's produce/consume flows and the log-line expectations are unverified — bring-up on both
  registries is outstanding and may amend this note.]**
  **[T4, bring-up 2026-12-29 (podman available, both registries): the whole walkthrough passes under
  Apicurio ccompat and Confluent alike — the three views (analytics masked, fraud-investigator pristine,
  direct :9092 pristine), `pay-direct` masked on fetch, the tombstone, `decode-avro` by file and by
  registry id, and Parts 4a–4d with the predicted signatures (4a `masks[0].withBase64 is not valid base64`
  at startup; 4b `masks[0] (path '$.card.pan') … the artifact is poisoned`; 4c
  `mask '$.amount' at '/amount': the configured replacement cannot be coerced to long`; 4d
  `SchemaConformanceException: decode at /: payload failed to decode`, mask never run). SCRAM-through-the-proxy
  works — no mTLS fallback needed. Apicurio ccompat's `GET /schemas/ids/{id}` works as predicted. The KIP-467
  fetch error arrives exactly as the offline check said: `IllegalStateException: Unexpected error code 87
  while fetching at offset N`. Two README lines were corrected after observation, both in Part 4: (a) 4c's
  log line names the mask path `$.amount` and the locator `/amount`, never the config index — only the 4b
  poison error names `masks[N]` — so the README now attributes the index to the config file, not the log;
  (b) "bricks the partition for every later consume" was an overclaim: only the matched subject's fetch
  fails (the chain never runs for unmatched subjects — `fraud-investigator` kept reading while `analytics`
  was bricked), so Part 4 now states the per-subject blast radius. Part 5's off-script claims were spot-checked
  too (subtree replacement incl. `expiry: 0`, null into the notes union, enum symbol, no-op map key).]**
