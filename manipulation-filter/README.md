# manipulation-filter

The Kroxylicious filter plugin itself: intercepts produce requests and fetch/share-fetch responses, selects which
partitions each manipulation applies to, runs the record-axis fold, and owns selection, terminal error policy, the
inflight budget, services, metrics and the `ApplyTo` bridge.

## What this module does

`RecordManipulation` is a Kroxylicious `FilterFactory` plugin. At startup it parses the YAML configuration
(`manipulations`, `services`, `resourceControl`, `onError`, `windowSize`), compiles each manipulation into an
immutable `CompiledManipulation`, creates the named services, resolves every configured step by implementation name
through the proxy's plugin framework, and wires their close order (steps, then services, reverse creation order).
At run time it intercepts produce requests (`INTO_CLUSTER`) and fetch/share-fetch responses (`OUT_OF_CLUSTER`),
resolves topic ids to names where needed, applies **all** matching manipulations in order (batch edits compose
last-writer-wins per axis; step lists concatenate into one pipeline), transforms records through the engine,
and writes back / forwards per the terminal error policy.

## Public API

**Internal to this project.** Not covered by the SPI-compatibility policy; may change in any release. The
operator-facing identifier is the Kroxylicious plugin type name (`RecordManipulation`) — operators reference it
by implementation name in the proxy configuration, so renaming the class is a deployment break.
`ApplyTo` and `ConfiguredStep` are public by design (the former is a plugin operators configure, the latter is
part of the compiled manipulation); everything in `...filter.config` is the operator-facing config model as
records — binding rules are the proxy's strict parser, cross-field validation happens at startup.

Javadoc is the contract for the handful of public types (`ApplyTo`, `RecordManipulation`, `Init`); the fold and
the wiring are internal and carry comments, not API commitments.

## Requirements

| ID | Requirement (as built) | Evidence |
|---|---|---|
| FR-CFG-01 | Intercepts only produce requests and fetch/share-fetch responses; `manipulations` required; `onError` (filter-wide default `fail`); `windowSize` default 50, ≥ 1; `services`; `resourceControl`. | `RecordManipulationFilter`, `RecordManipulationConfig`; `RecordManipulationTest` |
| FR-CFG-02 | Manipulation selects by `direction`, optional `inTopic` (exactly one of `withName`/`withNameIn`/`withNameMatching`), optional `clientSubject.containsPrincipal` (`withType` + one name criterion); anonymous clients never match a principal criterion. | `When`, `TopicName`, `PrincipalMatch`, `SubjectMatch`; `principalMatcherIsTypeSensitive` |
| FR-CFG-03 | An unresolvable topic id leaves that topic untouched and counts `manipulation.name_mapping_failures{virtual_cluster,direction}`. | `RecordManipulationFilter` |
| FR-CFG-04 | All matching manipulations apply in order: batch edits last-writer-wins per axis; steps concatenate into one pipeline. | `RecordManipulationFilter#batchTransformFor`, `#pipelineOf` |
| FR-CFG-05 | Startup fails on unknown keys (the proxy's strict parser rejects them), `drop` with `INTO_CLUSTER`, sub-millisecond `shiftTimestampBy`, `windowSize` < 1, unknown or unconfigurable plugins, payload-scope plugins named in `steps` (rejected by `@PluginImplName(RecordTransformService.class)`), and duplicate service names. | `RecordManipulation#initialize`, `validateErrorPolicy`; `RecordManipulationTest`, `RecordManipulationConfigBindingTest` |
| FR-CFG-06 | Plugins are resolved by implementation name through the proxy's plugin framework at startup; `services` are created via `ServiceFactory` at startup and closed after the steps, in reverse order of creation. | `createServices`, `Init`; `PluginDiscoveryTest`, `InitTest` |
| FR-PIPE-01 | Every step runs on every matched record, in order, even after an earlier failure, seeing the folded pending outcome. | `RecordFold`; `RecordFoldTest` |
| FR-PIPE-02 | Edits compose key/value last-writer-wins, header patches in call order, later wholesale replacement superseding. | `RecordEdit#andThen` (`manipulation-records`) |
| FR-PIPE-03 | A step returning `StepEdit` for an incoming `StepFailure` absorbs it (first absorber wins); unabsorbed failures reach the terminal policy. | `RecordFold`; `firstAbsorberWins` |
| FR-PIPE-04 | A throw / exceptional stage / null result becomes a `StepFailure` with 0-based pipeline index and plugin name; non-`TransformException` causes are permanent. | `RecordFold`; `RecordFoldTest` |
| FR-PIPE-05 | A drop on `INTO_CLUSTER` fails the record permanently — rejected at startup, and the fold rejects a produce-side `RecordEdit.drop()` if one is constructed anyway. | `validateErrorPolicy`; `RecordFold` |
| FR-PIPE-06 | `StageInput` exposes topic, partition, subject, batch, wire record, pending outcome and `resolved()`, byte-identical to the encoder's output. | `StageInput`, `StageInputImpl`; `RecordEditParityTest` |
| FR-PIPE-07 | At most `windowSize` records per partition per transformation pass in flight; one slot per record across all steps. | `AsyncTransformDriver` (`manipulation-records`), `Init` |
| FR-ERR-01 | The terminal policy is the failing step's manipulation's `onError`, else the filter-wide default (`fail`). | `RecordFold#policyOf` |
| FR-ERR-02 | `fail` forwards nothing and writes back nothing; the proxy closes the connection. | `RecordManipulationFilter`; `FailClosedIT#failPolicyClosesTheConnectionAndForwardsNothing` |
| FR-ERR-03 | Produce `respond` short-circuits the request: guilty partitions get `INVALID_RECORD` + `recordErrors` (permanent) or `UNKNOWN_SERVER_ERROR` (temporary); non-guilty partitions get `INVALID_RECORD` if any failure was permanent, else `UNKNOWN_SERVER_ERROR`. | `ProduceShortCircuit#build` |
| FR-ERR-04 | Fetch/share-fetch `respond` rewrites only failed partitions (`records=null`, category error code); `drop` (fetch only) excises the record; `passthrough` forwards the untouched record, discarding earlier edits. | `RecordManipulationFilter#finishFetchStyleResponse`; `FetchSideIT` |
| FR-ERR-05 | Failures not attributable to a step (decode caps, engine errors) always behave as `fail`. | `terminalPolicyOf` |
| FR-ERR-06 | The permanent/temporary category survives step boundaries, `ApplyTo` and `Chain`, including subclasses. | `ApplyToTest`, `ChainTest` |
| FR-RES-01 | An estimated charge per matched message is reserved from the filter definition's `InflightBudget` before processing and released after forwarding, on every path; unmatched messages are never charged. | `withBudget`, `MessageCharge`; `unmatchedMessageIsNotCharged` |
| FR-PLG-01 | `ApplyTo` (record scope) applies one payload-scope `via` step to a `recordMember` with `onAbsentMember` `skip`/`fail`/`clear`. | `ApplyTo`, `ApplyToConfig` |
| NFR-SAFE-01 | Fail closed: nothing partly processed is emitted. | `RecordManipulationFilter`; `FailClosedIT` |
| NFR-SAFE-02 | `passthrough` is opt-in, never default; configuration errors fail startup. | `ErrorPolicy` (`config`); `operator-reference.adoc#startup-validation` |
| NFR-PERF-01 | Steps do not block the assembly thread; stages may complete on any thread and are marshalled back to the assembly executor. | `RecordManipulationFilter`; `TransformOptions#executor` |
| NFR-OBS-01 | Publishes `manipulation.records`, `manipulation.errors{policy,category}`, `manipulation.name_mapping_failures` (tagged `virtual_cluster`, `direction`) — no record content in tags. | `ManipulationMetrics` |
| NFR-OBS-02 | Every failure is logged at WARN with topic, partition, direction, policy, category, stepIndex and plugin. | `reportFailure` |

*Corrected wordings:* FR-CFG-05's "unknown keys rejected" is enforced by the proxy's configuration parser, not
code in this module — as documented in `operator-reference.adoc#startup-validation`. FR-CFG-06's "resolve plugins"
is delegated to the proxy's plugin framework; this module never implements discovery itself.
FR-RES-01's "charge" is an estimate with `compressionRatio` × `outputToInputSizeRatio` multipliers — a reservation,
not a heap quota. FR-PIPE-07 is per transformation pass (per partition per message), not a pipeline-global bound.

## Threat model

**Trusted:** the operator (configuration file, plugin selection, credentials in it) and the proxy runtime.
**Semi-trusted:** plugin jars — in-process, full privileges; the filter cannot contain them. **Untrusted:** Kafka
clients and brokers (messages, principals, topic ids), and everything downstream they touch.

| Threat | Mitigation |
|---|---|
| Hostile records (bombs, overlong batches) | Engine decode caps (`manipulation-records`) + estimated reservation gate before processing + window bound; failures fail closed |
| Client floods proxy exhausting memory | `InflightBudget` admission pauses socket reads (deferred-stage); oversized messages admitted only when the pool is idle; never drops data to shed load |
| Attacker triggers topic-id mapping failure to evade manipulation | Affected topics are left **untouched** (fail closed for enforcement is an operator choice — silently applying was judged worse) and the counter `manipulation.name_mapping_failures` increments |
| Plugin silently corrupts records (buggy step) | Pipeline attribution (step index + plugin name) in every failure log and metric label; terminal policy is explicit per manipulation; fail-closed default |
| Client-facing error side channels (what may leak in `recordErrors`) | KIP-467 `recordErrors` carry the failure *message* for permanent failures — plugin authors must never embed record bytes in messages; operator guidance documented in the plugin-author guide |
| Configuration injection / typo keys silently ignored | Strict bind: unknown keys fail startup; enums and durations parsed strictly; the filter refuses to run misconfigured |
| Anonymous / unauthenticated clients matching principal filters | `clientSubject` never matches anonymous clients; absence means "all clients" explicitly |
| Operator credentials in config (registry basic auth) | Plaintext in the file today — *no mitigation beyond file permissions*; documented loudly; Kroxylicious will gain a secret-resolution surface eventually |
| Metric label cardinality (topic names as tags) | Deliberately absent: tags are `virtual_cluster`, `direction`, `policy`, `category` only |
| Partially-transformed record forwarded on internal failure | Never: unattributable failures behave as `fail` (connection closed); fetch-side `respond` rewrites only guilty partitions and leaves siblings deliverable |
| `drop` on produce excising a client-visible record silently | Forbidden: rejected at startup (config) and at the fold (belt and braces) |
| `passthrough` masking data loss | Opt-in only; never the default; failures still logged and counted |

**Not a boundary:** plugins vs proxy — a plugin can do anything; the filter's job is narrowing *what the edit
surface can express* (offsets/producer state are not editable), not sandboxing code.
**Not a boundary:** the registry (via `ServiceFactory`) is reachable and stateful; outages surface as temporary
failures (`UNKNOWN_SERVER_ERROR`) — the filter does not hide them.

## Architecture and decisions

- **Compile once, at startup.** `Manipulation` records → `CompiledManipulation`; nothing is re-parsed per record.
- **Direct concatenation, no indirection layers.** All matching manipulations produce one batch transform (per
  `then.compressionType`/`then.shiftTimestampBy`, last-writer-wins per axis) and one record pipeline; per-record
  steps see the folded outcome of everything before them.
- **`ApplyTo` is the one seam between scopes.** A record-scope step applies one payload-scope plugin to one member;
  nested failures keep their permanent/temporary category (`ApplyTo.viaFailure` preserves the case; anything else
  is permanent). Keeps configuration flat; chains nest one level (`Chain` refuses nesting at startup).
- **Two scopes of error policy deliberately asymmetric.** `drop` exists only fetch-side; produce-side drops are
  rejected at startup *and* at the fold. `respond` short-circuits produce (broker never sees the request → no
  broker-side duplicates on client retry) and error-codes only guilty partitions fetch-side.
- **Everything un-attributable is `fail`.** Decode caps, engine errors, plugin bugs at the pipeline level: never
  `respond`/`passthrough` by default — closing the connection is the only safe ambient behaviour.
- **Fail-closed transaction of work per partition.** Each partition completes with transformed records *or* an
  error; unmatched partitions are never written back; `fail` policy writes nothing back at all.
- **Metrics through the micrometer global registry** (resolves via the proxy's registry at runtime), counters and
  gauges created per message are cheap — the registry caches by name and tags.
- **Budget before buffers.** `withBudget` reserves the saturating estimated charge before `bufferFactory` runs;
  grants marshal onto the assembly executor; the permit closes in `whenComplete` of the whole operation, including
  forwarding.
- **KIP-467-aware short circuit.** `recordErrors` name the offending position (0-based, wire order) — required for
  clients to re-drive only the poisoned records.

## Using it

Operators: [docs/operator-reference.adoc](../docs/operator-reference.adoc) is the configuration reference — schema,
selection semantics, error handling, resource control, metrics. Plugin authors: read
[docs/plugin-author-guide.adoc](../docs/plugin-author-guide.adoc) and the `spi.record` package documentation; this
module is not an API surface for them. This repo's own plugins (`manipulation-plugins`,
`manipulation-schema-registry`, `manipulation-format-json-jackson2`) are the worked examples.

## Testing

`RecordFoldTest`, `RecordManipulationFilterTest`, `RecordManipulationFilterErrorTest` (terminal policies,
fetch-side drop/respond, `firstAbsorberWins`), `RecordManipulationTest`, `PluginDiscoveryTest`,
`RecordManipulationConfigBindingTest` (binding strictness), `ApplyToTest`, `StageInputImplTest`, `MessageChargeTest`,
`BudgetThrottleTest`; end-to-end in `manipulation-it` (`JsonMaskIT`, `FailClosedIT`, `FetchSideIT`, `OrderingIT`,
`BudgetThrottleIT`, `SchemaRegistryEnforceIT`). Run `mvn verify -pl manipulation-filter` (ITs are skipped with
`-DskipITs`).

## See also

- [docs/operator-reference.adoc](../docs/operator-reference.adoc) — the operator's reference
- [docs/plugin-author-guide.adoc](../docs/plugin-author-guide.adoc) — plugin authoring
- `manipulation-records` — the engine this module drives
- `manipulation-spi` — the plugin contracts
- `manipulation-budget` — the permit pool charged in `withBudget`
