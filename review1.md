# Design Review — PR #13: Schema registry enforcer

Reviewed from a design point of view, ignoring Tom's review. The worktree used for this review is at `/tmp/shared/kroxy-pr13` (head `6f5edd5`). The new module was built and its tests run: 36 green. Several suspicions were verified empirically against the local Avro 1.12.2 and networknt json-schema-validator 1.5.9 jars. The plugin is deliberately minimal in features and that's fine — the question is whether it's in the best shape to accrete features later.

## Verdict

The split between named service (`SchemaRegistryClientFactory` → `SchemaRegistryClient`) and step (`SchemaRegistryEnforce`) is the right shape, the failure categorisation (permanent → `INVALID_RECORD`, dependency → `UNKNOWN_SERVER_ERROR`) is sound and end-to-end tested, and the docs/demo are unusually good for a new plugin. But there are four correctness/robustness issues worth fixing before more features pile on, and one config decision worth making deliberately now.

## Confirmed bugs / defects

1. **JSON schemas without `$schema` don't default to draft 2020-12 — they fail every record.** Both the class javadoc and `docs/proxy-user-reference.adoc` promise "defaulting to 2020-12", but `SchemaEntry.java:74` calls `SpecVersionDetector.detect(schemaNode)`, which throws `JsonSchemaException: '$schema' tag is not present` when the keyword is absent. The `catch (RuntimeException e)` at line 77 turns that into `RegistryUnavailableException` → dependency → retriable `UNKNOWN_SERVER_ERROR` for every record with that schema id, forever. Verified against networknt 1.5.9. Fix: `detectOptionalVersion(node, false).orElse(SpecVersion.VersionFlag.V202012)`. A schema without `$schema` is legal JSON Schema and will occur in the wild.

2. **Avro payloads with trailing garbage pass.** `checkAvro` (`SchemaRegistryEnforce.java:197`) never checks that the decoder consumed the whole payload — verified: a valid Widget payload + 10 trailing bytes decodes cleanly. Framing strictness is this plugin's entire reason to exist; reject instead. The JSON side has the same hole: `MAPPER.readTree(bytes)` silently accepts `{"a":1}garbage` and concatenated documents (verified). `DeserializationFeature.FAIL_ON_TRAILING_TOKENS` on the reader fixes the JSON side; for Avro, decode over an `InputStream`-backed decoder and assert the stream is fully consumed.

3. **A JSON Schema with an absolute `$ref` is fetched over HTTP at compile time, with no timeout and no allow-list.** networknt's default loader chain resolves remote refs — verified: the proxy makes an outbound request to a URL found inside a registry-served schema. Worse, it uses a raw `URLConnection` with no connect/read timeout, on the record path (see next section). A slow or black-holed URL can stall the produce pipeline indefinitely. At minimum document this; better, build the factory with `DisallowSchemaLoader` (or an allow-list mapper) unless remote refs are a deliberate feature.

4. **Javadoc misstates how Avro checking works.** "Avro payloads are decoded, not materialized: decoding discards values as it goes, so the check costs one decode pass per member" (`SchemaRegistryEnforce.java:73-76`) — `GenericDatumReader` builds a full `GenericRecord` object graph per record; nothing is discarded. The pass is unavoidable; the allocation may matter at throughput. Also, a new `GenericDatumReader` is allocated per record — cache it in `SchemaEntry` if you keep this approach.

## Design / evolution shape

**The `members`/`absent` schema is the one decision that's hard to change later.** Today:

```yaml
members: [value]   # flat list
absent: skip       # one scalar policy for both members
```

The likely first feature requests — per-member `absent` (`key: fail`, `value: skip`), warn-only/shadow mode (`onNonConform: pass`), or different handling for unsupported types (`onUnsupported: pass`) — don't fit the flat shape. Adding new flat keys later works but leaves a wart; restructuring `absent` to scalar-or-map needs a custom deserializer. Since this PR is where the config is born, decide now whether `members` becomes a list of objects (`members: [{member: value, absent: fail}]`) or whether you consciously accept "additive wart keys later". Either is defensible; silent drift isn't. Everything else about the config evolves additively: named services give you multi-registry for free; auth grows flat keys (`bearerToken`, `headers`) if you accept the style, or a nested `auth:` block if you'd rather bite now; `requestTimeoutMs`/`negativeCacheTtlMs`/`maxCacheEntries` units are consistent. Unsupported schema types and non-conformance are hard-fail-only — fine and documented fail-closed, but write the docs so a future `onUnsupported` knob is a pure addition.

**Blocking HTTP + compile on the assembly thread.** Steps are invoked synchronously on the engine's assembly executor; the SPI explicitly says slow work belongs on your own executor with a returned stage. On a cache miss (or during an outage, when nothing is cached), `check()` → `schemaForId()` → `http.send(...)` blocks that thread up to `requestTimeoutMs`, and JSON-schema compilation with a remote `$ref` can block much longer (bug 3). There is also no in-flight coalescing: N concurrent records referencing the same uncached id fire N fetches and N compiles (validator compilation is the expensive part). For a produce-path gate this will hurt exactly when the registry is sick. The fix is mechanical: an internal executor, a per-id `CompletableFuture` in the cache map, and complete the returned stage when the fetch finishes. Even a double-checked `synchronized` around the fetch would stop the stampede.

**Failure categorisation for registry-held-but-broken schemas.** Unparseable/uncompilable schema content (and, awkwardly, a `$schema` IRI networknt doesn't recognise, e.g. `draft/07/schema#` rather than `http://json-schema.org/draft-07/schema#`) is classified `dependency` → `UNKNOWN_SERVER_ERROR`. Retrying can never help until the registry content changes, so producers will retry-storm; `INVALID_RECORD` would be the honest signal. Admittedly neither bucket fits cleanly — worth an explicit decision and a doc note either way, because with `onError: respond` the difference between "your record is bad" and "we can't check your record" is the whole Proxy User story.

**Smaller items:**

- `SchemaRegistryClient.java:53`: hard-coded 5s connect timeout > default 2s request timeout, not configurable; on a black-holed host the request timeout arguably governs the exchange, but the asymmetry is confusing. Make it explicit or align it.
- `url` validation accepts query/fragment/userinfo (`...?x=y/schemas/ids/1` silently breaks; userinfo throws an opaque `RegistryUnavailableException`). Reject both, and consider documenting/testing the base-path prefix case, which the trimming logic does support.
- Negative-cache entries count toward `maxCacheEntries` and can evict positive entries — fine, but note it.
- `SchemaRegistryClient.close()` is a documented no-op — correct; keep the javadoc.
- No subject/topic awareness is honestly documented (steps genuinely can't see the topic today — `BatchView` carries none), so id-only enforcement is a fair v1.
- Plaintext `basicAuthUserInfo` in config: no secret-resolution surface exists in this project, so nothing to reuse; at least flag in docs that this file needs protecting, as Kroxylicious will gain one eventually.
- No per-plugin metrics beyond the engine's `errorsCounter{category}` (which you do get for free). Cache hits/misses and fetch failures would be useful once it's in production — fine to defer.

## Testing

Good bones: framing, categorisation, negative-cache TTL, LRU eviction, ServiceLoader registration, error-message assertions, an IT that proves both `INVALID_RECORD` and `UNKNOWN_SERVER_ERROR` end-to-end under produce `respond`, plus a genuinely runnable demo. That's more than most new plugins ship with.

Missing, roughly in priority order:

1. **`SchemaRegistryClientFactory` has zero tests.** Every validation branch — bad scheme, missing host, `requestTimeoutMs <= 0`, `maxCacheEntries < 1`, `negativeCacheTtlMs < 0`, blank `basicAuthUserInfo` — is untested. It's the Proxy User-facing config surface; this is the biggest gap.
2. **The `$schema`-absent bug (issue 1)** — no test registers a schema without `$schema`, which is also why the documented default doesn't exist. A table test over all five supported dialect IRIs would pin this down cheaply.
3. **Trailing-garbage rejection** for Avro and JSON (after fixing issue 2).
4. **Connection-level registry failure** (connection refused, not just HTTP 500) and a **request-timeout** path → `RegistryUnavailableException`. The IT only covers 500.
5. **Remote-`$ref` behaviour** — whatever you decide (allow-list or disallow), pin it with a `MockRegistry`-served external ref test.
6. **IT gaps**: a batch with one conforming and one non-conforming record to assert the KIP-467 `recordErrors` index; `members: [key]` end-to-end (unit-covered only); tombstone + `absent: fail` end-to-end rejection.
7. **Client details**: `negativeCacheTtlMs: 0` (disabled), TTL expiry refetch, base-path URL, and a concurrency smoke test for `schemaForId` (this matters more once fetches are coalesced).
8. JSON schema dialect without `$schema`, and an unrecognised dialect IRI — pin whichever behaviour you choose for issue 1's fix and for non-known `$schema` values.

Nothing about `ServiceRegistrationTest` or the mock registries needs to change — the in-process HTTP mock with request counting is exactly the right approach, and avoiding Docker keeps the unit suite fast.

## Bottom line

Best-shaped for evolution where you'd most expect a v1 to fall over — the service/step split, category-aware failures, and honest docs are all good. Before it accrues features I'd want: the `$schema` default fixed, trailing-garbage strictness, blocking/coalesced fetch off the assembly thread, and a conscious call on `members`/`absent`. Testing is adequate for a minimal plugin but under-covers the config validation surface and is missing the tests that would have caught bugs 1–2.
