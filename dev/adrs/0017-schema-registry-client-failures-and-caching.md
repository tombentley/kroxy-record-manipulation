# 0017. Schema registry client: content vs transport failures, poison caching, no remote `$ref`

Status: Accepted
Date: 2026-12-17 (decided 2026-12-14 – 2026-12-16)
Origin: `dev/plans/2026-12-schema-registry-enforcer.md` D1–D4, D6, R1–R8;
`dev/plans/2026-12-schema-registry-enforcer-revised-spi.md` V2–V6 (deleted; see git history);
`aa2f73f` … `1d1a5a5`, `f9254b1`

## Context

The first version of the schema-registry enforcer:
- treated broken registry content as retriable;
- fetched and compiled schemas with blocking calls on the assembly thread, with no coalescing;
- failed every record for a schema without `$schema`;
- accepted trailing garbage;
- resolved remote `$ref`s over HTTP from the record path, with no timeout or allow-list.

## Decision

- **Failure categories** (ADR 0009):
  - **Content** failures are permanent (`RegistryContentException`): body not JSON, missing schema,
    unparseable or uncompilable schema, any non-404 4xx (including 401/403), and unexpected
    compiler/fetch errors (including `StackOverflowError`).
  - **Transport** failures (connect, timeout, I/O, 5xx) are temporary (`RegistryUnavailableException`).
  - A 404 is permanent (`SchemaNotFoundException`).
- **Caching.**
  - Compiled entries are cached with no TTL (ids are immutable), bounded by an LRU
    (`maxCacheEntries`).
  - 404s are negatively cached for `negativeCacheTtl`, and content failures are poison-cached for the
    same TTL. Both count toward `maxCacheEntries`; `0s` disables them.
- **Never block the assembly thread.** Fetching and compiling run on the client's internal executor,
  with one `CompletableFuture` per id: N concurrent records on a cold id cause one fetch and one
  compile. A `synchronized` stopgap was rejected.
- **JSON Schema.**
  - A schema without `$schema` defaults to 2020-12; an unrecognised `$schema` is a content failure.
  - Parsing is strict (no trailing tokens).
  - **Remote `$ref`s are never resolved** (no outbound request, ever): such schemas fail as content
    failures. This is a deliberate behaviour change. An allow-list is demand-gated (#22).
- **Avro.** A `GenericDatumReader` is never shared (it isn't thread-safe). Payloads must decode to
  exhaustion, and decoding is bounded by a per-record item budget.
- **Client config.** `requestTimeout` and `negativeCacheTtl` are Durations (ADR 0006). The connect
  timeout is derived from `requestTimeout`. `url` rejects query, fragment and userinfo but supports
  base-path prefixes (e.g. Apicurio ccompat `…/apis/ccompat/v7`). Basic auth is the only auth.

## Consequences

- A hot topic referencing an immutable-but-broken id costs one fetch per TTL, not one per record.
- Proxy Users see authentication misconfiguration as `INVALID_RECORD`, not as a retriable error. The
  Proxy User reference says so.
- Still open: a response-body size cap (#27), client/cache metrics (#21), per-format validator
  options (#20).
