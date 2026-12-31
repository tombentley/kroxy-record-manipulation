# 0015. JSON format: Jackson 2, Jayway JsonPath, zjsonpatch; strict by default

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10 – 2026-12-16)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` P11, P12, §7 (deleted; see git history);
`9efefc8`, `50e72cd`, `f9254b1`

## Context

The first payload-scope plugins (property removal by JSONPath, RFC 6902 patch) needed a JSON tree
library, a JSONPath engine and a JSON Patch implementation, plus a position on lenient versus strict
parsing of payloads.

## Decision

- **Jackson 2.** The proxy classpath already carries it, and a second Jackson line isn't justified.
  Jackson 3 would be its own flavour module (ADR 0014).
- **JSONPath:** `com.jayway.jsonpath:json-path` (works directly on `JsonNode` via its Jackson
  provider). **JSON Patch:** `com.flipkart.zjsonpatch:zjsonpatch` in strict RFC 6902 mode (the
  sketched `jackson-jsonpatch` doesn't exist on Central). Both are unshaded third-party
  dependencies, listed in the Proxy User reference's installing section.
- **Strict payload parsing by default.** Trailing tokens, duplicate keys and non-UTF-8 input are
  rejected, and numbers are read exactly as `BigDecimal`. Proxy Users can override this per plugin
  via `readFeatures`/`deserializationFeatures`.
- **A carried tree is never mutated in place.** Change detection keeps an unchanged result
  reference-identical, preserving the splice path (ADR 0011).
- `JsonPropertyDeletion`: a path that matches nothing, or doesn't fit the document's shape, is a
  no-op, not an error. Only an unparseable payload fails the record. Paths must start with `$`;
  whole-document paths and negative indices are rejected at startup.
- `JsonPatchApplication`: the patch is configured as a YAML-native list of operations, not JSON embedded in
  a string, and is validated operation by operation at startup. A failing `test` or an unresolvable
  pointer fails the record.

## Consequences

- Making shape mismatches fail closed would be a one-line options change plus documentation and a
  test, if it's ever wanted.
- Any future JSON flavour must pass the same `PayloadCodecConformanceTest` kit.
