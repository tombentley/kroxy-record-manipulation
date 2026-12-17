# 0006. Configuration is strict: nothing is accepted and then ignored

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10 – 2026-12-15)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §3.4, §4.6, P6, P9;
`dev/plans/2026-12-schema-registry-enforcer.md` §1.1 (deleted; see git history)

## Context

The investigation code compiled batch edits and then dropped them on the floor, and had
required-but-unused config. A Proxy User has to be able to trust that what they configured is what
runs.

## Decision

- **Strict binding.** An unknown key fails startup. A renamed key's old spelling fails rather than
  being aliased, and there are no compatibility shims while nothing is frozen.
- **Wired or rejected.** Every configured item either takes effect or is rejected at startup. This
  covers batch edits (`compressionType`, `shiftTimestampBy`), the `onError` direction matrix,
  drop × produce, and header targets (exact names only).
- **Startup resolution.** Every referenced plugin is resolved and type-checked for its scope at
  startup (e.g. `ApplyTo.via` must be a `PayloadTransformService`). Nothing is resolved at record
  time.
- **One spelling per kind of value, matching the proxy.**
  - Durations are `Duration`-typed keys without unit suffixes, in the proxy's compact form (`5m`,
    `2s`): `requestTimeout`, not `requestTimeoutMs`. ISO-8601 is rejected.
  - Byte sizes use compact binary spellings (`512Ki`, `64Mi`, `1Gi`).
  - Compression types use Kafka's spellings, with an explicit `preserve`.
- An absent `config:` binds as `null`; a plugin that takes no configuration accepts `null`.

## Consequences

- Renames are hard breaks until the freezing release (ADR 0008) and go into the release notes.
- The wider naming norms for policy keys, enum casing and similar axes are still open (#19). Member
  selection is settled separately (ADR 0010).
