# 0009. Sealed `TransformException` hierarchy; categorisation survives nesting

Status: Accepted
Date: 2026-12-17 (decided 2026-12-14 – 2026-12-15)
Origin: `dev/plans/2026-12-schema-registry-enforcer.md` H1/T9; `dev/plans/2026-12-spi-redesign.md` S2a,
S-B, S4 (deleted; see git history); `7898bb9`, `afb846f`

## Context

Failures were categorised by a `Category` enum (`PERMANENT`/`DEPENDENCY`) plus factories. Plugins
could not add structure, and `ApplyTo` flattened every nested payload-scope failure to permanent. As
a result, a payload plugin that hit a sick dependency was reported to clients as a bad record.

## Decision

- `TransformException` is `abstract sealed` and permits exactly two cases,
  `PermanentTransformException` (the record is at fault) and `TemporaryTransformException` (a
  dependency is at fault). Both are `non-sealed`, so plugins subclass them for structure (e.g.
  `RegistryUnavailableException extends TemporaryTransformException`).
- **The type is the categorisation.** `Category`, `category()` and the factories are gone. The
  metric label is `category=permanent|temporary`.
- **Categorisation survives nesting.** A payload-scope step signals its category by throwing either
  case (or a subclass). `ApplyTo` and `Chain` preserve the case and wrap it with attribution. Any
  other exception type becomes permanent, exactly as at record scope.
- Under `respond`: permanent ⇒ `INVALID_RECORD`, temporary ⇒ `UNKNOWN_SERVER_ERROR` (ADR 0003).
  `OnError` with `on: permanent` does not absorb a nested temporary failure.
- Adding a third case is MAJOR-only. Subclassing a case is additive.

Rejected: renaming the category to `transient`; an enumerated cause taxonomy; keeping `dependency`
with a documented asymmetry.

## Consequences

- Retry and backoff become the filter's decision, by type, without plugin cooperation (#23). This
  ADR enables that work but does not deliver it.
- Recasting record-scope plugins as payload plugins no longer loses categorisation (relevant to
  ADR 0018 / #16).
