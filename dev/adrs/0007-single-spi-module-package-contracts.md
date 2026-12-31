# 0007. One SPI module; the covered contracts are packages

Status: Accepted (module map amended: `manipulation-records` was merged into `manipulation-core` in the payload-pipeline split (ADR 0029, 2026-12-30) and `manipulation-core` was renamed `manipulation-spi` (2026-12-31); the covered boundary additionally excludes `manipulation.spi.internal` — see `spi-compatibility.adoc` and ADR 0032; the decision otherwise unchanged)
Date: 2026-12-17 (decided 2026-12-14 – 2026-12-16)
Origin: `dev/plans/2026-12-spi-redesign.md` M1, S1 (deleted; see git history); `5ad782c`, `17900cf`,
`4e3f26a`, `415a674`

## Context

The payload-scope contract started as its own module (`manipulation-payload-spi`), giving two freeze
units, two japicmp targets and no natural home for the shared failure model. `ServiceFactory`, which
third-party service jars implement, lived in the internal filter module, outside the API gate.

## Decision

- `manipulation-payload-spi` is merged into `manipulation-spi`. Layering is expressed by
  **packages**, not artifacts:
  - `…manipulation.spi.record` — the record-scope contract;
  - `…manipulation.spi.payload` — the payload-scope contract;
  - `…manipulation.spi.error` — the failure model both scopes share;
  - `…manipulation.spi.service` — the named-service contract (`ServiceFactory`).
- `manipulation-records` stays a separate module and is covered too, because its types appear in
  the contracts' signatures.
- **Rule: anything a third-party jar implements or links against lives in a covered package.**
  Everything else (filter, built-in plugins, budget, format and framing modules, `manipulation-sdk`)
  is internal and may change in any release.
- `kroxylicious-api` and `kroxylicious-identity-api` are `provided` on `manipulation-spi`. The
  payload contract references exactly one Kroxylicious type, `io.kroxylicious.identity.Subject`
  (ADR 0012).
- There is one header type, `HeaderView` (in `manipulation-records`), used by the engine and both
  scopes. Kroxylicious header types do not cross the API.

## Consequences

- There is one freeze unit and one japicmp target set (ADR 0008). A re-packaging that moves no
  classes is not a break.
- Any new extension point meant for third parties has to land in a covered package — and so
  inherits the freeze.
