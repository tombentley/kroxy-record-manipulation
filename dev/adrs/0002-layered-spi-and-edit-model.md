# 0002. A layered SPI over an edit model; `ApplyTo` is the only cross-scope device

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` §3 (deleted; see git history). Design
baseline: `../kroxy-dm/plan-spi-layers.md`.

## Context

The investigation code had parallel per-member SPI families (buffer, timestamp, headers), a
synchronous and an asynchronous API, and a resolved-entities subsystem. Plugins need very different
amounts of power: signing or record encryption needs the whole record; masking needs one member's
bytes in a known format.

## Decision

- **Three layers.** The engine (`manipulation-records`: views, edits, encoder, async bounded-window
  driver) is framework-owned. The **record scope** (`spi.record`) gives a step the whole record,
  asynchronously, and the step returns a `StepOutcome`. The **payload scope** (`spi.payload`) gives a
  step one record member as a `Payload` (bytes as the seam currency, with codecs on top).
- **Views in, edits out.** Nothing mutates a shared record in place. Unedited records are
  byte-spliced; untouched batches are copied whole; header-only rewrites never re-encode values.
  `RecordEdit.resolve()` must equal what the encoder writes (the parity invariant, tested per codec ×
  edit kind): what a plugin observes is byte-identical to what the proxy writes.
- **One asynchronous SPI.** A synchronous step returns a completed stage. The parallel per-member SPI
  families and the synchronous terminals are deleted, not deprecated.
- **`ApplyTo` is the only cross-scope device.** Payload plugins are never addressed directly from
  `steps:`; nesting is one level deep; a payload plugin's internal operation list is plugin config,
  invisible to the framework.
- **The framework grammar stays O(1)** — no programming language in YAML. Flexibility is paid for
  inside a plugin (a private config grammar) or in a single named framework device.
- Expensive setup happens once in `configure()` on the startup thread, and fails fast there.
- SPIs are published reluctantly and frozen promptly (see ADR 0008).

Rejected: framework-composed, tree-typed pipelines (`ReadJson → op… → WriteJson`); giving the
payload scope batch or record access beyond the read-only context of ADR 0012.

## Consequences

- New transformations are plugins, not framework features. A new framework-level device is a
  design change that needs its own ADR.
- Payload steps compose on one member through the `Chain` plugin (ADR 0013), not through framework
  grammar.
