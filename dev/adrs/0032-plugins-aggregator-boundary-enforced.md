# 0032. Built-in plugins live under the plugins aggregator; one prefix per module; config classes are the plugin's contract; the internal boundary is build-enforced

Status: Accepted
Date: 2026-12-31
Origin: the plugin/module consolidation executed 2026-12-30 (`dev/plans/2026-12-plugin-consolidation.md`,
deleted; see git history)

## Context

After the record-manipulation and payload-pipeline work landed, the reactor had grown to nineteen
modules with drifted package names and no mechanical barrier between the built-in (deliberately
unfrozen) plugins and the covered SPI surface they consume — classification of what was public
contract rested on review vigilance, and the freeze (whenever designated, ADR 0008) would have
attached to an arbitrarily large, inconsistently named surface. Kroxylicious' own layout
(`kroxylicious-filters/` over per-filter modules) showed the shape: plugins are *configured, not
linked against*, and that fact can be enforced by the build rather than by convention.

## Decision

1. **Plugin implementations live under the `manipulation-plugins/` aggregator** (`manipulation-plugin-parent`,
   packaging `pom`), one module per deliverable (`manipulation-steps`, `manipulation-frame`,
   `manipulation-format-json-jackson2`, `manipulation-format-avro-generic`). `manipulation-filter` is a
   pure host (`RecordManipulation`, pipeline, budget, wire engine); shared infrastructure
   (`manipulation-registry-confluent`, `manipulation-validation-check`, `manipulation-test-plugins`)
   stays top-level.
2. **One artifact-derived common prefix per module**, unique to the module, subpackages by role, no
   split packages — e.g. `manipulation.plugin.steps`, `manipulation.plugin.json.jackson2(.validation|.propertydeletion|.patchapplication|.path)`,
   `manipulation.confluent.framing|registry`, `manipulation.filter.engine`, `manipulation.spi(.record|payload|schema|error|service|path)`.
3. **Configuration classes are the plugin's public surface.** Every class deserialized from YAML
   lives in a top-level class in the module's `config` subpackage, named `<Plugin>Config`; nested
   sub-structures that are part of the bound shape stay nested inside the owning config class.
   Implementation classes are `public` only because the proxy loads them by name; they are never an
   API.
4. **The boundary is enforced by the build, not by review.** The aggregator's children may not depend
   on `manipulation-filter` (`bannedDependencies`, compile/runtime scope) and may not import
   `manipulation.spi.internal.**` in `src/main/java` (checkstyle ImportControl). Test sources may
   import internals (white-box). Core's test-jar conformance kit lives outside `internal` so format
   modules' tests may use it under the same rule.
5. **`manipulation.spi.internal` is module-boundary machinery, never covered.** It holds the
   package-private helpers the edit model shares with the wire engine (`MemberEdits`, `BufferViews`,
   `BatchEdit.TimestampMode`, and the explicitly marked internal accessors on covered types). The
   covered surface is `manipulation.spi.**` minus this carve-out — exactly as `spi-compatibility.adoc`
   states, including the rule that the same ban binds plugins built outside this repository. That
   document remains the policy; this ADR records why the boundary exists and where it is enforced.
6. **This ADR designates nothing about the freeze.** It fixes the boundary and its enforcement only;
   designating the freezing release remains the project owner's open decision (ADR 0008).

## Consequences

- A built-in plugin that gains host access, or an import of `spi.internal` in main sources, fails the
  build — not the review.
- New modules follow the pattern from day one: one prefix, `config` subpackage, no covered-internal
  imports; the aggregator's build rules apply to any child added under it.
- Renaming a module means renaming its prefix (the 2026-12-31 `manipulation-core` → `manipulation-spi`
  rename is the reference for the blast radius: packages, services files, docs, demos, CI).
- `manipulation-test-plugins` predates the `<Plugin>Config` convention (nested `Config` records) and is
  deliberately excepted until it is brought into line; the convention applies from the next plugin written.
