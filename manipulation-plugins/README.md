# manipulation-plugin-parent

The aggregator for the plugin modules — every module here packages plugin implementations the proxy
discovers through its plugin registry. Not a library: no sources, no API, only build wiring — the enforcement
that keeps the plugin boundary honest.

## What this module does

Parent POM (`packaging: pom`) of the four plugin modules shipped by this repository:

- `steps` (`manipulation-steps`) — the format-agnostic, general-purpose steps: composition and flow
  (`Chain`, `ApplyTo`, `OnError`, the presence gates) and utilitarian steps (`InjectHeader`, `SchemaValidation`).
- `frame` (`manipulation-frame`) — the framing-pipeline steps: `SchemaResolution` (resolve + attach the
  carried schema entry) and `Reframe` (re-tag for a target registry content id, optional encoding change).
- `format-json-jackson2` (`manipulation-format-json-jackson2`) — the JSON flavour: codec, compiler,
  `ReadJson`/`WriteJson`, the Jackson 2 tree manipulations and the `JsonDomainValidation` plugin.
- `format-avro-generic` (`manipulation-format-avro-generic`) — the Avro flavour: codec, compiler,
  `ReadAvro`/`WriteAvro`, the Avro path binding, `AvroDomainValidation` and `AvroRedaction`.

It also carries the two build-enforcement rules (W1–W2) every child builds under — see Architecture and
decisions — so the boundary holds for new plugin modules as well as the current four.

## Public API

**Not an API at all.** This is a POM aggregator: there are no sources, nothing to link against, and no
Proxy User-facing identifier. The Proxy User-facing identifiers are the plugin type names in the children
(`Chain`, `ApplyTo`, `SchemaResolution`, `ReadJson`, `AvroDomainValidation`, …); the configuration contract of
each child is its `.config` package — see the child READMEs.

## Requirements

This module owns no requirement IDs — it is build wiring, not behaviour. The children carry the plugins'
requirements; the enforcement itself (W1–W2) is the subject of the plan
`dev/plans/2026-12-plugin-consolidation.md` rather than the requirements document.

## Threat model

Nothing to threaten: this module contains no code, no classes, no runtime. The threats that matter here are
*build-time* ones — a plugin silently gaining access to internals, or silently depending on the host — and
both are mitigated by the enforcement below, which fails the build instead of reviewing it by hand.

| Threat | Mitigation |
|---|---|
| A plugin compiles against `manipulation.spi.internal` (never public contract, may change in any release) | W1 — ImportControl (below): the build fails on the import in `src/main/java` |
| A plugin depends on `manipulation-filter` and reaches the host's internals | W2 — `bannedDependencies` (below): `manipulation-filter` is banned at compile/runtime scope |
| A new plugin module is added and silently escapes the boundary | The boundary is inherited by every child of this parent; a new plugin module parents here or it does not ship |

**Trusted:** the Proxy User (classpath ownership, the project's accepted top-level risk) and the build.
**Untrusted:** nothing — there is no runtime.

## Architecture and decisions

- **The aggregator owns the boundary, not the root.** Enforcement lives here rather than in the root POM so it
  applies to exactly the plugin modules and nothing else — the host, the SPI module and test scaffolding sit outside
  its scope. New plugin modules parent here to inherit it.
- **W1 — ImportControl** (`etc/checkstyle-importcontrol-plugins.xml`, `<disallow pkg=
  "io.github.tombentley.kroxylicious.manipulation.spi.internal">`) applied to each child's `src/main/java`
  only (via the `plugin-import-control` execution and `etc/checkstyle-plugins.xml`). Test sources are
  deliberately *not* banned: white-box tests legitimately exercise internals. The check is a build failure,
  not a warning.
- **W2 — `bannedDependencies`**: `io.github.tombentley.kroxylicious.manipulation:manipulation-filter` is
  banned at compile and runtime scope in every child. Plugins must not depend on the host; the host may
  test-depend on plugins (unchanged).
- **W3 — the test-jar conformance kit stays out of `manipulation.spi.internal`** (the kit lives in
  `manipulation-spi`'s test-jar under `manipulation.spi.testing`), so format-module tests may use it under W1.
- **Children are free to depend on each other** — the format modules are depended on by the frame module and
  by the format-agnostic steps tests, same direction as before; the boundary constrains *SPI internals* and
  *the host*, nothing else.
- **Dependency direction (whole repo).** Format modules → framing-family module; everything → `manipulation-spi`;
  plugins never → `manipulation-filter`. The aggregator enforces the last of these for its children.

## Using it

There is nothing to use — see the child modules' READMEs for what each plugin does and how to configure it,
and the root `README.md` for the module map.

## See also

- `manipulation-plugins/manipulation-steps` (`manipulation-steps`) — the format-agnostic steps
- `manipulation-plugins/manipulation-frame` (`manipulation-frame`) — the framing-pipeline steps
- `manipulation-plugins/manipulation-format-json-jackson2` — the JSON flavour
- `manipulation-plugins/manipulation-format-avro-generic` — the Avro flavour
- [manipulation-docs/plugin-developer-guide.adoc](../manipulation-docs/plugin-developer-guide.adoc) — writing a plugin
