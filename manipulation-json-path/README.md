# manipulation-json-path

The JSON binding of `manipulation-path-core`: the tree walk over Jackson `JsonNode`, the RFC 6901
locator built from object member names and array indices, and `Match` delivery — everything JSON-specific
about path selection, and nothing else.

## What this module does

Interprets the compiled programs `manipulation-path-core` produces (`PathProgram`) directly against a
`JsonNode` tree: `.name`/`['name']` member selection, `[n]` array index, `*` any member/element, `..`
descendant axis, `$` root. It owns the walk order, the RFC 6901 locator built from object member names
(escaped `~0`/`~1` by the core) and array indices (decimal), and the binding-pinned `Match` contract for
JSON trees. It depends on `manipulation-path-core` and Jackson's `jackson-databind` only; it never
re-implements the grammar, and never parses JSON (callers hand it a parsed tree — parsing is the
format modules' concern).

## Public API

**Internal.** Not covered by the SPI-compatibility policy; unfrozen; may change in any release with the
plans that consume it. Nothing outside this repository should link against it. The public surface:
`JsonPathBinding` (the `forEachMatch` walk). The implementation classes (`JsonNodeMatch`, `MatchSlot`) are
package-private; consumers program against the core's `Match` interface with the binding-pinned types
documented in the package Javadoc — `value()` is the matched `JsonNode` (by reference, not a copy),
`position()` is a `Class<? extends JsonNode>` (the runtime class of the matched node — JSON has no schema
position types, so the node class is the position identity), `locator()` is RFC 6901. Javadoc is the
contract; this README is the map. No Proxy User-facing identifier of its own: it is consumed by the
JSON plugins (`JsonDomainValidate`, and any future JSON masking/encryption consumers).

## Requirements

This module owns **no requirement IDs**. It is the path binding the JSON companion of the domain-validation
plan is specified against: `dev/plans/2026-12-domain-validation-json.md` (task 1) cites it for the walk,
the locator shape and the `Match` delivery semantics; the shared selector/locator/depth-cap contract lives
in `manipulation-path-core`, which owns those rules once for every format. Do not mint IDs for grammar or
locator behaviour here — the owning plans cite the modules instead.

## Threat model

**Trusted:** the Proxy User, the proxy runtime, and every plugin on the classpath (first- and third-party,
anywhere on it — the Proxy User owns the classpath, and that is the project's accepted top-level risk). A
plugin is free to call this binding with any tree and any program, to the same extent it is free to do
anything else in-process.

**Untrusted:** Kafka clients, the schema registry, and record bytes — attacker-controllable input the walk
sees, in the form of a parsed `JsonNode`. (The tree itself is materialised by the caller's parse; this
binding never sees bytes.)

There is no sandboxing of plugins and no trust boundary between this binding and its caller. Selection is
structural — no regex, no expression language, nothing to inject — and terminates over finite trees. The
one resource a hostile configuration can consume is CPU on deliberately pathological program lists (thousands
of `..` entries against a large tree) — accepted; caps on the entry list belong to the plugin plans, not
here. Record bytes cannot reach the compiler at all: compilation is a startup step.

| Threat | Mitigation |
|---|---|
| Deep nesting in record bytes (walk stack exhaustion) | `DepthGuard.MAX_DEPTH` (1024) enforced at every container descent via `DepthGuard.check`; the Jackson parser caps materialised nesting even lower by default |
| Pathological selector config (huge trees × deep-scan entries) | No mitigation here — O(nodes) per entry, depth-capped; entry-list caps are the consuming plugin plans' concern (documented, accepted) |
| Trees built programmatically with no parse cap (1100+ levels) | Same guard, same cap — the walk is identical on parsed and built trees |
| Locator content injection (control characters land in logs/problem reports) | The locator is unbounded and raw by contract, escaped only per RFC 6901 — escaping/truncation at the sink is the renderer's job (`ValidationProblem` bounds locators at 256 with `…`) |
| `Match.replace` writing a hostile node into a position | Binding-defined and typed: replacement values must be `JsonNode`, spliced in place; the tree's sharing structure is otherwise unchanged. A caller that accepts attacker-influenced replacements is itself the boundary — documented |
| Retained `Match` objects pinning trees | No mitigation — matches by reference hold their tree; callers must not retain matches past their usefulness (documented in Javadoc) |

## Architecture and decisions

- **`manipulation-path-core` ← `manipulation-json-path` ← JSON plugins.** The core never imports a format;
  this binding never re-implements the grammar — it consumes `PathProgram.segments()`, the locator and the
  depth guard, and owns only the walk, the `Match` implementation and the slot model for `replace`.
- **No schema context, no position typing.** JSON has no schema at the walk; `position()` is the matched
  node's runtime class. A member present at `""`/`null`/`false`/`0` on the wire **is** a position and is
  matched; an absent member is no position. Duplicate object member names never reach the walk — the strict
  JSON codec rejects them at parse time, and `ObjectNode` cannot hold two members of the same name — so
  duplicate-key semantics never arise (unlike Protobuf).
- **Locator built from raw tokens, escaped by the core.** Tokens are raw member names (escaped at build) and
  decimal array indices; `Match.locator()` for the root is `""`. The build path is the same code path the
  core's compiler uses for pointer-as-selector round-trips.
- **`replace` semantics are masking-compatible by design.** Object members splice at their property (order
  preserved), array elements at their index, in place. The root has no parent to splice into: a root match's
  `replace` writes through a holder the walk returns — `forEachMatch` returns the root after the walk
  (reference-identical unless the root was replaced). Nothing here encodes or re-encodes.
- **Deliberately masking-compatible so the JSON masking migration costs nothing when wanted** (see the JSON
  plan); validation consumers never call `replace`.
- **No registry plumbing, no discovery, no caching.** Compile once per configured path at startup; the walk
  allocates the selected positions' frontier and nothing for unselected ones beyond what the tree already
  materialised.

## Using it

Javadoc is the contract — see `JsonPathBinding.forEachMatch(JsonNode, PathProgram, Consumer<Match>)` for the
walk contract (presence semantics, delivery order, the depth cap, the root-replace rule) and the package
Javadoc for the binding-pinned types. Callers: plugins compile their configured paths once at startup, wrap
any `PathCompileException` in their own configuration exception naming the entry index, then walk per member.

## See also

- `manipulation-path-core` — the grammar, the compiler, the locator and the depth cap, specified and tested once
- `manipulation-validation-check` — the engine the JSON domain-validation plugin converts matches into
- `manipulation-format-json-jackson2` — where parsed trees come from (the strict codec)
- `docs/plugin-developer-guide.adoc#path-selection` — the selector's role in plugin configuration
- `dev/adrs/0024-path-selection-static-subset-rfc-6901-locators.md`, `dev/adrs/0025-path-core-internal-library-with-bindings.md`, `dev/adrs/0026-domain-validation-kind-discriminated-checks.md` — the durable decisions
- `dev/plans/2026-12-domain-validation-json.md` — the plan task this module lands
