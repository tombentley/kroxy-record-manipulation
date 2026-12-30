# manipulation-sdk

SDK helpers for plugin developers — today, one shared type: the member-target grammar used to say *which* part of a
record a step applies to.

## What this module does

`manipulation-sdk` carries the shared vocabulary that `manipulation-filter` and the built-in plugins
(`ApplyTo`) bind their `recordMember(s)` configuration keys to. Third-party plugins
that target record members reuse the same grammar instead of inventing their own spellings, so a configuration
means the same thing everywhere.

## Public API

**Internal to this project; not frozen.** Not covered by the SPI-compatibility policy — it may change in any
release, including in ways that break consumers. It re-implements nothing; it is the *grammar*, not the plugins.
It is published with the project version for in-repo consumers and for third-party plugin developers who accept the
track-the-release-notes commitment.

Javadoc is the contract — see the package documentation for the full grammar.

## Requirements

`manipulation-sdk` owns no requirement of its own; it is the shared machinery for:

| Serves | Requirement (as built) | Evidence |
|---|---|---|
| FR-PLG-01 | `ApplyTo.recordMember` binds to `RecordMemberTarget` (exactly one target). | `ApplyToConfig` (`manipulation-filter`); `ApplyToTest` |
| FR-SR-01 | `SchemaRegistryValidate` binds no member target of its own — it validates whichever member its enclosing `ApplyTo` step targets; the `recordMembers` spelling is retired. | `SchemaRegistryValidate` (`manipulation-schema-registry`) |
| FR-CFG-05 | Unknown keywords, empty `recordMembers`, blank/paren-laden header names and unknown keys fail at configuration time. | `RecordMemberTarget`; binding tests in `manipulation-filter` |

## Threat model

**Trusted:** the Proxy User writing the configuration. **Untrusted:** nobody — the input here is configuration, not
network data; the worst it does is get rejected.

| Threat | Mitigation |
|---|---|
| Malformed grammar in config (injection of a second target, unterminated group) | Two-level envelope: generic `IDENT(args)` parsed once + per-function arity/argument rules; strict `@JsonCreator(DELEGATING)` parse with clear messages; round-trip is byte-identical to the configured spelling |
| ReDoS / pathological header-name matching | None exists today by construction — `headersWithKey` matches an exact, case-sensitive name; no regex anywhere in this module |
| Silent semantic drift between consumers (two parsers disagreeing) | One parser, shared; envelope never changes when functions are added |
| Header-name confusion (null-valued vs absent) | Deliberate: `headersWithKey(x)` selects *every* header with the name, including null-valued ones — documented as such |

**Not a boundary:** this module does not validate *which* members a plugin may target — each consumer applies
its own restriction (e.g. the validation plugin accepts no member key at all, validating only what its
enclosing `ApplyTo` step targets) at configuration time.

## Architecture and decisions

- **One shared type, not a per-plugin parser.** `RecordMemberTarget` was placed in `manipulation-sdk` (chosen
  over a new leaf module) so both the filter and the built-in plugins bind to it; the SPI-compatibility
  gate does not cover it, so it can evolve pre-1.0 without MAJOR ceremony.
- **Two-level grammar.** A generic `IDENT` / `IDENT(args)` envelope parsed once, plus a per-function rule table
  (`recordKey`/`recordValue`: zero args; `headersWithKey`: exactly one non-empty, case-sensitive, parenthesis-free
  name). Keywords are case-insensitive; the argument is exact. Future functions (e.g. `headersWithKeyMatching`)
  extend the table, never the envelope.
- **Value semantics.** Final, immutable, `equals`/`hashCode` by kind and argument; parse round-trips through
  `@JsonValue`; thread-safe to share.

## Using it

`RecordMemberTarget.parse(String)` at configuration time (via the Jackson delegating creator); `kind()`,
`headerName()` (nullable) at run time. Targets are immutable — safe to share between threads and steps. Consumers
bind them with `@JsonProperty` directly (no custom codec needed beyond the delegating creator already on the
type).

## See also

- [docs/plugin-developer-guide.adoc#member-targets](../docs/plugin-developer-guide.adoc#member-targets) — the same
  grammar, Proxy User- and developer-facing
- [docs/proxy-user-reference.adoc#member-targets](../docs/proxy-user-reference.adoc#member-targets) — configuration reference
- `manipulation-core` — the plugin contracts that consume targets at run time
