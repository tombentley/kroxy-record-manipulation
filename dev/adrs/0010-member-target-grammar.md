# 0010. One member-target grammar: `recordMember(s)` with `recordKey` / `recordValue` / `headersWithKey(<name>)`

Status: Superseded in part by 0022
Date: 2026-12-17 (decided 2026-12-14)
Origin: `dev/plans/2026-12-schema-registry-enforcer.md` H2, T7, T8; `dev/plans/2026-12-spi-redesign.md`
S2b, S2c (deleted; see git history); `6f3d52d`, `eb216ab`

## Context

`ApplyTo` selected a member with `to: value | key | header(<name>)`, and the schema-registry
enforcer was about to add `members: [value]` — a second spelling of the same concept, each with a
hand-rolled parser.

## Decision

- **Keys.** `recordMember` selects exactly one member; `recordMembers` takes a non-empty list. The
  absence policy key is `onAbsentMember`.
- **Values.** `recordKey`, `recordValue` and `headersWithKey(<name>)`. The header name is exact,
  case-sensitive and parenthesis-free, and the target selects *every* header with that name,
  including null-valued ones. Keywords are case-insensitive.
- **Two-level grammar.** A generic envelope `IDENT` / `IDENT(args?)` is parsed once, plus per-function
  argument rules. Adding a function (e.g. `headersWithKeyMatching("x-.*")`) adds a rule and never
  changes the envelope.
- One shared type, `RecordMemberTarget` in `manipulation-sdk`, which every member-selecting plugin
  binds directly. Hand-rolled member parsers are not allowed.

Rejected: bare `key`/`value` (not uniform across the project); a structured per-member policy list
(`recordMembers: [{recordValue: {onAbsentMember: fail}}]`), which is left to the naming-norms issue
#19. `InjectHeader`'s `key`/`value` (a header name and header payload) and `OnError`'s substitution
axis are not member selection and are deliberately untouched.

## Consequences

- New plugins that target record members reuse `RecordMemberTarget` and the documented grammar in
  the Proxy User reference.
- `manipulation-sdk` is unfrozen, so the grammar type can still evolve; the config spellings are what
  Proxy Users see.
