# 0022. Payload member presence: sealed `Payload`, `Result.Clear`, absence policy by composition

Status: Accepted
Date: 2026-12-21 (decided 2026-12-17)
Origin: `dev/plans/2026-12-payload-member-presence.md` (deleted; see git history; steps 1–3
landed as `634248a`, `7136f0f`,
`95da466`); step 3 executed against the two-channel contract of ADR 0020; the payload-scope
validation model (ADR 0023) is built on this; release notes for 0.1.0 (#12)

## Context

The payload-scope SPI took bytes as its currency. Absence — a tombstone, a keyless record, a
null-valued header occurrence — was invisible to payload steps: `ApplyTo` special-cased it with the
`onAbsentMember` enum (`skip`/`fail`/`clear`), decided in record scope, before any payload step ran.
Consequences:

- Payload plugins could not fail, synthesize or clear an absent member on purpose; presence policy
  was entangled in the bridge instead of expressed in the effect vocabulary.
- The header `clear` implementation disagreed with the docs (docs: "all headers with the name are
  removed"; code: removed only when no occurrence carried bytes).
- A zero-byte member was indistinguishable from an absent one and from a non-empty one.

This is a POC: pre-freeze, source and binary breakage of plugins is accepted (P4). ADR 0010 recorded
the `onAbsentMember` key; ADR 0004 and ADR 0003 are not touched by this decision (0020 already
carries 0004's supersession).

## Decision

1. **Presence is the payload's structure; validity is not.** `Payload` is sealed: `Null` (absent —
   no data), `Empty` (zero bytes — distinct from `Null` and from `Present`), `Present` (non-empty
   bytes; rejects zero-remaining). Validity stays in `Result`'s currency and never enters the sealed
   hierarchy. The 9-cell matrix is ordinary Java (`switch`/`instanceof`); no framework is required.
   (P1, P2, P7)
2. **`Result<T>` permits `Value | Problems | Clear`.** `Clear` — "ensure the targeted member is
   absent" — is the only non-error, non-`Value` outcome: not attributed, no metric label of its own,
   never produced by parsers, and it short-circuits the rest of a `Chain`. `ApplyTo` maps it
   kind-aware exactly once, at the write-back: key → absent (`RecordEdit.clearKey()`), value →
   tombstone (`clearValue()`), header target → every occurrence with the name removed, valued **and**
   null-valued (`HeaderEdits.removeAll(name)`) — the documented semantics, adopted by correcting the
   code, not preserved for compatibility. An already-absent key/value is a no-op. (P6, P10, P13)
3. **`Payload.ofBytes` normalises** — zero-remaining ⇒ `Empty`, otherwise ⇒ `Present` (defensive
   read-only duplicate). Call-site compatibility sugar, not ambiguity re-admission. (P8)
4. **`PayloadTransform` becomes `CompletionStage<Result<Payload>>`.** Steps always see one of the
   three presence cases; there is no "absent members are skipped" sentence anywhere in the contract.
   A stage that does not opt in passes the case through unchanged (`Null` in ⇒ `Null` out).
   `PayloadCodec`s **reject `Null`** — a codec decoding nothing is a plugin-authoring mistake,
   surfaced loudly. (P2, P11)
5. **Absence policy is composition, not grammar.** No `if`/`match`/`when` construct is admitted
   anywhere; the configuration grammar stays declarative. Policy is expressed by plugin ordering and
   per-stage case handling, via the built-in gates in `manipulation-plugins`: `FailOnNull` (permanent,
   step-attributed failure naming the gate; `match: [null]` default; `match: [null, empty]` also
   fails zero-byte members), `RemoveMemberOnNull` (`Result.Clear`; the `clear` spelling),
   `SynthesizeIfNull` (`value:` with optional `encoding: utf8 | base64 | hex`; the Null→Present
   case). If a composition cannot express a case, a gate is missing — the grammar is not wrong. (P3, P9)
6. **Unconfigured default = pass-through** (the old `skip`, reached by composition: opt-out stages
   propagate identity back to `ApplyTo`). Fail-closed is explicit and opt-in (prepend `FailOnNull`).
   Tombstones never silently stop transiting a route because the model changed. (P9)
7. **`Chain` gains exactly one rule:** on `Result.Clear` from a child, short-circuit the remaining
   children and return the `Clear` — not an error, no failure attribution, no abort metric. `Problems`
   keeps first-failure-aborts semantics. (P10)
8. **`onAbsentMember` is retired, not deprecated** — no window in the POC. `ApplyTo` lost the special
   case; the write-back is kind-aware exactly once, at the end; per-occurrence identity (`out == in`)
   leaves the occurrence unchanged; a whole step that clears nothing and sets nothing emits
   `RecordEdit.keep()`. Stale `onAbsentMember` keys in YAML fail binding (the loud backstop).
   `FR-PLG-01` reworded in place to the presence model. (P3, P4)
9. **Plugins — first-party and third-party, anywhere on the classpath — are trusted.** The Proxy User
   owns the classpath; that ownership is the project's accepted top-level risk. The "semi-trusted
   (plugin jars, the registry client)" tier is removed everywhere (AGENTS.md skeleton, module
   READMEs, docs pages, demos). Untrusted inputs remain untrusted and keep every existing bound
   (decode caps, `StreamReadConstraints`, `MAX_PROBLEMS`, control-char escaping, failure mapping).
   Engineering controls are not threat-table entries (a throwing step maps to a permanent,
   step-attributed failure). Presence-aware plugins can create, rewrite or delete members — stated
   once as the classpath-ownership risk, not re-derived per row. (P5)

## Consequences

- Plugins rebuild once; passthrough is the norm; tombstone-bearing (compacted) topics flow by
  default. A pipeline whose targeted member is absent and which does not opt in passes through
  byte- and header-identically — today's `skip`, reached by composition rather than a bridge
  short-circuit.
- Config migration: `onAbsentMember: skip` → nothing (the default); `fail` →
  `Chain[FailOnNull, <same nested step>]`; `clear` (headers) →
  `Chain[RemoveMemberOnNull, <same nested step>]`; `clear` (key/value) → nothing (the absent member is
  already the desired end state); synthesize → `Chain[SynthesizeIfNull, ...]`. No auto-conversion;
  the migration table is in the user guide; the release notes for 0.1.0 carry the addenda (drafted in
  `dev/plans/2026-12-post-merge-mop-up.md` §2, copied into #12 at the release session).
- The header `clear` correction is user-visible: valued occurrences are now removed too, matching the
  long-standing docs.
- The trust-policy change is user-visible in every threat model; untrusted-input handling is
  unchanged.
- The presence model is what `SchemaRegistryValidate` (ADR 0023) hangs both behaviours off: `Null`
  members pass reference-identical without inspection; `Empty` members fail, closed.
- ADR 0010 is superseded in part (its absence-policy key is retired; the member *grammar* —
  `recordKey`/`recordValue`/`headersWithKey(<name>)` — is unchanged; Status line amended).
  ADR 0014/0016/0018 are superseded (in part) by ADR 0023.
