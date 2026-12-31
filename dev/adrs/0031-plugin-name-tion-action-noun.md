# 0031. Plugin names end in a `-tion` action noun; the read/write steps are the sanctioned exception

Status: Accepted
Date: 2026-12-31
Origin: owner directive during the plugin rename that landed with this ADR. Amends no prior ADR; the
plugin names it supersedes were never themselves recorded in an ADR

## Context

The built-in payload plugins had drifted into mixed name shapes: `AvroDomainValidate` / `JsonDomainValidate`
(bare verb), `JsonRemoveProperties` / `JsonApplyPatch` (verb phrase), `AvroMask` (bare noun). Kroxylicious' own
filters lean the same way as the target shape — `FetchResponseTransformation`, `OauthBearerValidation`,
`SaslTermination`, `RecordValidation`, `SaslInspection` — though not uniformly (`MultiTenant`, `ProtocolLogger`
do not conform). The plugin name is what a Proxy User types as the `plugin:` identifier in configuration; readers
should not have to remember which shape a given plugin uses. Uniformity is worth more here than brevity, with
one deliberate exception.

## Decision

1. **A plugin name is `<Qualifier>…<ActionNoun>`**: capitalised words, in which the final word is an action noun
   formed from the verb that names what the plugin does, with the `-tion` ending. Qualifiers that precede it
   name the format and the subject, most significant first: `JsonPatchApplication` (JSON, object *patch*, action
   *apply* → *application*), `JsonPropertyDeletion` (JSON, object *property*, action *delete* → *deletion*),
   `AvroDomainValidation` and `JsonDomainValidation` (Avro/JSON, subject *domain*, action *validate* →
   *validation*), `AvroRedaction` (Avro, action *redact* → *redaction*).
2. **The sanctioned exception is `(Read|Write)(Avro|Json)`** — `ReadAvro`, `ReadJson`, `WriteAvro`, `WriteJson`.
   These are written constantly, and brevity is worth sacrificing the uniformity for them. No other plugin may
   claim this exception; widening it requires amending this ADR.
3. **The five existing plugins are renamed to comply**, in the same change that records this ADR:
   `AvroDomainValidate` → `AvroDomainValidation`, `JsonDomainValidate` → `JsonDomainValidation`,
   `JsonRemoveProperties` → `JsonPropertyDeletion`, `JsonApplyPatch` → `JsonPatchApplication`,
   `AvroMask` → `AvroRedaction`.
4. **New plugins follow the rule from day one.** Conformant future names look like `JsonRedaction`,
   `AvroEncryption`. The planned-but-unbuilt `ProtobufDomainValidate` (see `dev/plans/2026-12-domain-validation-protobuf.md`)
   is subject to this rule and lands as `ProtobufDomainValidation`; the plan document is not rewritten, this ADR
   is the correction.
5. **Everything derived from the plugin name follows it**: the `@Plugin` simple class name (the `plugin:`
   identifier), the config class (`<Plugin>Config`), the Java package (lowercase concatenation:
   `.validation`, `.propertydeletion`, `.patchapplication`, `.redaction`), the reference documentation page and
   its AsciiDoc anchor (kebab-case), demo directory names, and integration-test names.
6. **English prose is not a plugin identifier.** Words like *mask*, *remove* or *apply* remain valid English in
   documentation, log messages and Javadoc; only the plugin identifiers named above change.
7. The renames are breaking for configurations that use the old `plugin:` values. Nothing is frozen yet and no
   shim ships (ADR 0008 territory); the release notes carry the mapping. This ADR is the durable statement of
   the rule; the five renames themselves are recorded here and nowhere else.

## Consequences

- Existing configurations naming `AvroDomainValidate`, `JsonDomainValidate`, `JsonRemoveProperties`,
  `JsonApplyPatch` or `AvroMask` fail at startup as unknown plugin names until the `plugin:` value is
  rewritten; the docs' reference pages and demos use the new names from this change on.
- `(Read|Write)(Avro|Json)` and `ApplyTo`, `Chain`, `Reframe`, `SchemaResolution`, `SchemaValidation`,
  `FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`, `InjectHeader` and the presence gates are unchanged —
  this ADR does not retro-fit names outside its five renames. `RemoveMemberOnNull` in particular stays; it is a
  steps-module name, not a payload plugin, and renaming it is not in scope.
- Docs file names and anchors follow the rename (e.g. `ref-plugin-avro-mask.adoc` → `ref-plugin-avro-redaction.adoc`,
  `#avro-mask` → `#avro-redaction`); cross-references are updated in the same change.
- The `dev/plans/` and `dev/adrs/` documents were updated in the same change to name the plugins by their new
  names; ADRs remain dated point-in-time records, and only identifiers — not history — were rewritten.
