# 0030. An absent `config:` means all-defaults; examples omit the key

Status: Accepted
Date: 2026-12-31
Origin: user review of the YAML examples (empty-config spelling)

## Context

ADR 0006 settled that an absent `config:` binds as `null` and that a plugin which takes no
configuration accepts `null`. The built-in plugins whose keys are *all optional* (`ReadAvro`,
`ReadJson`, `WriteJson`, `WriteAvro`, `SchemaValidation`, `Reframe`) instead rejected the absent
block with a bare `config must not be null` at startup — so every YAML example that wanted defaults
carried an explicit `config: {}`. The examples read as if empty configuration were a special wire
value rather than the absence of one.

## Decision

- A plugin whose keys are all optional (or who takes none) treats a null configuration as its
  default configuration — the same rule the presence gates and the test plugins already applied.
  The built-in read/write/validate steps do this in `configure`.
- A plugin with required keys still rejects a null configuration at startup, with a legible message
  naming what is missing.
- YAML examples (documentation, demos, Javadoc) omit `config:` when a plugin takes none or runs on
  defaults. `config: {}` survives only where an empty block is *required* — the registry wirings
  whose `config` is a required member (`compilerDefaults[]`) — and where a test depends on the
  bound-instance type.
- The SPI Javadoc (`PayloadTransformService#configure`, `RecordTransformService#configure`) states
  that `config` may be null when the block is absent; it never actually was guaranteed non-null —
  the binding passes null — and the note keeps the contract honest.

## Consequences

- ADR 0006 is refined, not reversed: its "a plugin that takes no configuration accepts `null`"
  sentence stands; the built-in optional-config plugins now accept `null` too.
- Existing configurations using `config: {}` keep working unchanged — both spellings bind the same
  way for these plugins. Absent-config now starts up where before it failed with a null pointer;
  that is a relaxation, not a break.
- Successor rule for examples: don't spell "defaults" as `{ }`; omit the key.
