# 0014. Format modules are `manipulation-format-<format>-<flavour>`, one package per transformation

Status: Superseded in part by 0023
Date: 2026-12-17 (decided 2026-12-15)
Origin: `dev/plans/2026-12-spi-redesign.md` N1, G5 (deleted; see git history); `39d22e1`, `7571916`,
`b075a11`

## Context

The first format module was called `manipulation-format-json`, but "JSON" is not a tree identity:
Jackson 2 and Jackson 3 trees are different types, and Avro will have generic and specific flavours.
We also had to decide how transformations relate to codec modules.

## Decision

- Modules are named `manipulation-format-<format>-<flavour>`, and packages mirror the segments
  (`manipulation-format-json-jackson2` → `…manipulation.format.json.jackson2`). The format comes first
  because it is the Proxy User's unit; the flavour (the library or tree family) comes last.
- **One flavour of a format per deployment.** The proxy fails startup on duplicate plugin names, so
  flavours never co-exist on one classpath. Trees are not portable across flavours, and flavours share
  no conditional code — they are separate implementations.
- Transformations ship **co-located in the flavour module, each in its own package**
  (`…jackson2.propertydeletion`, `…jackson2.patchapplication`). The codec and shared helpers sit in the
  module's root package.
- The codec module is the supported dependency for third-party format plugins. Its codec surface and
  the conformance kit must stay easy to consume.

Rejected: `-plugins` bundles per flavour (an extra module with no separation benefit) and
per-transformation modules (a format × transformation × library explosion).

## Consequences

- A Jackson 3 port would be a new `manipulation-format-json-jackson3` module, not a swap behind the
  same codec.
- `plugin-developer-guide.adoc` presents the convention as a strong recommendation to third-party
  format plugin developers.
