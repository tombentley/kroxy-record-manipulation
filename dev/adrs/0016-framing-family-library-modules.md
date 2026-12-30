# 0016. Framing is an unfrozen library, one module per framing family; codecs live in format modules

Status: Superseded in part by 0023; 0027 (header framing landed as anticipated: `HeaderFraming` in the family module; the out-of-band descriptor contract generalises it); 0029 (the family module is renamed `manipulation-registry-confluent`)
Date: 2026-12-17 (decided 2026-12-15)
Origin: `dev/plans/2026-12-spi-redesign.md` F1–F4, S7, the open-`SchemaEntry` follow-up, G6 (deleted;
see git history); `026befb`, `fc4bb7d`

## Context

Schema-registry-aware plugins need wire framing (magic byte + schema id), a registry client and
cache, compiled schemas and shared validation rules. None of this should enter the frozen SPI. The
closed `SchemaEntry` (an `AVRO | JSON | UNSUPPORTED` enum with one field per type) made every new
schema type shotgun surgery.

## Decision

- **Framing is a library, not SPI.** Each framing *family* (shared envelope + shared registry
  identity) gets an unfrozen `manipulation-framing-<family>` module, published with the project
  version.
  - `manipulation-framing-confluent` covers magic-byte framing today. Header-carried ids (#17) will
    be a parameterised class in the same module.
  - Apicurio v3 (ccompat or native, 4-byte `contentId`) is configuration, never a new class.
  - Apicurio legacy v2 8-byte ids are unsupported and fail closed, with a documented migration path
    (G6: revisit only on concrete demand).
  - AWS Glue would be its own module, so Confluent users never resolve AWS dependencies.
- **The framing module holds** wire framing (wire-only, no registry access), the registry client and
  cache, `SchemaEntry`, the shared content/transport exceptions and, for now, the validation helpers.
  It holds **no codecs**.
- **Open `SchemaEntry`**: `{ schemaId, rawSchemaType (verbatim), @Nullable compiled }` with
  `compiledAs(Class<T>)`.
  - `SchemaCompiler` is the extension point; the client resolves the compiler for a raw type at fetch
    time (compile once, cache forever).
  - Dispatch is by string, never an enum. An unknown type stays uncompiled and fails permanently,
    naming the type.
  - Rejected: generics on `SchemaEntry`; a `SchemaValidator` extension point.
- **Codecs live in their encoding's format module**, and the dependency direction is format →
  framing, never the reverse. The packaging recipe:
  - one shared public base per encoding holds all framing-agnostic logic;
  - one final shell class per (framing × encoding) contains no logic;
  - framing that affects decoding is a class, while framing that only changes where the id comes
    from is instance state;
  - parsing code is written once per encoding;
  - codec instances are schema-scoped, tagged `(ShellClass, id)` (ADR 0011).
- **Codecs never block.** A cold id throws `SchemaResolvingException` (temporary). The enclosing
  plugin fetches asynchronously, primes the cache and retries once. There is no asynchronous codec
  SPI and no engine pre-resolution.
- At the time, format modules and codecs were to be added *when a consumer exists*.

## Consequences

- A new registry schema type is a registered compiler, not a new code path.
- PR #31 (format-module extraction) proposes reversing "codecs when a consumer exists" and moving
  the schema model and validation into a new `manipulation-registry` module and the format modules.
  If it lands, it should supersede the relevant parts of this ADR.
