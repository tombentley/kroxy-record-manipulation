# Plan — Initialisation context for `ServiceFactory` (#33)

**Status:** proposed; nothing implemented. Prerequisite for step 2 of `dev/plans/2026-12-format-extraction.md` (PR #31), whose `SchemaRegistryClientFactory` discovers `SchemaCompiler` plugins through this context.

## Goal

Give named services access to the proxy runtime's plugin registry, so they never run their own `ServiceLoader`.

## Non-goals

- `serviceClient` on the new context. Services depending on other services raise ordering and lifecycle questions; that waits for a real need.
- Adding `pluginImplementationNames` to `TransformInitializationContext` / `PayloadInitializationContext`.
- Any change to how services are declared in configuration, or to their lifecycle.

## Design

New SPI type in `…manipulation.spi.service`:

```java
public interface ServiceInitializationContext {
    /** A new plugin instance; the caller owns it and its lifecycle. */
    <P> P pluginInstance(Class<P> pluginClass, String implementationName);

    /** Implementation names registered for the plugin type. A class may appear under more than one
     *  name (simple and fully qualified); callers that enumerate de-duplicate by Class. */
    <P> Set<String> pluginImplementationNames(Class<P> pluginClass);
}
```

`ServiceFactory.create(C config)` is **replaced** by `create(C config, ServiceInitializationContext context)`.

- The javadoc says the context is valid only during `create`, on the startup thread, and must not be retained.
- Unknown names fail with an unchecked exception of unspecified type, the same wording as the other two contexts.

**Decisions:**
- **Replace, don't overload.** A `default` method that keeps `create(C)` would leave two ways to implement the contract. This is free before the freeze (`docs/spi-compatibility.adoc`), and the only implementations are in-tree.
- **A new type, not a reuse of `TransformInitializationContext`.** A service is not a step: it must not reach `serviceClient`, and enumerating plugins is a service-only need for now.
- **The filter delegates to `FilterFactoryContext`.** `RecordManipulation.createServices` already holds the context; it wraps it rather than copying it. Discovery, class loading and ambiguous-name handling stay the runtime's.

## Module impact

| Module | Change |
|---|---|
| `manipulation-spi` | `ServiceInitializationContext` (new); `ServiceFactory.create` signature; `spi.service` `package-info`; README (named-service row and design note) |
| `manipulation-filter` | `createServices` passes a context wrapping `FilterFactoryContext`; README FR-CFG-06 evidence |
| `manipulation-schema-registry` | `SchemaRegistryClientFactory.create` takes the context and doesn't use it yet; README unchanged in substance |
| test factories | `TestServiceFactory`, `RecordManipulationTest.RecordingServiceFactory` and any other test `ServiceFactory` take the new signature |
| `docs/` | `proc-writing-a-named-service.adoc` (example and text); `spi-compatibility.adoc` (the `ServiceFactory` entries note the signature change before the first release, not a break) |

**Threat model:** no new trust boundary. A service could already load any class on its classpath, and the context only exposes what the runtime has already discovered. `manipulation-spi`'s README states that.

## Tasks

1. `feat(spi)!: ServiceFactory gets a ServiceInitializationContext`. This is one atomic change across `manipulation-spi`, `manipulation-filter`, `manipulation-schema-registry` and the test factories, because the build breaks otherwise. Module READMEs are updated in the same change (AGENTS.md).
2. `docs: named-service guide and compatibility notes`, plus the #12 release-note line. This final PR deletes this plan and adds a one-paragraph ADR, "services receive an initialisation context; plugin discovery is the runtime's".

## Acceptance criteria

- A test `ServiceFactory` receives a context in `create`. `pluginInstance` returns the plugin that `FakeFactoryContext` registered, and an unknown name throws.
- `pluginImplementationNames` returns the names that `FakeFactoryContext` registered for the type.
- `SchemaRegistryClientFactory` still creates a working client (its existing tests pass with the new signature).
- `git grep -n 'create(.*Config config)'` finds no `ServiceFactory` implementation on the old signature.

## Release-notes (#12) addendum

- **Breaking (SPI, before the first release):** `ServiceFactory.create(C)` becomes `create(C, ServiceInitializationContext)`, which gives services the runtime's `pluginInstance` / `pluginImplementationNames`.
