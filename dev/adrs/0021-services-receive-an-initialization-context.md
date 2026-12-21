# 0021. Services receive an initialization context; plugin discovery is the runtime's; enumerated plugins initialize through the factory/create pattern

Status: Accepted
Date: 2026-12-18
Origin: `dev/plans/2026-12-service-factory-context.md` (deleted; see git history), #33;
`9b91a38` (SPI step) and the docs change that retired the plan

## Decision

`ServiceFactory.create` takes a `ServiceInitializationContext` — valid only during
`create`, on the startup thread, not to be retained — exposing `pluginInstance` and
`pluginImplementationNames`, both delegated to the runtime's plugin registry; a service
never runs its own `ServiceLoader`, and the registry binds nothing, so any configuration
an enumerated plugin receives flows from a YAML declaring site, never from the registry.
The change replaced `create(C)` outright before the first release (the old signature never
shipped); the same holds for the enumerated-plugin pattern the context enables: a plugin
found by class enumeration, not named in the Proxy User's YAML, takes its configuration
from a `{plugin, config}` block on the *enumerating* plugin's own config, bound strictly
by the proxy's parser against the enumerated plugin's `@Plugin(configType = …)` (the
Kroxylicious `RecordEncryption`/`KmsService` pattern), and initializes exactly once per
wiring, before first use, through a two-phase contract — `initialize(Object boundConfig)`
producing an opaque, value-equal wiring token, then `create(token)` returning the working
instance — so that identical overrides bound in different scopes produce equal tokens, and
a wired instance can later be memoized on the token without any SPI signature moving.
Wirings are immutable and thread-safe after initialization; the enumerated factory instance
is never used for work; an enumerated plugin with no bound entry is used on its built-in
defaults and is not initialized; whole-config replacement is keyed by plugin implementation
name and is never field-wise.

## Consequences

- Deferred instantiation and wiring memoization are enabled by this contract but
  deliberately not implemented; landing them later is an internal change to the enumerator,
  not an SPI change.
- `ServiceInitializationContext` is the only context with `pluginImplementationNames`; a
  service is not a step, so the step-facing contexts gain nothing. Services do not gain
  `serviceClient` for their own dependencies — that waits for a real need.
- `manipulation-schema-registry`'s `SchemaRegistryClientFactory` is the intended first
  consumer (it enumerates `SchemaCompiler` plugins); until it wires them, the context is
  available but unused there.
