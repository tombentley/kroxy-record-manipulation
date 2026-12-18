# Plan — Initialisation context for `ServiceFactory` and the enumerated-plugin pattern (#33)

**Status:** step 1 implemented (`feat(spi)!: ServiceFactory gets a ServiceInitializationContext`); step 2 outstanding (docs). Prerequisite for step 2 of `dev/plans/2026-12-format-extraction.md` (PR #31), whose `SchemaRegistryClientFactory` discovers `SchemaCompiler` plugins through this context. Originally added from review of the format-extraction plan (PR #31 thread); **revised 2026-12-17 on `plan-format-modules`** when the review found that enumerated plugins cannot receive configuration at all today — the plan now specifies, alongside the context, the normative *enumerated-plugin* pattern (how a plugin that is found by class enumeration, not by its own YAML declaration, still binds config and initialises), with Kroxylicious `RecordEncryption`/`KmsService` as the prior art.

**Sequencing:** executes before `2026-12-format-extraction.md` step 2. The compiler SPI that consumes this pattern (`SchemaCompiler.initialize`/`create`, `CompilerInitialization`) is specified in the format-extraction plan; this plan specifies the pattern itself and the parts of it that live in `manipulation-spi`/`manipulation-filter`.

## Goal

1. Give named services access to the proxy runtime's plugin registry, so they never run their own `ServiceLoader`.
2. Specify the contract by which an **enumerated plugin** — one discovered by another plugin rather than by its own YAML declaration — receives the configuration bound for it, and initialises exactly once, before first use.

## Non-goals

- `serviceClient` on the new context. Services depending on other services raise ordering and lifecycle questions; that waits for a real need.
- Adding `pluginImplementationNames` to `TransformInitializationContext` / `PayloadInitializationContext`.
- Any change to how services are declared in configuration, or to their lifecycle.
- `serviceClient`-style access **to** the compiler wirings from any step: wirings are reached through the owning service, not through a new context member (format-extraction plan, §1.3/§3).
- **Implementation** of wiring memoisation / deferred creation. The contract is specified so it can be added later without SPI changes (see below); nothing in this plan builds it.
- Runtime `configType` lookup for plugins. Binding of nested plugin config happens in the proxy's config parser (it already looks up `@Plugin(configType = …)` by name); no new runtime API is needed or exposed.

## Part 1 — `ServiceInitializationContext`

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
- **Instance creation is `ServiceLoader`-singleton-based and binds nothing.** `pluginInstance` returns the runtime-registry instance (typically a shared, config-free provider singleton). Any configuration an enumerated plugin receives therefore flows from a YAML declaring site — the enumerator's own config — and never from the registry. There is no per-class binding step for enumerated plugins; pretending otherwise is what made compilers unconfigurable (see Part 2). The javadoc says this plainly.

## Part 2 — The enumerated-plugin pattern

A plugin whose implementation name is **not** named in the Proxy User's own YAML — found by enumerating a plugin type — cannot receive configuration today: nothing binds against its `@Plugin(configType = …)` at its own declaration site, because it has no declaration site. The fix is not a new runtime binding API; it is the pattern Kroxylicious already uses.

### Prior art: `RecordEncryption` and `KmsService`

```yaml
encryption:
  kms: TestKmsEncryption          # the enumerated service, by plugin implementation name
  kmsConfig:                      # its configuration, bound by the proxy's config parser against
    key: secret                   # TestKmsEncryption's @Plugin(configType = …), strictly
```

(`RecordEncryptionConfig`: `@PluginImplName(KmsService.class) String kms`, `@PluginImplConfig(implNameProperty = "kms") Object kmsConfig`.)

```java
KmsService<Object, K, E> kmsPlugin = context.pluginInstance(KmsService.class, configuration.kms());
kmsPlugin.initialize(configuration.kmsConfig());
Kms<K, E> kms = kmsPlugin.buildKms();
```

Configuration binding happens once, at the **proxy's parse of the enumerating plugin's own config** — the `@PluginImplName`/`@PluginImplConfig` pair, the same machinery as record-scope steps, named services, `Chain`, `ApplyTo` and the KMS selector. Instantiation happens through the runtime registry. Initialisation happens in the enumerator, exactly once, before use. No configuration is bound a second time, and no plugin binds its own.

### The normative pattern

1. **The enumerator's config carries the bound blocks**, as a `List<CompilerDefault>`-style list of `{plugin, config}` (named per use site; the record below is the shape), using `@PluginImplName(EnumeratedPlugin.class)` on the `plugin` member and `@PluginImplConfig(implNameProperty = "plugin")` on `config`:

   ```java
   public record CompilerDefault(@JsonProperty(required = true) @PluginImplName(SchemaCompiler.class) String plugin,
                                 @PluginImplConfig(implNameProperty = "plugin") @Nullable Object config) {}
   ```

   Binding is the proxy's, at parse time, strictly: an unknown plugin name, an unknown key inside a bound config, or a missing required member fails the Proxy User's config parse, before this filter does anything. Entries bind independently; nothing is merged.
2. **Enumeration de-duplicates by `Class`** (the runtime reports both simple and fully qualified names), resolves instances through `context.pluginInstance(EnumeratedPlugin.class, entry.plugin())`, and **validates that every bound entry names a loaded plugin** — an unknown name fails startup naming the entry and the loaded names. Duplicate entries for the same plugin fail startup.
3. **The enumerator invokes the enumerated plugin's initialisation phase exactly once per wiring, before first use, on the startup thread.** Failure is a `RuntimeException`, surfaced as a startup failure naming the plugin implementation and the site.
4. **An enumerated plugin with no bound entry is used on its documented built-in defaults and its initialisation phase is not called** — zero cost, zero behaviour change for unconfigured deployments.
5. **Wirings are immutable after initialisation and safe to share across threads.** The enumerated (factory) instance is never used for work; the enumerator uses the instance its initialisation produced.
6. **Whole-config replacement, keyed by plugin implementation name.** A narrower scope that binds a config for a plugin *replaces that plugin's config wholesale* — never field-wise, because config types need not be flat scalar maps. Compilers not named in the narrower scope keep the broader wiring. Verbosity is accepted: restatement is rare, and silence is the default that keeps deployments simple.

### The two-phase contract for enumerated plugins with configuration

Specified here so the enumerated interfaces adopt it consistently; the `SchemaCompiler` instantiation is in the format-extraction plan. The shape, adapted from `KmsService.initialize(C)`/`buildKms()`. **This plan owns the two-phase enumerated-plugin contract and the value-equality requirement for wiring tokens; consuming plans (e.g. `2026-12-format-extraction.md`, which instantiates the contract for `SchemaCompiler`) reference it rather than re-specifying it.**

```java
// Phase 1 — binds the already-YAML-bound configuration into this plugin's wiring.
// Cheap, pure, no I/O, no resources. Validation failures are RuntimeExceptions → startup failure.
CompilerInitialization initialize(Object boundConfig);

// Phase 2 — returns the wired, compiling instance for a token produced by initialize().
// May be deferred (e.g. to step configure time). Memoize-able on the token.
SchemaCompiler create(CompilerInitialization initialization);
```

- `CompilerInitialization` (schema-model, format-extraction plan) is an **opaque marker interface with value equality** (`equals`/`hashCode`); implementations are immutable records. It is the *wiring identity*: two scopes binding the same config produce equal tokens, so a later memoisation map keyed by token creates one wired instance for both. That is how "payload pipelines with identical overrides share one compiler" becomes a safe addition later.
- Config-less plugins default both phases to trivial: `initialize` returns a shared token, `create` returns `this`. Their enumeration cost is zero.
- The enumerated factory instance is **never** used for work. `compile()` is called only on instances returned by `create` (or on config-less providers used as-is).
- Deferred instantiation (filter-wide at filter init; pipeline-specific at step configure time) and wiring memoisation are **enabled by this contract, not implemented now**. Implementing them later is an internal change to the enumerator; no SPI signature moves.

**Explicitly rejected:**
- Binding configuration at the enumerated site through the registry (`ServiceBasedPluginFactoryRegistry` binds nothing; it instantiates provider singletons).
- A mutating `config(C)` on the enumerated instance — a `ServiceLoader` provider singleton would accumulate state across scopes, last-write-wins.
- An untyped `Map<String, Object>` block bound at configure time — works, but duplicates the proxy parser's strictness in plugin code; the list shape binds natively and fails at parse time with the proxy's own diagnostics.
- A closed record of known compilers (`avro:`, `json:` members) — not open in the formats; third-party compilers could not be configured without editing our record. The list is open: any loaded `SchemaCompiler` plugin may appear.

## Module impact

| Module | Change |
|---|---|
| `manipulation-spi` | `ServiceInitializationContext` (new); `ServiceFactory.create` signature; `spi.service` `package-info`; README (named-service row and design note) |
| `manipulation-filter` | `createServices` passes a context wrapping `FilterFactoryContext`; README FR-CFG-06 evidence |
| `manipulation-schema-registry` | `SchemaRegistryClientFactory.create` takes the context; it does not use it yet (compiler discovery lands with #31, which builds the factory's filter-wide wirings there); README unchanged in substance |
| test factories | `TestServiceFactory`, `RecordManipulationTest.RecordingServiceFactory` and any other test `ServiceFactory` take the new signature |
| `docs/` | `proc-writing-a-named-service.adoc` (example and text); plugin-developer guide gains the "Initialising plugins you enumerate" recipe — KmsService walkthrough, the two-phase contract, the memoisation-enabling property of value-equal wiring tokens; `spi-compatibility.adoc` (the `ServiceFactory` entries note the signature change before the first release, not a break) |

**Threat model:** no new trust boundary. A service could already load any class on its classpath, and the context only exposes what the runtime has already discovered. Configuration bound for enumerated plugins is Proxy User input, parsed by the same trusted proxy parser as everything else in the filter config; a bad binding fails startup, never a record path. `manipulation-spi`'s README states that.

## Tasks

1. `feat(spi)!: ServiceFactory gets a ServiceInitializationContext`. This is one atomic change across `manipulation-spi`, `manipulation-filter`, `manipulation-schema-registry` and the test factories, because the build breaks otherwise. Module READMEs are updated in the same change (AGENTS.md).
2. `docs: named-service guide and plugin-developer guide`, plus the #12 release-note line. This final PR deletes this plan and adds a one-paragraph ADR, "services receive an initialisation context; plugin discovery is the runtime's; enumerated plugins initialise through the factory/create pattern".

## Acceptance criteria

- A test `ServiceFactory` receives a context in `create`. `pluginInstance` returns the plugin that `FakeFactoryContext` registered, and an unknown name throws.
- `pluginImplementationNames` returns the names that `FakeFactoryContext` registered for the type.
- `SchemaRegistryClientFactory` still creates a working client (its existing tests pass with the new signature).
- `git grep -n 'create(.*Config config)'` finds no `ServiceFactory` implementation on the old signature.
- A test enumerated plugin with a bound `{plugin, config}` entry: bound at parse time by the proxy parser; initialised exactly once before first use; the instance returned by its create-phase (not the factory singleton) performs the work; an entry naming an unloaded plugin fails startup naming the entry and the loaded names; a duplicate entry fails startup.
- The plugin-developer guide's "Initialising plugins you enumerate" section exists and covers the KmsService walkthrough and the value-equality property of wiring tokens.

## Release-notes (#12) addendum

- **Breaking (SPI, before the first release):** `ServiceFactory.create(C)` becomes `create(C, ServiceInitializationContext)`, which gives services the runtime's `pluginInstance` / `pluginImplementationNames`.
- **New (SPI, before the first release):** enumerated-plugin initialisation pattern (`initialize`/`create`, value-equal wiring tokens) is specified for plugins discovered by enumeration; the `SchemaCompiler` instantiation of it is recorded in the format-extraction plan's addendum (#31). No SPI types are added here for it.
