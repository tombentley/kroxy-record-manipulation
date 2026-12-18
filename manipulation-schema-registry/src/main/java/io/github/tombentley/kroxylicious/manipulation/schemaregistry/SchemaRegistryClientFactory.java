/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;
import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

import edu.umd.cs.findbugs.annotations.Nullable;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * Named service factory for the schema registry client shared by the plugin's instances.
 *
 * <p>Works with Confluent ccompat-compatible registries, including Apicurio (e.g. pointing {@code url} at
 * Apicurio's ccompat base, such as {@code https://host/apis/ccompat/v7}; the base path is preserved).</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * services:
 *   - name: registry
 *     type: SchemaRegistryClientFactory
 *     config:
 *       url: https://kafka-schema-registry.example.com   # required, http or https; a base path is preserved
 *       basicAuthUserInfo: "key:secret"                  # optional; HTTP Basic credentials (e.g. Confluent Cloud key and secret)
 *       requestTimeout: 2s                               # optional; per-request timeout (default 2s)
 *       maxCacheEntries: 1024                            # optional; LRU bound on cached entries (default 1024)
 *       negativeCacheTtl: 30s                            # optional; how long known-bad ids — unknown (404) or unusable (content) — are cached (default 30s; 0s disables)
 *       compilerDefaults:                                # optional; filter-wide compiler wirings — one entry per enumerated compiler to bind
 *         - plugin: AvroSchemaCompiler                    # the SchemaCompiler plugin implementation name (required)
 *           config: { preFlightWalk: false }              # required; bound strictly against the plugin's @Plugin(configType = …) — use {} for an empty block
 * }</pre>
 *
 * <p>{@code basicAuthUserInfo} is stored in the proxy configuration in plaintext. There is no
 * secret-resolution surface yet, so protect the file (file permissions); Kroxylicious will gain one eventually.</p>
 *
 * <p>Custom TLS trust stores are not a configuration surface; use the proxy's JVM SSL configuration
 * (for example {@code -Djavax.net.ssl.trustStore}) when the registry's certificate is not publicly trusted.</p>
 *
 * <p>The factory enumerates the schema compilers the proxy runtime has discovered (plugin type
 * {@link SchemaCompiler}) and hands the resolved set to the client — the client itself performs no discovery.
 * A class reported under more than one name (simple and fully qualified) is used once; an enumerated compiler
 * with no bound configuration is used on its built-in defaults. The resolved map is logged at startup, one
 * line per flavor loaded: raw type → tree-type token → class → code source → wiring. Two loaded compilers providing
 * the same (raw type, tree type) capability fail startup, naming both classes and code sources; likewise two
 * loaded compilers reporting the same tree-type token from different classes.</p>
 *
 * <p>{@code compilerDefaults} binds configuration to an enumerated compiler: the {@code plugin} member names the
 * SchemaCompiler plugin implementation, and {@code config} is bound strictly against that plugin's
 * {@code @Plugin(configType = …)} at configuration-parse time — an unknown implementation name, an unknown key
 * in the block, or a missing {@code config} fails the configuration parse before this factory does anything.
 * At creation, every entry is validated against the loaded compilers (an entry naming no loaded compiler, or two
 * entries resolving to the same compiler, fails startup naming the entry and the loaded names) and each bound
 * wiring is initialised exactly once, before first use: {@code initialize(config)} produces the opaque,
 * value-equal wiring token, {@code create(token)} produces the compiling instance — the enumerated (factory)
 * instance is never used for work. The wired instances are retained by the client, which holds the wirings
 * read-only and exposes each bound configuration to steps ({@code SchemaRegistryClient.compilerWiring(String)});
 * the tokens never leave the client. An enumerated compiler with no bound entry is used as-is — initialisation
 * is not called, and unconfigured deployments pay nothing. {@code config} is required on every entry; use
 * {@code config: {}} for a compiler whose configuration block is empty.</p>
 */
@Plugin(configType = SchemaRegistryClientFactory.Config.class)
public final class SchemaRegistryClientFactory implements ServiceFactory<SchemaRegistryClientFactory.Config, SchemaRegistryClient> {

    private static final org.slf4j.Logger LOG = getLogger(SchemaRegistryClientFactory.class);

    private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(2);
    private static final int DEFAULT_MAX_CACHE_ENTRIES = 1024;
    private static final Duration DEFAULT_NEGATIVE_CACHE_TTL = Duration.ofSeconds(30);

    /**
     * Creates the factory.
     */
    public SchemaRegistryClientFactory() {
        // created by the plugin framework
    }

    /**
     * One {@code compilerDefaults} entry: the enumerated {@link SchemaCompiler} to wire, and the configuration
     * bound to it. The {@code plugin} member names the plugin implementation; {@code config} is bound by the
     * proxy's configuration parser, strictly, against that plugin's {@code @Plugin(configType = …)}.
     * @param plugin the SchemaCompiler plugin implementation name (required, never empty); resolved at
     *               configuration-parse time — a name naming no loaded compiler fails startup
     * @param config the compiler's own configuration (required); strictly bound at parse time against that
     *               plugin's configuration type — an unknown key or a missing/unbindable block fails configuration
     *               parse before the service is created; use {@code {}} for a compiler whose configuration is empty
     */
    public record CompilerDefault(@JsonProperty(required = true) @PluginImplName(SchemaCompiler.class) String plugin,
                                  @JsonProperty(required = true) @PluginImplConfig(implNameProperty = "plugin") Object config) {

        /**
         * Applies defaults and validates the members.
         */
        public CompilerDefault {
            Objects.requireNonNull(plugin, "compilerDefaults[].plugin must not be null");
            if (plugin.isEmpty()) {
                throw new IllegalArgumentException("compilerDefaults[].plugin must not be empty");
            }
            Objects.requireNonNull(config,
                    "compilerDefaults[].config must not be null for plugin '" + plugin
                            + "'; write config: {} for a compiler whose configuration block is empty");
        }
    }

    /**
     * Configuration for the service.
     * @param url the base URL of the registry, e.g. {@code https://kafka-schema-registry.example.com} (required);
     *        a base path is preserved (e.g. {@code https://host/apis/ccompat/v7}); a query string, fragment or
     *        userinfo are rejected
     * @param basicAuthUserInfo optional HTTP Basic credentials as {@code user:password} — stored in plaintext,
     *        see the note above
     * @param requestTimeout optional per-request timeout (default 2s); spellings like {@code 2s}, {@code 500ms}
     * @param maxCacheEntries optional maximum number of cached entries — schemas and known-bad ids — evicting least-recently-used first (default 1024)
     * @param negativeCacheTtl optional duration to cache "schema id not registered" (404) and registry-content
     *        (unparseable/uncompilable) responses as known-bad ids (default 30s; 0s disables); both count
     *        toward {@code maxCacheEntries}; a per-flavor compile failure is recorded on the positively cached
     *        entry (no TTL) — re-fetches never recompile a recorded failure
     * @param compilerDefaults optional filter-wide compiler wirings — one {@link CompilerDefault} per enumerated
     *        compiler to bind; unbound compilers run on their built-in defaults and are never initialised
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String url,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String basicAuthUserInfo,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration requestTimeout,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer maxCacheEntries,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration negativeCacheTtl,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<CompilerDefault> compilerDefaults) {

        /**
         * Defensively copies the wiring list; rejects null entries.
         */
        public Config {
            if (compilerDefaults != null) {
                for (CompilerDefault entry : compilerDefaults) {
                    Objects.requireNonNull(entry, "compilerDefaults must not contain null entries");
                }
            }
            compilerDefaults = compilerDefaults == null ? null : List.copyOf(compilerDefaults);
        }
    }

    /**
     * Creates the shared client. Schema compilers are enumerated through the initialization context — the
     * runtime's plugin registry, valid only for the duration of this call — de-duplicated by class, and
     * validated (a duplicate capability fails creation, naming both classes and code sources). Each bound
     * {@code compilerDefaults} wiring is initialised exactly once — {@code initialize(config)} then
     * {@code create(token)} — before the client is returned; the wired instances, never the enumerated
     * singletons, are retained for work. The wirings are held read-only by the client and exposed to steps
     * keyed by every name the runtime reported for the bound compiler; the resolved map is logged at startup,
     * one line per flavor, naming the wiring in effect (or {@code default}).
     *
     * @param config the service's configuration
     * @param context the initialization context for this call; valid only for the duration of this call
     * @return the shared client, closed by the filter at shutdown
     */
    @Override
    public SchemaRegistryClient create(Config config, ServiceInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        URI uri = parseUrl(config.url());
        if (config.basicAuthUserInfo() != null && config.basicAuthUserInfo().isBlank()) {
            throw new PluginConfigurationException("basicAuthUserInfo must not be blank; use \"user:password\"");
        }
        Duration requestTimeout = config.requestTimeout() == null ? DEFAULT_REQUEST_TIMEOUT : config.requestTimeout();
        if (requestTimeout.isZero() || requestTimeout.isNegative()) {
            throw new PluginConfigurationException("requestTimeout must be positive, e.g. 2s");
        }
        rejectSubMillisecondPrecision(requestTimeout, "requestTimeout");
        int maxCacheEntries = config.maxCacheEntries() == null ? DEFAULT_MAX_CACHE_ENTRIES : config.maxCacheEntries();
        if (maxCacheEntries < 1) {
            throw new PluginConfigurationException("maxCacheEntries must be at least 1");
        }
        Duration negativeCacheTtl = config.negativeCacheTtl() == null ? DEFAULT_NEGATIVE_CACHE_TTL : config.negativeCacheTtl();
        if (negativeCacheTtl.isNegative()) {
            throw new PluginConfigurationException("negativeCacheTtl must be zero (disabled) or positive");
        }
        rejectSubMillisecondPrecision(negativeCacheTtl, "negativeCacheTtl");
        Enumeration enumeration = enumerateCompilers(context, config.compilerDefaults());
        return new SchemaRegistryClient(uri, config.basicAuthUserInfo(), requestTimeout, maxCacheEntries,
                negativeCacheTtl, enumeration.compilers(), enumeration.wirings());
    }

    /** A resolved compiler plus the wiring bound to it, or null for one running on its built-in defaults. */
    private record LoadedCompiler(SchemaCompiler compiler, @Nullable CompilerDefault entry) {}

    /** The outcome of enumerating (and wiring) the loaded compilers. */
    private record Enumeration(SchemaCompilers compilers, Map<String, Object> wirings) {}

    private Enumeration enumerateCompilers(ServiceInitializationContext context,
                                           @Nullable List<CompilerDefault> compilerDefaults) {
        List<String> reportedNames = new ArrayList<>(context.pluginImplementationNames(SchemaCompiler.class));
        Map<String, SchemaCompiler> byName = new HashMap<>();
        List<SchemaCompiler> loaded = new ArrayList<>();
        for (String name : reportedNames) {
            SchemaCompiler compiler = context.pluginInstance(SchemaCompiler.class, name);
            if (compiler == null) {
                throw new PluginConfigurationException(
                        "the runtime's plugin registry reported the schema compiler '" + name + "' but resolved no instance for it");
            }
            // the runtime reports a class under both its simple and its fully qualified name — use it once
            byName.put(name, compiler);
            if (loaded.stream().noneMatch(c -> c.getClass() == compiler.getClass())) {
                loaded.add(compiler);
            }
        }
        List<String> loadedNames = reportedNames.stream().distinct().sorted(String.CASE_INSENSITIVE_ORDER).toList();
        String loadedDescription = loadedNames.isEmpty() ? "<none>" : String.join(", ", loadedNames);
        Map<Class<?>, CompilerDefault> entryByClass = validateWirings(compilerDefaults, byName, loadedDescription);
        // initialise each bound wiring exactly once, before first use — the enumerated factory instances are never used for work
        Map<String, Object> wirings = new HashMap<>();
        List<LoadedCompiler> resolved = new ArrayList<>();
        for (SchemaCompiler compiler : loaded) {
            CompilerDefault entry = entryByClass.get(compiler.getClass());
            if (entry == null) {
                resolved.add(new LoadedCompiler(compiler, null));
                continue;
            }
            SchemaCompiler created = wire(compiler, entry);
            resolved.add(new LoadedCompiler(created, entry));
            // the wiring is recorded under every name the runtime reported for the bound compiler,
            // so either spelling resolves it for a step
            for (Map.Entry<String, SchemaCompiler> reported : byName.entrySet()) {
                if (reported.getValue().getClass() == compiler.getClass()) {
                    wirings.put(reported.getKey(), entry.config());
                }
            }
        }
        final SchemaCompilers compilers;
        try {
            compilers = SchemaCompilers.of(resolved.stream().map(LoadedCompiler::compiler).toList());
        }
        catch (IllegalStateException e) {
            // duplicate capability or shared tree-type token — fail startup, naming the offenders (and their classes and code sources)
            throw new PluginConfigurationException(e.getMessage(), e);
        }
        if (compilers.all().isEmpty()) {
            LOG.info("no schema compilers are registered; every fetched schema will be unsupported");
            return new Enumeration(compilers, Map.of());
        }
        for (LoadedCompiler entry : resolved) {
            SchemaCompiler compiler = entry.compiler();
            String scope = entry.entry() == null ? "default"
                    : "filter-wide (compilerDefaults entry '" + entry.entry().plugin() + "')";
            // raw type → token → class → code source → wiring
            LOG.info("schema compiler loaded: {} → {} → {} wiring: {}", compiler.rawSchemaType(),
                    compiler.treeType().name(), SchemaCompilers.describe(compiler), scope);
        }
        return new Enumeration(compilers, wirings);
    }

    private static Map<Class<?>, CompilerDefault> validateWirings(@Nullable List<CompilerDefault> compilerDefaults,
                                                                  Map<String, SchemaCompiler> byName,
                                                                  String loadedDescription) {
        Map<Class<?>, CompilerDefault> entryByClass = new HashMap<>();
        if (compilerDefaults == null) {
            return entryByClass;
        }
        for (CompilerDefault entry : compilerDefaults) {
            SchemaCompiler compiler = byName.get(entry.plugin());
            if (compiler == null) {
                throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                        + "' names no loaded schema compiler; loaded schema compilers: " + loadedDescription);
            }
            CompilerDefault previous = entryByClass.putIfAbsent(compiler.getClass(), entry);
            if (previous != null) {
                throw new PluginConfigurationException("compilerDefaults has duplicate entries for schema compiler '"
                        + entry.plugin() + "' (as '" + previous.plugin() + "' and '" + entry.plugin()
                        + "'); loaded schema compilers: " + loadedDescription);
            }
        }
        return entryByClass;
    }

    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null tokens; fail with a legible message
    private static SchemaCompiler wire(SchemaCompiler compiler, CompilerDefault entry) {
        final CompilerInitialization token;
        try {
            token = compiler.initialize(entry.config());
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                    + "' failed to initialize schema compiler " + SchemaCompilers.describe(compiler)
                    + ": " + e.getMessage(), e);
        }
        if (token == null) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                    + "' failed to initialize schema compiler " + SchemaCompilers.describe(compiler)
                    + ": initialize returned a null wiring token");
        }
        final SchemaCompiler created;
        try {
            created = compiler.create(token);
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                    + "' failed to create the schema compiler " + SchemaCompilers.describe(compiler)
                    + ": " + e.getMessage(), e);
        }
        if (created == null) {
            throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                    + "' failed to create the schema compiler " + SchemaCompilers.describe(compiler)
                    + ": create returned a null instance");
        }
        return created;
    }

    private static void rejectSubMillisecondPrecision(Duration duration, String key) {
        if (duration.toNanos() % 1_000_000 != 0) {
            throw new PluginConfigurationException(
                    key + " has sub-millisecond precision (" + duration + "); the registry client works in whole milliseconds");
        }
    }

    private static URI parseUrl(@Nullable String url) {
        if (url == null || url.isBlank()) {
            throw new PluginConfigurationException("url must be configured, e.g. url: https://kafka-schema-registry.example.com");
        }
        final URI uri;
        try {
            uri = new URI(url.trim());
        }
        catch (URISyntaxException e) {
            throw new PluginConfigurationException("url is not a valid URI: " + e.getMessage(), e);
        }
        String scheme = uri.getScheme();
        if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw new PluginConfigurationException("url must have an http or https scheme, got: " + url);
        }
        if (uri.getHost() == null) {
            throw new PluginConfigurationException("url must have a host, got: " + url);
        }
        if (uri.getUserInfo() != null) {
            throw new PluginConfigurationException(
                    "url must not carry userinfo; use basicAuthUserInfo instead, got: " + url);
        }
        if (uri.getQuery() != null || uri.getFragment() != null) {
            throw new PluginConfigurationException(
                    "url must not carry a query string or fragment, got: " + url);
        }
        return uri;
    }
}
