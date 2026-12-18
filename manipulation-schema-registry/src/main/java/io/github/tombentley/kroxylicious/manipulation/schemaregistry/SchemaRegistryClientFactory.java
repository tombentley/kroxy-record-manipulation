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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

import static org.slf4j.LoggerFactory.getLogger;

/**
 * Named service factory for the schema registry client shared by the enforcement plugin's instances.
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
 * line per flavor loaded: raw type → tree-type token → class → code source. Two loaded compilers providing
 * the same (raw type, tree type) capability fail startup, naming both classes and code sources; likewise two
 * loaded compilers reporting the same tree-type token from different classes.</p>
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
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String url,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String basicAuthUserInfo,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration requestTimeout,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer maxCacheEntries,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration negativeCacheTtl) {}

    /**
     * Creates the shared client. Schema compilers are enumerated through the initialization context — the
     * runtime's plugin registry, valid only for the duration of this call — de-duplicated by class, and
     * validated (a duplicate capability fails creation, naming both classes and code sources). The resolved
     * map is logged at startup, one line per flavor.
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
        SchemaCompilers compilers = enumerateCompilers(context);
        return new SchemaRegistryClient(uri, config.basicAuthUserInfo(), requestTimeout, maxCacheEntries,
                negativeCacheTtl, compilers);
    }

    private static SchemaCompilers enumerateCompilers(ServiceInitializationContext context) {
        List<SchemaCompiler> found = new ArrayList<>();
        Set<Class<?>> seen = new HashSet<>();
        for (String name : context.pluginImplementationNames(SchemaCompiler.class)) {
            SchemaCompiler compiler = context.pluginInstance(SchemaCompiler.class, name);
            if (compiler == null) {
                throw new PluginConfigurationException(
                        "the runtime's plugin registry reported the schema compiler '" + name + "' but resolved no instance for it");
            }
            // the runtime reports a class under both its simple and its fully qualified name — use it once
            if (seen.add(compiler.getClass())) {
                found.add(compiler);
            }
        }
        final SchemaCompilers resolved;
        try {
            resolved = SchemaCompilers.of(found);
        }
        catch (IllegalStateException e) {
            // duplicate capability or shared tree-type token — fail startup, naming the offenders (and their classes and code sources)
            throw new PluginConfigurationException(e.getMessage(), e);
        }
        if (resolved.all().isEmpty()) {
            LOG.info("no schema compilers are registered; every fetched schema will be unsupported");
            return resolved;
        }
        for (SchemaCompiler compiler : resolved.all()) {
            // raw type → token → class → code source
            LOG.info("schema compiler loaded: {} → {} → {}", compiler.rawSchemaType(),
                    compiler.treeType().name(), SchemaCompilers.describe(compiler));
        }
        return resolved;
    }

    private static void rejectSubMillisecondPrecision(Duration duration, String key) {
        if (duration.toNanos() % 1_000_000 != 0) {
            throw new PluginConfigurationException(
                    key + " has sub-millisecond precision (" + duration + "); the registry client works in whole milliseconds");
        }
    }

    private static URI parseUrl(String url) {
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
