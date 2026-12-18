/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.spi.service.ServiceInitializationContext;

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
 */
@Plugin(configType = SchemaRegistryClientFactory.Config.class)
public final class SchemaRegistryClientFactory implements ServiceFactory<SchemaRegistryClientFactory.Config, SchemaRegistryClient> {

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
     *        toward {@code maxCacheEntries}
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String url,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String basicAuthUserInfo,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration requestTimeout,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer maxCacheEntries,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Duration negativeCacheTtl) {}

    /**
     * Creates the shared client. The initialization context is unused at present; it is carried by the SPI
     * contract and will be used when schema-compiler plugin discovery lands.
     *
     * @param config the service's configuration
     * @param context the initialization context for this call; valid only for the duration of this call
     * @return the shared client, closed by the filter at shutdown
     */
    @Override
    public SchemaRegistryClient create(Config config, ServiceInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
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
        return new SchemaRegistryClient(uri, config.basicAuthUserInfo(), requestTimeout, maxCacheEntries, negativeCacheTtl);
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
