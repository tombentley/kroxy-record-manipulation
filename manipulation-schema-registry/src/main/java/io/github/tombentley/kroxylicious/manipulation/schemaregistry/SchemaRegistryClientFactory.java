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

import io.github.tombentley.kroxylicious.manipulation.filter.service.ServiceFactory;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;

/**
 * Named service factory for the schema registry client shared by the enforcement plugin's instances.
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * services:
 *   - name: registry
 *     type: SchemaRegistryClientFactory
 *     config:
 *       url: https://kafka-schema-registry.example.com   # required, http or https
 *       basicAuthUserInfo: "key:secret"                  # optional; HTTP Basic credentials (e.g. Confluent Cloud key and secret)
 *       requestTimeoutMs: 2000                           # optional; per-request timeout (default 2000)
 *       maxCacheEntries: 1024                            # optional; bounds the schema cache (default 1024)
 *       negativeCacheTtlMs: 30000                        # optional; how long "schema id unknown" is cached (default 30000; 0 disables)
 * }</pre>
 *
 * <p>Custom TLS trust stores are not a configuration surface; use the proxy's JVM SSL configuration
 * (for example {@code -Djavax.net.ssl.trustStore}) when the registry's certificate is not publicly trusted.</p>
 */
@Plugin(configType = SchemaRegistryClientFactory.Config.class)
public final class SchemaRegistryClientFactory implements ServiceFactory<SchemaRegistryClientFactory.Config, SchemaRegistryClient> {

    private static final long DEFAULT_REQUEST_TIMEOUT_MS = 2000;
    private static final int DEFAULT_MAX_CACHE_ENTRIES = 1024;
    private static final long DEFAULT_NEGATIVE_CACHE_TTL_MS = 30_000;

    /**
     * Creates the factory.
     */
    public SchemaRegistryClientFactory() {
        // created by the plugin framework
    }

    /**
     * Configuration for the service.
     * @param url the base URL of the registry, e.g. {@code https://kafka-schema-registry.example.com} (required)
     * @param basicAuthUserInfo optional HTTP Basic credentials as {@code user:password}
     * @param requestTimeoutMs optional per-request timeout in milliseconds (default 2000)
     * @param maxCacheEntries optional maximum number of cached schemas, evicting least-recently-used first (default 1024)
     * @param negativeCacheTtlMs optional milliseconds to cache "schema id not registered" responses (default 30000; 0 disables)
     */
    public record Config(@JsonProperty String url,
                         @JsonProperty String basicAuthUserInfo,
                         @JsonProperty Long requestTimeoutMs,
                         @JsonProperty Integer maxCacheEntries,
                         @JsonProperty Long negativeCacheTtlMs) {}

    @Override
    public SchemaRegistryClient create(Config config) {
        Objects.requireNonNull(config, "config must not be null");
        URI uri = parseUrl(config.url());
        if (config.basicAuthUserInfo() != null && config.basicAuthUserInfo().isBlank()) {
            throw new PluginConfigurationException("basicAuthUserInfo must not be blank; use \"user:password\"");
        }
        long requestTimeoutMs = config.requestTimeoutMs() == null ? DEFAULT_REQUEST_TIMEOUT_MS : config.requestTimeoutMs();
        if (requestTimeoutMs <= 0) {
            throw new PluginConfigurationException("requestTimeoutMs must be positive, e.g. 2000");
        }
        int maxCacheEntries = config.maxCacheEntries() == null ? DEFAULT_MAX_CACHE_ENTRIES : config.maxCacheEntries();
        if (maxCacheEntries < 1) {
            throw new PluginConfigurationException("maxCacheEntries must be at least 1");
        }
        long negativeCacheTtlMs = config.negativeCacheTtlMs() == null ? DEFAULT_NEGATIVE_CACHE_TTL_MS : config.negativeCacheTtlMs();
        if (negativeCacheTtlMs < 0) {
            throw new PluginConfigurationException("negativeCacheTtlMs must be zero (disabled) or positive");
        }
        return new SchemaRegistryClient(uri, config.basicAuthUserInfo(), Duration.ofMillis(requestTimeoutMs),
                maxCacheEntries, negativeCacheTtlMs);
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
        return uri;
    }
}
