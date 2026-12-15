/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryUnavailableException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.SchemaNotFoundException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A minimal Confluent Schema Registry client: fetches schemas by id over HTTP(S), compiles them at fetch time
 * and caches them.
 *
 * <p>Schema ids are immutable in the registry, so successfully fetched schemas are cached without a
 * time-to-live, bounded by {@code maxCacheEntries} (least-recently-used eviction). Failures to find a
 * schema are cached for {@code negativeCacheTtl} so that records referencing an unknown id do not
 * hammer the registry once per record. Registry-<em>content</em> failures — a 2xx body that is not JSON or
 * carries no textual {@code schema} member, an unparseable or uncompilable schema, or a non-404 4xx — are
 * cached for the same {@code negativeCacheTtl} as <em>poison</em> entries for the same reason: a hot topic
 * referencing a broken-but-immutable id must not re-fetch and re-compile per record. Positive, negative and
 * poison entries all count toward {@code maxCacheEntries}; set {@code negativeCacheTtl} to {@code 0s} to
 * disable both negative and poison caching. Transport failures (an unreachable registry, a 5xx) are never
 * cached.</p>
 *
 * <p>Compilation happens at fetch time, not at record time: the compiler for the registry-reported raw schema
 * type is resolved from the registered {@link SchemaCompiler}s (the built-ins {@link AvroSchemaCompiler} and
 * {@link JsonSchemaCompiler} ship with this module, plus any {@code SchemaCompiler} on the classpath made
 * discoverable through {@code META-INF/services}). A raw type with no compiler yields an entry with no
 * compiled artifact — every consumer fails it permanently, naming the raw type.</p>
 *
 * <p>Instances are thread-safe. Obtain one through the {@code SchemaRegistryClientFactory} named service,
 * or create one directly in tests.</p>
 */
public final class SchemaRegistryClient implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String V1_JSON = "application/vnd.schemaregistry.v1+json";

    private final HttpClient http;
    private final String baseUrl;
    @Nullable
    private final String authorization;
    private final Duration requestTimeout;
    private final int maxCacheEntries;
    private final Duration negativeCacheTtl;
    private final List<SchemaCompiler> compilers;
    private final Object cacheLock = new Object();
    private final LinkedHashMap<Integer, CacheEntry> cache;

    /**
     * Creates a client.
     * @param baseUrl the base URL of the registry, e.g. {@code https://kafka-schema-registry.example.com};
     *        a base path is preserved (e.g. {@code https://host/apis/ccompat/v7})
     * @param basicAuthUserInfo optional HTTP Basic credentials as {@code user:password}; null when no auth is used
     * @param requestTimeout the per-request timeout; the connect timeout is derived from it
     * @param maxCacheEntries the maximum number of cached entries (positive, negative and poison), evicting least-recently-used first
     * @param negativeCacheTtl how long to cache "schema id not registered" (404) and registry-content failures;
     *        {@code Duration.ZERO} disables both
     */
    public SchemaRegistryClient(URI baseUrl, String basicAuthUserInfo, Duration requestTimeout, int maxCacheEntries,
                                Duration negativeCacheTtl) {
        this.http = HttpClient.newBuilder()
                .connectTimeout(requestTimeout)
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        String url = baseUrl.toString();
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.authorization = basicAuthUserInfo == null ? null
                : "Basic " + Base64.getEncoder().encodeToString(basicAuthUserInfo.getBytes(StandardCharsets.UTF_8));
        this.requestTimeout = requestTimeout;
        this.maxCacheEntries = maxCacheEntries;
        this.negativeCacheTtl = negativeCacheTtl;
        this.compilers = loadCompilers();
        this.cache = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Integer, CacheEntry> eldest) {
                return size() > SchemaRegistryClient.this.maxCacheEntries;
            }
        };
    }

    /**
     * Returns the schema for the given id, fetching and caching it on first use.
     *
     * @param schemaId the registry schema id carried by the record framing
     * @return the entry (never null)
     * @throws SchemaNotFoundException if the registry has no schema with that id (permanent)
     * @throws RegistryUnavailableException if the registry cannot be reached or answers transiently — a 5xx, a network failure (temporary)
     * @throws RegistryContentException if the registry holds a schema that cannot be parsed or compiled, the response body is unusable, or the registry rejects the request (non-404 4xx) (permanent)
     */
    public SchemaEntry schemaForId(int schemaId) {
        CacheEntry cached;
        synchronized (cacheLock) {
            cached = cache.get(schemaId);
            if (cached != null) {
                if (cached.schema() != null) {
                    return cached.schema();
                }
                if (cached.untilEpochMs() > System.currentTimeMillis()) {
                    if (cached.poison() != null) {
                        throw cached.poison();
                    }
                    throw new SchemaNotFoundException(schemaId);
                }
                cache.remove(schemaId);
            }
        }
        SchemaEntry fetched = fetch(schemaId);
        synchronized (cacheLock) {
            cache.put(schemaId, CacheEntry.positive(fetched));
        }
        return fetched;
    }

    private SchemaEntry fetch(int schemaId) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + "/schemas/ids/" + schemaId))
                .timeout(requestTimeout)
                .header("Accept", V1_JSON)
                .GET();
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        final HttpResponse<String> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RegistryUnavailableException("interrupted while fetching schema id " + schemaId, e);
        }
        catch (IOException | IllegalArgumentException e) {
            throw new RegistryUnavailableException("failed to fetch schema id " + schemaId + ": " + e.getMessage(), e);
        }
        int status = response.statusCode();
        if (status == 404) {
            cacheForNegativeTtl(schemaId, CacheEntry.negative(expiry()));
            throw new SchemaNotFoundException(schemaId);
        }
        if (status >= 400 && status < 500) {
            // Non-404 4xx (e.g. 400/401/403): deterministic until the registry, its config or the
            // credentials change — permanent, fail closed (see plan decision D3), and poison-cached.
            RegistryContentException error = new RegistryContentException(
                    "schema registry returned HTTP " + status + " for schema id " + schemaId);
            cacheForNegativeTtl(schemaId, CacheEntry.poison(error, expiry()));
            throw error;
        }
        if (status < 200 || status >= 300) {
            throw new RegistryUnavailableException(
                    "schema registry returned HTTP " + status + " for schema id " + schemaId);
        }
        try {
            return parse(schemaId, response.body());
        }
        catch (RegistryContentException e) {
            cacheForNegativeTtl(schemaId, CacheEntry.poison(e, expiry()));
            throw e;
        }
    }

    private long expiry() {
        return System.currentTimeMillis() + negativeCacheTtl.toMillis();
    }

    private void cacheForNegativeTtl(int schemaId, CacheEntry entry) {
        if (negativeCacheTtl.isZero()) {
            return;
        }
        synchronized (cacheLock) {
            cache.put(schemaId, entry);
        }
    }

    private SchemaEntry parse(int schemaId, String body) {
        final JsonNode root;
        try {
            root = MAPPER.readTree(body);
        }
        catch (IOException | UncheckedIOException e) {
            throw new RegistryContentException("schema registry returned a body that is not JSON for schema id "
                    + schemaId + ": " + e.getMessage(), e);
        }
        JsonNode schemaNode = root == null ? null : root.get("schema");
        if (schemaNode == null || !schemaNode.isTextual()) {
            throw new RegistryContentException(
                    "schema registry returned no 'schema' string for schema id " + schemaId);
        }
        JsonNode typeNode = root.get("schemaType");
        // registries predating schemaType omit it; such schemas can only be Avro. The raw type is carried
        // verbatim in the entry; compilers are matched case-insensitively.
        String rawType = typeNode == null || typeNode.isNull() ? "AVRO" : typeNode.asText().trim();
        String schemaString = schemaNode.asText();
        SchemaCompiler compiler = compilers.stream()
                .filter(c -> c.rawSchemaType().equalsIgnoreCase(rawType))
                .findFirst()
                .orElse(null);
        if (compiler == null) {
            return SchemaEntry.unsupported(schemaId, rawType);
        }
        return SchemaEntry.compiled(schemaId, rawType, compiler.compile(schemaId, schemaString));
    }

    /**
     * Built-in compilers always win their own raw type; classpath registrants (via {@code META-INF/services})
     * add the rest. Order does not matter beyond that: the first match on a raw type is used.
     */
    private static List<SchemaCompiler> loadCompilers() {
        List<SchemaCompiler> compilers = new ArrayList<>(List.of(new AvroSchemaCompiler(), new JsonSchemaCompiler()));
        ServiceLoader.load(SchemaCompiler.class).forEach(compiler -> {
            boolean alreadyKnown = compilers.stream()
                    .anyMatch(existing -> existing.rawSchemaType().equalsIgnoreCase(compiler.rawSchemaType()));
            if (!alreadyKnown) {
                compilers.add(compiler);
            }
        });
        return List.copyOf(compilers);
    }

    /** Visible for testing: the number of entries currently held (positive, negative and poison). */
    int cacheSize() {
        synchronized (cacheLock) {
            return cache.size();
        }
    }

    @Override
    public void close() {
        // HttpClient holds no closeable resources; the cache is dropped with the instance
    }

    private record CacheEntry(@Nullable SchemaEntry schema, @Nullable RegistryContentException poison, long untilEpochMs) {

        static CacheEntry positive(SchemaEntry schema) {
            return new CacheEntry(schema, null, 0);
        }

        static CacheEntry negative(long untilEpochMs) {
            return new CacheEntry(null, null, untilEpochMs);
        }

        static CacheEntry poison(RegistryContentException poison, long untilEpochMs) {
            return new CacheEntry(null, poison, untilEpochMs);
        }
    }
}
