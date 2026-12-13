/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A minimal Confluent Schema Registry client: fetches schemas by id over HTTP(S) and caches them.
 *
 * <p>Schema ids are immutable in the registry, so successfully fetched schemas are cached without a
 * time-to-live, bounded by {@code maxCacheEntries} (least-recently-used eviction). Failures to find a
 * schema are cached for {@code negativeCacheTtlMs} so that records referencing an unknown id do not
 * hammer the registry once per record; set the TTL to 0 to disable negative caching. Other failures
 * (an unreachable registry, a broken response) are never cached.</p>
 *
 * <p>Instances are thread-safe. Obtain one through the {@code SchemaRegistryClientFactory} named service,
 * or create one directly in tests.</p>
 */
public final class SchemaRegistryClient implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String V1_JSON = "application/vnd.schemaregistry.v1+json";

    private final HttpClient http;
    private final String baseUrl;
    private final String authorization;
    private final Duration requestTimeout;
    private final int maxCacheEntries;
    private final long negativeCacheTtlMs;
    private final Object cacheLock = new Object();
    private final LinkedHashMap<Integer, CacheEntry> cache;

    SchemaRegistryClient(URI baseUrl, String basicAuthUserInfo, Duration requestTimeout, int maxCacheEntries,
                         long negativeCacheTtlMs) {
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        String url = baseUrl.toString();
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.authorization = basicAuthUserInfo == null ? null
                : "Basic " + Base64.getEncoder().encodeToString(basicAuthUserInfo.getBytes(StandardCharsets.UTF_8));
        this.requestTimeout = requestTimeout;
        this.maxCacheEntries = maxCacheEntries;
        this.negativeCacheTtlMs = negativeCacheTtlMs;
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
     * @throws SchemaNotFoundException if the registry has no schema with that id
     * @throws RegistryUnavailableException if the registry cannot be reached or its response is unusable
     */
    SchemaEntry schemaForId(int schemaId) {
        CacheEntry cached;
        synchronized (cacheLock) {
            cached = cache.get(schemaId);
            if (cached != null) {
                if (cached.schema() != null) {
                    return cached.schema();
                }
                if (cached.negativeUntilEpochMs() > System.currentTimeMillis()) {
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
            if (negativeCacheTtlMs > 0) {
                synchronized (cacheLock) {
                    cache.put(schemaId, CacheEntry.negative(System.currentTimeMillis() + negativeCacheTtlMs));
                }
            }
            throw new SchemaNotFoundException(schemaId);
        }
        if (status < 200 || status >= 300) {
            throw new RegistryUnavailableException(
                    "schema registry returned HTTP " + status + " for schema id " + schemaId);
        }
        return parse(schemaId, response.body());
    }

    private static SchemaEntry parse(int schemaId, String body) {
        final JsonNode root;
        try {
            root = MAPPER.readTree(body);
        }
        catch (IOException | UncheckedIOException e) {
            throw new RegistryUnavailableException("schema registry returned a body that is not JSON for schema id "
                    + schemaId + ": " + e.getMessage(), e);
        }
        JsonNode schemaNode = root == null ? null : root.get("schema");
        if (schemaNode == null || !schemaNode.isTextual()) {
            throw new RegistryUnavailableException(
                    "schema registry returned no 'schema' string for schema id " + schemaId);
        }
        JsonNode typeNode = root.get("schemaType");
        // registries predating schemaType omit it; such schemas can only be Avro
        String rawType = typeNode == null || typeNode.isNull() ? "AVRO" : typeNode.asText().trim().toUpperCase(Locale.ROOT);
        String schemaString = schemaNode.asText();
        return switch (rawType) {
            case "AVRO" -> SchemaEntry.avro(schemaId, schemaString);
            case "JSON" -> SchemaEntry.json(schemaId, schemaString);
            default -> SchemaEntry.unsupported(schemaId, rawType);
        };
    }

    /** Visible for testing: the number of entries currently held (positive and negative). */
    int cacheSize() {
        synchronized (cacheLock) {
            return cache.size();
        }
    }

    @Override
    public void close() {
        // HttpClient holds no closeable resources; the cache is dropped with the instance
    }

    private record CacheEntry(SchemaEntry schema, long negativeUntilEpochMs) {

        static CacheEntry positive(SchemaEntry schema) {
            return new CacheEntry(schema, 0);
        }

        static CacheEntry negative(long negativeUntilEpochMs) {
            return new CacheEntry(null, negativeUntilEpochMs);
        }
    }
}
