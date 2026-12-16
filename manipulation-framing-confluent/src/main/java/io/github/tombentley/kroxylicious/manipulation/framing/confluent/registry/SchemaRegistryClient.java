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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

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
 * <p>Fetches and compilation never happen on the calling thread. {@link #schemaForIdAsync(int)} hands the
 * work to an internal executor; concurrent callers for one uncached id are <em>coalesced</em> onto a single
 * fetch and compile — exactly one HTTP request is made, however many records reference the id. The returned
 * stage is completed by the fetch (or already complete, when the schema is cached); nothing blocks waiting
 * on the registry.</p>
 *
 * <p>Schema ids are immutable in the registry, so successfully fetched schemas are cached without a
 * time-to-live, bounded by {@code maxCacheEntries} (least-recently-used eviction). Failures to find a
 * schema are cached for {@code negativeCacheTtl} so that records referencing an unknown id do not
 * hammer the registry once per record. Registry-<em>content</em> failures — a 2xx body that is not JSON or
 * carries no textual {@code schema} member, an unparseable or uncompilable schema, or a non-404 4xx — are
 * cached for the same {@code negativeCacheTtl} as <em>poison</em> entries for the same reason: a hot topic
 * referencing a broken-but-immutable id must not re-fetch and re-compile per record. Positive, in-flight,
 * negative and poison entries all count toward {@code maxCacheEntries}; set {@code negativeCacheTtl} to
 * {@code 0s} to disable both negative and poison caching. Transport failures (an unreachable registry, a 5xx)
 * are never cached.</p>
 *
 * <p>Compilation happens at fetch time, not at record time: the compiler for the registry-reported raw schema
 * type is resolved from the registered {@link SchemaCompiler}s (the built-ins {@link AvroSchemaCompiler} and
 * {@link JsonSchemaCompiler} ship with this module, plus any {@code SchemaCompiler} on the classpath made
 * discoverable through {@code META-INF/services}). A raw type with no compiler yields an entry with no
 * compiled artifact — every consumer fails it permanently, naming the raw type.</p>
 *
 * <p>Instances are thread-safe. Obtain one through the {@code SchemaRegistryClientFactory} named service,
 * or create one directly in tests. Closing the client shuts down its fetch executor; in-flight fetches run
 * to completion and their stages are completed, but no new fetches are accepted.</p>
 */
public final class SchemaRegistryClient implements AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final String V1_JSON = "application/vnd.schemaregistry.v1+json";
    private static final AtomicInteger FETCH_THREAD_SEQUENCE = new AtomicInteger();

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
    private final ExecutorService fetchExecutor;

    /**
     * Creates a client.
     * @param baseUrl the base URL of the registry, e.g. {@code https://kafka-schema-registry.example.com};
     *        a base path is preserved (e.g. {@code https://host/apis/ccompat/v7})
     * @param basicAuthUserInfo optional HTTP Basic credentials as {@code user:password}; null when no auth is used
     * @param requestTimeout the per-request timeout; the connect timeout is derived from it
     * @param maxCacheEntries the maximum number of cached entries (positive, in-flight, negative and poison), evicting least-recently-used first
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
        this.fetchExecutor = Executors.newCachedThreadPool(fetchThreadFactory());
    }

    /**
     * Returns the schema for the given id, fetching and compiling it on the client's internal executor on
     * first use. The calling thread never blocks on the registry: when the schema is cached the returned
     * stage is already complete; otherwise it is completed by the fetch. Concurrent callers for one uncached
     * id are coalesced — exactly one HTTP request is made, no matter how many records reference the id.
     *
     * @param schemaId the registry schema id carried by the record framing
     * @return a stage completing with the entry (never null)
     * @throws SchemaNotFoundException if the registry has no schema with that id (permanent)
     * @throws RegistryUnavailableException if the registry cannot be reached or answers transiently — a 5xx, a network failure (temporary)
     * @throws RegistryContentException if the registry holds a schema that cannot be parsed or compiled, the response body is unusable, or the registry rejects the request (non-404 4xx) (permanent)
     *
     * <p>The exceptions are delivered as the stage's completion — an immediate caller sees them wrapped in
     * {@code CompletionException}. Failures that are not negative or poison cache material (transport
     * failures above all) are never cached: the next caller triggers a fresh fetch.</p>
     */
    public CompletableFuture<SchemaEntry> schemaForIdAsync(int schemaId) {
        synchronized (cacheLock) {
            CacheEntry cached = cache.get(schemaId);
            if (cached != null) {
                if (cached.future() != null) {
                    return cached.future();
                }
                if (cached.untilEpochMs() > System.currentTimeMillis()) {
                    return CompletableFuture.failedFuture(cached.poison() != null
                            ? cached.poison()
                            : new SchemaNotFoundException(schemaId));
                }
                cache.remove(schemaId);
            }
            CompletableFuture<SchemaEntry> future = new CompletableFuture<>();
            cache.put(schemaId, CacheEntry.positive(future));
            try {
                fetchExecutor.execute(() -> fetchAndComplete(schemaId, future));
            }
            catch (RejectedExecutionException e) {
                // the client is closed: fail the waiter rather than let it hang forever
                cache.remove(schemaId);
                future.completeExceptionally(new RegistryUnavailableException(
                        "schema registry client is closed; cannot fetch schema id " + schemaId, e));
            }
            return future;
        }
    }

    private void fetchAndComplete(int schemaId, CompletableFuture<SchemaEntry> future) {
        final SchemaEntry fetched;
        try {
            fetched = fetch(schemaId);
        }
        catch (RuntimeException | StackOverflowError e) {
            // a compiler can die in ways RuntimeException alone misses (e.g. a JSON schema nested ~1000 levels
            // deep blows the stack); the future must never be left to hang, and any non-transport failure is
            // bad content — negatively cache it rather than re-fetch and re-compile per record
            failAndEvict(schemaId, future, asRegistryFailure(schemaId, e));
            return;
        }
        synchronized (cacheLock) {
            CacheEntry current = cache.get(schemaId);
            if (current != null && current.future() == future) {
                cache.put(schemaId, CacheEntry.positive(CompletableFuture.completedFuture(fetched)));
            }
        }
        future.complete(fetched);
    }

    /**
     * Maps a failure thrown while fetching or compiling to the cacheable outcome for the registry: a
     * {@code SchemaNotFoundException}, {@code RegistryUnavailableException} or {@code RegistryContentException}
     * passes through unchanged; anything else (including an error such as {@link StackOverflowError}) is a
     * registry-<em>content</em> failure — deterministic for this immutable id — and is poison-cached.
     */
    private static RuntimeException asRegistryFailure(int schemaId, Throwable e) {
        if (e instanceof SchemaNotFoundException || e instanceof RegistryUnavailableException
                || e instanceof RegistryContentException) {
            // all three extend RuntimeException; a non-transport content failure keeps its own categorisation
            return (RuntimeException) e;
        }
        String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        return new RegistryContentException(
                "schema id " + schemaId + " could not be fetched or compiled: " + detail, e);
    }

    private void failAndEvict(int schemaId, CompletableFuture<SchemaEntry> future, RuntimeException error) {
        synchronized (cacheLock) {
            CacheEntry current = cache.get(schemaId);
            if (current != null && current.future() == future) {
                if (error instanceof SchemaNotFoundException) {
                    replaceAfterFailure(schemaId, CacheEntry.negative(expiry()));
                }
                else if (error instanceof RegistryContentException content) {
                    replaceAfterFailure(schemaId, CacheEntry.poison(content, expiry()));
                }
                else {
                    // transport (a RegistryUnavailableException is the only failure class that lands here):
                    // never cached — evict the in-flight entry
                    cache.remove(schemaId);
                }
            }
        }
        future.completeExceptionally(error);
    }

    private void replaceAfterFailure(int schemaId, CacheEntry entry) {
        if (negativeCacheTtl.isZero()) {
            cache.remove(schemaId);
            return;
        }
        cache.put(schemaId, entry);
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
            throw new SchemaNotFoundException(schemaId);
        }
        if (status >= 400 && status < 500) {
            // Non-404 4xx (e.g. 400/401/403): deterministic until the registry, its config or the
            // credentials change — permanent, fail closed (see plan decision D3), and poison-cached.
            throw new RegistryContentException(
                    "schema registry returned HTTP " + status + " for schema id " + schemaId);
        }
        if (status < 200 || status >= 300) {
            throw new RegistryUnavailableException(
                    "schema registry returned HTTP " + status + " for schema id " + schemaId);
        }
        return parse(schemaId, response.body());
    }

    private long expiry() {
        return System.currentTimeMillis() + negativeCacheTtl.toMillis();
    }

    private ThreadFactory fetchThreadFactory() {
        return runnable -> {
            Thread thread = new Thread(runnable, "manipulation-schema-registry-fetch-" + FETCH_THREAD_SEQUENCE.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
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
        try {
            return SchemaEntry.compiled(schemaId, rawType, compiler.compile(schemaId, schemaString));
        }
        catch (RuntimeException | StackOverflowError e) {
            // any compiler misbehaviour is bad content for this immutable id — poison-cache it, never re-fetch
            String detail = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            throw new RegistryContentException(
                    "schema id " + schemaId + " is not a compilable " + rawType + " schema: " + detail, e);
        }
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

    /** Visible for testing: the number of entries currently held (positive, in-flight, negative and poison). */
    int cacheSize() {
        synchronized (cacheLock) {
            return cache.size();
        }
    }

    /**
     * Shuts down the fetch executor. In-flight fetches run to completion and their stages are completed;
     * no new fetches are accepted afterwards.
     */
    @Override
    public void close() {
        fetchExecutor.shutdown();
    }

    private record CacheEntry(@Nullable CompletableFuture<SchemaEntry> future,
                              @Nullable RegistryContentException poison,
                              long untilEpochMs) {

        static CacheEntry positive(CompletableFuture<SchemaEntry> future) {
            return new CacheEntry(future, null, 0);
        }

        static CacheEntry negative(long untilEpochMs) {
            return new CacheEntry(null, null, untilEpochMs);
        }

        static CacheEntry poison(RegistryContentException poison, long untilEpochMs) {
            return new CacheEntry(null, poison, untilEpochMs);
        }
    }
}
