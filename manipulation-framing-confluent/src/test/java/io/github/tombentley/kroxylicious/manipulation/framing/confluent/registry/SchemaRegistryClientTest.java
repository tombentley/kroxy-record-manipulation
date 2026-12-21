/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.FixtureCompiler.Outcome;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryUnavailableException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.SchemaNotFoundException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

class SchemaRegistryClientTest {

    static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[{"name":"name","type":"string"},{"name":"count","type":"int"}]}
            """;

    static final String JSON_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"name":{"type":"string"}},"required":["name"]}
            """;

    private MockRegistry registry;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
    }

    @AfterEach
    void tearDown() {
        registry.close();
    }

    private static FixtureCompiler avro() {
        return new FixtureCompiler("AVRO", TreeType.AvroGeneric.INSTANCE, Outcome.OK);
    }

    private static FixtureCompiler json() {
        return new FixtureCompiler("JSON", TreeType.Jackson2.INSTANCE, Outcome.OK);
    }

    private SchemaRegistryClient client() {
        return client(List.of(avro(), json()));
    }

    private SchemaRegistryClient client(List<SchemaCompiler> compilers) {
        return client(compilers, null, Duration.ofSeconds(2), 1024, Duration.ofSeconds(30));
    }

    private SchemaRegistryClient client(List<SchemaCompiler> compilers, String userInfo, Duration timeout,
                                        int maxCacheEntries, Duration negativeTtl) {
        return new SchemaRegistryClient(URI.create(registry.baseUrl()), userInfo, timeout, maxCacheEntries, negativeTtl,
                SchemaCompilers.of(compilers));
    }

    private static SchemaCompilers compilersOf(SchemaCompiler... compilers) {
        return SchemaCompilers.of(List.of(compilers));
    }

    @Test
    void fetchesAndCachesAnEntry() {
        registry.register(1, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client()) {
            var entry = fetch(client, 1);
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
            Assertions.assertThat(entry.schemaId().describe()).isEqualTo("ContentId(1)");
            Assertions.assertThat(entry.compiledAs(String.class, TreeType.AvroGeneric.INSTANCE))
                    .isEqualTo("artifact:AVRO:avro-generic");
            Assertions.assertThat(fetch(client, 1)).isSameAs(entry);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void fetchCompilesOncePerLoadedCompilerForTheRawTypeAndCachesTheEntry() {
        registry.register(2, JSON_SCHEMA, "JSON");
        FixtureCompiler healthy = json();
        FixtureCompiler broken = new FixtureCompilerB("JSON", TreeType.Jackson3.INSTANCE, Outcome.FAIL_RUNTIME);
        try (SchemaRegistryClient client = client(List.of(healthy, broken))) {
            var entry = fetch(client, 2);
            // both flavors compiled from the one fetch — one outcome each, recorded on the same entry
            Assertions.assertThat(entry.flavors()).containsExactlyInAnyOrder(
                    TreeType.Jackson2.INSTANCE, TreeType.Jackson3.INSTANCE);
            Assertions.assertThat(entry.compiledAs(String.class, TreeType.Jackson2.INSTANCE))
                    .isEqualTo("artifact:JSON:jackson2");
            // the failed flavor fails closed naming the flavor, the healthy flavor of the same id is served normally
            Assertions.assertThatThrownBy(() -> entry.compiledAs(String.class, TreeType.Jackson3.INSTANCE))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("jackson3")
                    .hasMessageContaining("ContentId(2)");
            // the entry is cached once, by id — a re-fetch serves the recorded failures without recompiling
            Assertions.assertThat(fetch(client, 2)).isSameAs(entry);
            Assertions.assertThat(healthy.compileCalls()).isEqualTo(1);
            Assertions.assertThat(broken.compileCalls()).isEqualTo(1);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
            Assertions.assertThat(client.cacheSize()).isEqualTo(1);
        }
    }

    @Test
    void aCompileThrowingAnyTypeIsPoisonCachedPerIdAndFlavor() {
        registry.register(17, "{\"schema\":\"STACK_OVERFLOW\",\"schemaType\":\"BOMB\"}", "BOMB");
        FixtureCompiler bombRuntime = new FixtureCompiler("BOMB", TreeType.AvroGeneric.INSTANCE, Outcome.FAIL_RUNTIME);
        FixtureCompiler bombStack = new FixtureCompilerB("BOMB", TreeType.Jackson2.INSTANCE, Outcome.FAIL_STACK_OVERFLOW);
        try (SchemaRegistryClient client = client(List.of(bombRuntime, bombStack))) {
            var entry = fetch(client, 17);
            Assertions.assertThatThrownBy(() -> entry.compiledAs(String.class, TreeType.AvroGeneric.INSTANCE))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("avro-generic");
            Assertions.assertThatThrownBy(() -> entry.compiledAs(String.class, TreeType.Jackson2.INSTANCE))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("jackson2");
            // a re-fetch serves the cached entry; nothing recompiles, no second request is made
            Assertions.assertThat(fetch(client, 17)).isSameAs(entry);
            Assertions.assertThat(bombRuntime.compileCalls()).isEqualTo(1);
            Assertions.assertThat(bombStack.compileCalls()).isEqualTo(1);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void aCompileReturningNullIsRecordedAsAFlavorFailure() {
        registry.register(18, "anything", "BOMB");
        FixtureCompiler defective = new FixtureCompiler("BOMB", TreeType.AvroGeneric.INSTANCE, Outcome.RETURN_NULL);
        try (SchemaRegistryClient client = client(List.of(defective))) {
            var entry = fetch(client, 18);
            Assertions.assertThatThrownBy(() -> entry.compiledAs(String.class, TreeType.AvroGeneric.INSTANCE))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("avro-generic");
            Assertions.assertThat(defective.compileCalls()).isEqualTo(1);
        }
    }

    @Test
    void missingSchemaTypeIsTreatedAsAvro() {
        registry.register(3, AVRO_SCHEMA, null);
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThat(fetch(client, 3).rawSchemaType()).isEqualTo("AVRO");
        }
    }

    @Test
    void unsupportedSchemaTypeIsReportedNotFetchedAgain() {
        registry.register(4, "syntax = \"proto3\";", "PROTOBUF");
        try (SchemaRegistryClient client = client()) {
            var entry = fetch(client, 4);
            Assertions.assertThat(entry.flavors()).isEmpty();
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("PROTOBUF");
            Assertions.assertThatThrownBy(() -> entry.compiledAs(String.class, TreeType.AvroGeneric.INSTANCE))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("PROTOBUF");
            Assertions.assertThat(fetch(client, 4)).isSameAs(entry);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void notFoundIsCachedNegatively() {
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 999))
                    .isInstanceOf(SchemaNotFoundException.class)
                    .isInstanceOf(PermanentTransformException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 999)).isInstanceOf(SchemaNotFoundException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void serverErrorIsNotCached() {
        registry.registerRaw(5, 500, "{\"error_code\":500}");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 5)).isInstanceOf(RegistryUnavailableException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 5)).isInstanceOf(RegistryUnavailableException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void malformedBodyIsContentFailureAndIsPoisonCached() {
        registry.registerRaw(6, 200, "this is not json");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 6)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 6)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void bodyWithTrailingGarbageIsContentFailureAndIsPoisonCached() {
        registry.registerRaw(16, 200, "{\"schema\":\"{}\",\"schemaType\":\"AVRO\"} garbage");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 16)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 16)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void clientErrorIsPermanentAndIsPoisonCached() {
        registry.registerRaw(14, 401, "{\"error_code\":401}");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 14)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 14)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void poisonCachingIsDisabledWithZeroTtl() {
        registry.registerRaw(15, 200, "this is not json");
        try (SchemaRegistryClient client = client(List.of(avro(), json()), null, Duration.ofSeconds(2), 1024, Duration.ZERO)) {
            Assertions.assertThatThrownBy(() -> fetch(client, 15)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 15)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void sendsBasicAuthWhenConfigured() {
        registry.register(8, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client(List.of(avro(), json()), "key:secret", Duration.ofSeconds(2), 1024,
                Duration.ofSeconds(30))) {
            fetch(client, 8);
            String expected = "Basic " + java.util.Base64.getEncoder()
                    .encodeToString("key:secret".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            Assertions.assertThat(registry.authorizationHeaders()).containsOnly(expected);
        }
    }

    @Test
    void omitsBasicAuthWhenNotConfigured() {
        registry.register(9, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client()) {
            fetch(client, 9);
            Assertions.assertThat(registry.authorizationHeaders()).containsOnlyNulls();
        }
    }

    @Test
    void cacheEvictsLeastRecentlyUsedBeyondLimit() {
        registry.register(10, AVRO_SCHEMA, "AVRO");
        registry.register(11, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client(List.of(avro(), json()), null, Duration.ofSeconds(2), 1,
                Duration.ofSeconds(30))) {
            fetch(client, 10);
            fetch(client, 11);
            Assertions.assertThat(client.cacheSize()).isEqualTo(1);
        }
    }

    @Test
    void basePathPrefixIsPreserved() {
        try (MockRegistry prefixed = MockRegistry.start("/apis/ccompat/v7")) {
            prefixed.register(13, AVRO_SCHEMA, "AVRO");
            try (SchemaRegistryClient client = new SchemaRegistryClient(URI.create(prefixed.baseUrl()), null,
                    Duration.ofSeconds(2), 1024, Duration.ofSeconds(30), compilersOf(avro(), json()))) {
                Assertions.assertThat(fetch(client, 13).rawSchemaType()).isEqualTo("AVRO");
            }
        }
    }

    @Test
    void expiredNegativeEntryIsRefetched() throws InterruptedException {
        try (SchemaRegistryClient client = client(List.of(avro(), json()), null, Duration.ofSeconds(2), 1024,
                Duration.ofMillis(50))) {
            Assertions.assertThatThrownBy(() -> fetch(client, 12)).isInstanceOf(SchemaNotFoundException.class);
            Thread.sleep(120);
            registry.register(12, AVRO_SCHEMA, "AVRO");
            Assertions.assertThat(fetch(client, 12).rawSchemaType()).isEqualTo("AVRO");
        }
    }

    @Test
    void concurrentCallersForOneUncachedIdCoalesceIntoOneFetch() throws Exception {
        registry.register(42, AVRO_SCHEMA, "AVRO");
        int callers = 16;
        try (SchemaRegistryClient client = client()) {
            List<CompletableFuture<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry>> inFlight = burst(callers, client, 42);
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry> entries = inFlight.stream().map(CompletableFuture::join).toList();
            Assertions.assertThat(entries).allSatisfy(entry -> Assertions.assertThat(entry).isSameAs(entries.get(0)));
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void concurrentCallersForOneUncachedUnknownIdCoalesceIntoOneNotFound() throws Exception {
        int callers = 16;
        try (SchemaRegistryClient client = client()) {
            List<CompletableFuture<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry>> inFlight = burst(callers, client, 4242);
            for (CompletableFuture<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry> future : inFlight) {
                Assertions.assertThatThrownBy(future::join)
                        .isInstanceOf(CompletionException.class)
                        .hasCauseInstanceOf(SchemaNotFoundException.class);
            }
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
            // the miss is negative-cached, so this caller is not a seventeenth request
            Assertions.assertThatThrownBy(() -> fetch(client, 4242)).isInstanceOf(SchemaNotFoundException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    private static List<CompletableFuture<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry>> burst(
                                                                                                                          int callers, SchemaRegistryClient client,
                                                                                                                          int schemaId)
            throws InterruptedException {
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch go = new CountDownLatch(1);
        List<CompletableFuture<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry>> futures = new ArrayList<>(callers);
        ExecutorService spawning = Executors.newFixedThreadPool(callers);
        try {
            for (int i = 0; i < callers; i++) {
                futures.add(CompletableFuture.supplyAsync(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("interrupted before the burst was released", e);
                    }
                    return null;
                }, spawning).thenCompose(ignored -> client.schemaForIdAsync(schemaId)));
            }
            Assertions.assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            return futures;
        }
        finally {
            // let the burst finish assembling its futures; the fetch executor (not this pool) does the I/O
            spawning.shutdown();
        }
    }

    private static io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry fetch(
                                                                                                 SchemaRegistryClient client, int schemaId) {
        try {
            return client.schemaForIdAsync(schemaId).join();
        }
        catch (CompletionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(cause);
        }
    }
}
