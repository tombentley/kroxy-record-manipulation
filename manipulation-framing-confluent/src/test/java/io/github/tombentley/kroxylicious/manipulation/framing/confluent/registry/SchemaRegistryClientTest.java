/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.avro.Schema;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.networknt.schema.JsonSchema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.SacrificialServer;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryUnavailableException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.SchemaNotFoundException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate.SchemaValidation;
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

    private SchemaRegistryClient client() {
        return client(null, Duration.ofSeconds(2), 1024, Duration.ofSeconds(30));
    }

    private SchemaRegistryClient client(String userInfo, Duration timeout, int maxCacheEntries, Duration negativeTtl) {
        return new SchemaRegistryClient(URI.create(registry.baseUrl()), userInfo, timeout, maxCacheEntries, negativeTtl);
    }

    @Test
    void fetchesAndCachesAvroSchema() {
        registry.register(1, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client()) {
            SchemaEntry entry = fetch(client, 1);
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
            Assertions.assertThat(entry.compiledAs(Schema.class)).isNotNull();
            Assertions.assertThat(fetch(client, 1)).isSameAs(entry);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void fetchesAndCachesJsonSchema() {
        registry.register(2, JSON_SCHEMA, "JSON");
        try (SchemaRegistryClient client = client()) {
            SchemaEntry entry = fetch(client, 2);
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("JSON");
            Assertions.assertThat(entry.compiledAs(JsonSchema.class)).isNotNull();
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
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
            SchemaEntry entry = fetch(client, 4);
            Assertions.assertThat(entry.isCompiled()).isFalse();
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("PROTOBUF");
            Assertions.assertThat(fetch(client, 4)).isSameAs(entry);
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
    void compilerStackOverflowErrorIsContentFailureAndIsPoisonCached() {
        registry.registerRaw(17, 200, "{\"schema\":\"STACK_OVERFLOW\",\"schemaType\":\"BOMB\"}");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 17)).isInstanceOf(RegistryContentException.class);
            // the future completes — no hang — and the id is poison-cached, not re-fetched per record
            Assertions.assertThatThrownBy(() -> fetch(client, 17)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void compilerRuntimeExceptionIsContentFailureAndIsPoisonCached() {
        registry.registerRaw(18, 200, "{\"schema\":\"anything\",\"schemaType\":\"BOMB\"}");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 18)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 18)).isInstanceOf(RegistryContentException.class);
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
        try (SchemaRegistryClient client = client(null, Duration.ofSeconds(2), 1024, Duration.ZERO)) {
            Assertions.assertThatThrownBy(() -> fetch(client, 15)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 15)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void unparseableAvroSchemaIsContentFailureAndIsPoisonCached() {
        registry.register(7, "{not avro at all", "AVRO");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> fetch(client, 7)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThatThrownBy(() -> fetch(client, 7)).isInstanceOf(RegistryContentException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void sendsBasicAuthWhenConfigured() {
        registry.register(8, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client("key:secret", Duration.ofSeconds(2), 1024, Duration.ofSeconds(30))) {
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
        try (SchemaRegistryClient client = client(null, Duration.ofSeconds(2), 1, Duration.ofSeconds(30))) {
            fetch(client, 10);
            fetch(client, 11);
            Assertions.assertThat(client.cacheSize()).isEqualTo(1);
        }
    }

    @Test
    void registryServedJsonSchemaWithRemoteRefNeverFetchesIt() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            registry.register(17, "{\"type\":\"object\",\"properties\":{\"a\":{\"$ref\":\""
                    + remote.baseUrl() + "/remote.json\"}}}", "JSON");
            try (SchemaRegistryClient client = client()) {
                SchemaEntry entry = fetch(client, 17);
                Assertions.assertThat(entry.isCompiled()).isTrue();
                List<String> problems = SchemaValidation.validateJson(entry,
                        ByteBuffer.wrap("{\"a\": 1}".getBytes(StandardCharsets.UTF_8)));
                Assertions.assertThat(problems).hasSize(1);
                Assertions.assertThat(problems.get(0))
                        .contains("schema id 17").contains("not allowed to be loaded");
                Assertions.assertThatThrownBy(() -> SchemaValidation.requireJsonConforms(entry,
                        ByteBuffer.wrap("{\"a\": 1}".getBytes(StandardCharsets.UTF_8))))
                        .isInstanceOf(RegistryContentException.class)
                        .isInstanceOf(PermanentTransformException.class);
            }
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
            Assertions.assertThat(remote.hitCount()).isZero();
        }
    }

    @Test
    void basePathPrefixIsPreserved() {
        try (MockRegistry prefixed = MockRegistry.start("/apis/ccompat/v7")) {
            prefixed.register(13, AVRO_SCHEMA, "AVRO");
            try (SchemaRegistryClient client = new SchemaRegistryClient(URI.create(prefixed.baseUrl()), null,
                    Duration.ofSeconds(2), 1024, Duration.ofSeconds(30))) {
                Assertions.assertThat(fetch(client, 13).rawSchemaType()).isEqualTo("AVRO");
            }
        }
    }

    @Test
    void expiredNegativeEntryIsRefetched() throws InterruptedException {
        try (SchemaRegistryClient client = client(null, Duration.ofSeconds(2), 1024, Duration.ofMillis(50))) {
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
            List<CompletableFuture<SchemaEntry>> inFlight = burst(callers, client, 42);
            List<SchemaEntry> entries = inFlight.stream().map(CompletableFuture::join).toList();
            Assertions.assertThat(entries).allSatisfy(entry -> Assertions.assertThat(entry).isSameAs(entries.get(0)));
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void concurrentCallersForOneUncachedUnknownIdCoalesceIntoOneNotFound() throws Exception {
        int callers = 16;
        try (SchemaRegistryClient client = client()) {
            List<CompletableFuture<SchemaEntry>> inFlight = burst(callers, client, 4242);
            for (CompletableFuture<SchemaEntry> future : inFlight) {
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

    private static List<CompletableFuture<SchemaEntry>> burst(int callers, SchemaRegistryClient client, int schemaId) throws InterruptedException {
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch go = new CountDownLatch(1);
        List<CompletableFuture<SchemaEntry>> futures = new ArrayList<>(callers);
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

    private static SchemaEntry fetch(SchemaRegistryClient client, int schemaId) {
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
