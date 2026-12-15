/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry;

import java.net.URI;
import java.time.Duration;

import org.apache.avro.Schema;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.networknt.schema.JsonSchema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.RegistryUnavailableException;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.exception.SchemaNotFoundException;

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
        return client(null, Duration.ofSeconds(2), 1024, 30_000);
    }

    private SchemaRegistryClient client(String userInfo, Duration timeout, int maxCacheEntries, long negativeTtlMs) {
        return new SchemaRegistryClient(URI.create(registry.baseUrl()), userInfo, timeout, maxCacheEntries, negativeTtlMs);
    }

    @Test
    void fetchesAndCachesAvroSchema() {
        registry.register(1, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client()) {
            SchemaEntry entry = client.schemaForId(1);
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("AVRO");
            Assertions.assertThat(entry.compiledAs(Schema.class)).isNotNull();
            Assertions.assertThat(client.schemaForId(1)).isSameAs(entry);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void fetchesAndCachesJsonSchema() {
        registry.register(2, JSON_SCHEMA, "JSON");
        try (SchemaRegistryClient client = client()) {
            SchemaEntry entry = client.schemaForId(2);
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("JSON");
            Assertions.assertThat(entry.compiledAs(JsonSchema.class)).isNotNull();
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void missingSchemaTypeIsTreatedAsAvro() {
        registry.register(3, AVRO_SCHEMA, null);
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThat(client.schemaForId(3).rawSchemaType()).isEqualTo("AVRO");
        }
    }

    @Test
    void unsupportedSchemaTypeIsReportedNotFetchedAgain() {
        registry.register(4, "syntax = \"proto3\";", "PROTOBUF");
        try (SchemaRegistryClient client = client()) {
            SchemaEntry entry = client.schemaForId(4);
            Assertions.assertThat(entry.isCompiled()).isFalse();
            Assertions.assertThat(entry.rawSchemaType()).isEqualTo("PROTOBUF");
            Assertions.assertThat(client.schemaForId(4)).isSameAs(entry);
        }
    }

    @Test
    void notFoundIsCachedNegatively() {
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> client.schemaForId(999)).isInstanceOf(SchemaNotFoundException.class);
            Assertions.assertThatThrownBy(() -> client.schemaForId(999)).isInstanceOf(SchemaNotFoundException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        }
    }

    @Test
    void serverErrorIsNotCached() {
        registry.registerRaw(5, 500, "{\"error_code\":500}");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> client.schemaForId(5)).isInstanceOf(RegistryUnavailableException.class);
            Assertions.assertThatThrownBy(() -> client.schemaForId(5)).isInstanceOf(RegistryUnavailableException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void malformedBodyIsUnavailable() {
        registry.registerRaw(6, 200, "this is not json");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> client.schemaForId(6)).isInstanceOf(RegistryUnavailableException.class);
        }
    }

    @Test
    void unparseableAvroSchemaIsContentFailure() {
        registry.register(7, "{not avro at all", "AVRO");
        try (SchemaRegistryClient client = client()) {
            Assertions.assertThatThrownBy(() -> client.schemaForId(7)).isInstanceOf(RegistryContentException.class);
        }
    }

    @Test
    void sendsBasicAuthWhenConfigured() {
        registry.register(8, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client("key:secret", Duration.ofSeconds(2), 1024, 30_000)) {
            client.schemaForId(8);
            String expected = "Basic " + java.util.Base64.getEncoder()
                    .encodeToString("key:secret".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            Assertions.assertThat(registry.authorizationHeaders()).containsOnly(expected);
        }
    }

    @Test
    void omitsBasicAuthWhenNotConfigured() {
        registry.register(9, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client()) {
            client.schemaForId(9);
            Assertions.assertThat(registry.authorizationHeaders()).containsOnlyNulls();
        }
    }

    @Test
    void cacheEvictsLeastRecentlyUsedBeyondLimit() {
        registry.register(10, AVRO_SCHEMA, "AVRO");
        registry.register(11, AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient client = client(null, Duration.ofSeconds(2), 1, 30_000)) {
            client.schemaForId(10);
            client.schemaForId(11);
            Assertions.assertThat(client.cacheSize()).isEqualTo(1);
        }
    }

    @Test
    void expiredNegativeEntryIsRefetched() throws InterruptedException {
        try (SchemaRegistryClient client = client(null, Duration.ofSeconds(2), 1024, 50)) {
            Assertions.assertThatThrownBy(() -> client.schemaForId(12)).isInstanceOf(SchemaNotFoundException.class);
            Thread.sleep(120);
            registry.register(12, AVRO_SCHEMA, "AVRO");
            Assertions.assertThat(client.schemaForId(12).rawSchemaType()).isEqualTo("AVRO");
        }
    }
}
