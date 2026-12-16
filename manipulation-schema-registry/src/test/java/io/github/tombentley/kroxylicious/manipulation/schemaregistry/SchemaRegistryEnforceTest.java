/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

class SchemaRegistryEnforceTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30));
        registry.register(1, TestSupport.AVRO_SCHEMA, "AVRO");
        registry.register(2, TestSupport.JSON_SCHEMA, "JSON");
        registry.register(3, "syntax = \"proto3\";", "PROTOBUF");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private static List<RecordMemberTarget> targets(String... spellings) {
        return Arrays.stream(spellings).map(RecordMemberTarget::parse).toList();
    }

    private static SchemaRegistryEnforce.Config config(String... members) {
        return new SchemaRegistryEnforce.Config("registry", targets(members), null);
    }

    private RecordTransform configure(SchemaRegistryEnforce.Config config) {
        return configure(config, client);
    }

    private RecordTransform configure(SchemaRegistryEnforce.Config config, SchemaRegistryClient serviceClient) {
        TransformInitializationContext context = new TransformInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new IllegalStateException("not used in these tests");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "'");
                }
                return serviceClass.cast(serviceClient);
            }
        };
        return new SchemaRegistryEnforce().configure(config, context);
    }

    private StageInput input0(byte[] key, byte[] value) {
        return TestSupport.stageInput(TestSupport.keep(), TestSupport.resolved(key, value));
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static TransformException transformFailure(RecordTransform transform, StageInput input) {
        try {
            StepOutcome outcome = transform.transform(input).toCompletableFuture().get();
            Assertions.fail("expected the transform to fail, but it completed with " + outcome);
            throw new IllegalStateException();
        }
        catch (Exception e) {
            Throwable cause = unwrap(e);
            Assertions.assertThat(cause).isInstanceOf(TransformException.class);
            return (TransformException) cause;
        }
    }

    private static StepOutcome transformOutcome(RecordTransform transform, StageInput input) throws Exception {
        return transform.transform(input).toCompletableFuture().get();
    }

    private static void assertValid(RecordTransform transform, byte[] key, byte[] value) throws Exception {
        StepOutcome outcome = transformOutcome(transform,
                TestSupport.stageInput(TestSupport.keep(), TestSupport.resolved(key, value)));
        Assertions.assertThat(outcome).isInstanceOf(StepEdit.class);
        Assertions.assertThat(((StepEdit) outcome).edit().isDrop()).isFalse();
    }

    @Test
    void validAvroValuePasses() throws Exception {
        RecordTransform transform = configure(config("recordValue"));
        assertValid(transform, null, TestSupport.framed(1, TestSupport.avroWidget("gadget", 3)));
    }

    @Test
    void invalidAvroValueFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(1, new byte[]{ 1, 2, 3 })));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("AVRO").contains("1");
    }

    @Test
    void validJsonValuePasses() throws Exception {
        RecordTransform transform = configure(new SchemaRegistryEnforce.Config("registry", null, null));
        assertValid(transform, null, TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"}")));
    }

    @Test
    void nonConformingJsonValueFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(2, TestSupport.json("{\"name\":42}"))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("JSON");
    }

    @Test
    void validAvroWithTrailingGarbageFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        byte[] valid = TestSupport.avroWidget("gadget", 3);
        byte[] withGarbage = Arrays.copyOf(valid, valid.length + 2);
        withGarbage[valid.length] = 0x01;
        withGarbage[valid.length + 1] = 0x02;
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(1, withGarbage)));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("value").contains("AVRO").contains("trailing");
    }

    @Test
    void avroNullItemBombFailsPermanently() {
        registry.register(50, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        RecordTransform transform = configure(config("recordValue"));

        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(50, TestSupport.avroNullItems(2_000_000L))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("array/map elements");
    }

    @Test
    void avroItemBudgetCanBeRelaxedToZero() throws Exception {
        registry.register(51, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        RecordTransform transform = configure(new SchemaRegistryEnforce.Config("registry", null, null, 0));

        assertValid(transform, null, TestSupport.framed(51, TestSupport.avroNullItems(2_000_000L)));
    }

    @Test
    void jsonWithTrailingGarbageFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"} garbage"))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("value").contains("JSON");
    }

    @Test
    void jsonWithConcatenatedDocumentsFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(2, TestSupport.json("{\"name\":\"a\"}{\"name\":\"b\"}"))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("value").contains("JSON");
    }

    @Test
    void jsonSchemaWithoutSchemaKeywordCompilesAgainst2020Default() throws Exception {
        registry.register(5,
                "{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\"}},\"required\":[\"name\"]}",
                "JSON");
        RecordTransform transform = configure(config("recordValue"));
        assertValid(transform, null, TestSupport.framed(5, TestSupport.json("{\"name\":\"gadget\"}")));

        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(5, TestSupport.json("{\"name\":42}"))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("JSON").contains("5");
    }

    @Test
    void missingFramingFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform, input0(null, "plain string".getBytes()));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("wire format");
    }

    @Test
    void unknownSchemaIdFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(987654, TestSupport.avroWidget("gadget", 1))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("987654");
    }

    @Test
    void registryFailureFailsTemporarily() {
        registry.registerRaw(4, 500, "{\"error_code\":500}");
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(4, TestSupport.avroWidget("gadget", 1))));
        Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void unsupportedSchemaTypeFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(3, "whatever".getBytes())));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("PROTOBUF");
    }

    @Test
    void checkKeyWhenConfigured() throws Exception {
        RecordTransform transform = configure(config("recordKey"));
        assertValid(transform, TestSupport.framed(1, TestSupport.avroWidget("gadget", 1)), null);
    }

    @Test
    void checkBothMembers() {
        RecordTransform transform = configure(config("recordKey", "recordValue"));
        TransformException failure = transformFailure(transform, input0(
                TestSupport.framed(1, TestSupport.avroWidget("gadget", 1)),
                "no framing here".getBytes()));
        Assertions.assertThat(failure.getMessage()).contains("value");
    }

    @Test
    void absentValueIsSkippedByDefault() throws Exception {
        RecordTransform transform = configure(config("recordValue"));
        assertValid(transform, null, null);
    }

    @Test
    void absentValueFailsWhenConfigured() {
        RecordTransform transform = configure(new SchemaRegistryEnforce.Config("registry", targets("recordValue"), "fail"));
        TransformException failure = transformFailure(transform, input0(null, null));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void pendingFailurePassesThroughUntouched() {
        RecordTransform transform = configure(config("recordValue"));
        StepFailure pending = new StepFailure(new PermanentTransformException("earlier step failed"), 0, "earlier");
        ResolvedRecord resolved = TestSupport.resolved(null, null);
        StepOutcome outcome;
        try {
            outcome = transform.transform(TestSupport.stageInput(pending, resolved)).toCompletableFuture().get();
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
        Assertions.assertThat(outcome).isSameAs(pending);
    }

    @Test
    void droppedRecordIsKept() throws Exception {
        RecordTransform transform = configure(config("recordValue"));
        StepEdit drop = new StepEdit(RecordEdit.drop());
        ResolvedRecord resolved = TestSupport.resolved(null, null);
        StepOutcome outcome = transform.transform(TestSupport.stageInput(drop, resolved)).toCompletableFuture().get();
        Assertions.assertThat(((StepEdit) outcome).edit().isDrop()).isFalse();
    }

    @Test
    void rejectsUnknownService() {
        TransformInitializationContext context = new TransformInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new IllegalStateException("not used");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service named '" + instanceName + "'");
            }
        };
        Assertions.assertThatThrownBy(() -> new SchemaRegistryEnforce()
                .configure(new SchemaRegistryEnforce.Config("nope", null, null), context))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void rejectsBlankService() {
        Assertions.assertThatThrownBy(() -> configure(new SchemaRegistryEnforce.Config("  ", null, null)))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void rejectsEmptyMembers() {
        Assertions.assertThatThrownBy(() -> configure(new SchemaRegistryEnforce.Config("registry", List.of(), null)))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void rejectsHeadersWithKeyTargetsAtConfigureTime() {
        Assertions.assertThatThrownBy(() -> configure(
                new SchemaRegistryEnforce.Config("registry", List.of(RecordMemberTarget.parse("headersWithKey(x)")), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("not yet supported");
    }

    @Test
    void rejectsUnknownAbsentValue() {
        Assertions.assertThatThrownBy(() -> configure(new SchemaRegistryEnforce.Config("registry", null, "clear")))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void membersAreCaseInsensitiveAndDeduplicated() throws Exception {
        RecordTransform transform = configure(new SchemaRegistryEnforce.Config("registry", targets("RECORDVALUE", " recordvalue ", "recordKey"), null));
        assertValid(transform, null, TestSupport.framed(1, TestSupport.avroWidget("gadget", 1)));
    }

    @Test
    void invalidAvroInKeyAlsoFails() {
        RecordTransform transform = configure(config("recordKey"));
        TransformException failure = transformFailure(transform, input0(TestSupport.framed(1, new byte[]{ 9 }), null));
        Assertions.assertThat(failure.getMessage()).contains("key");
    }

    @Test
    void framingTooShortFailsPermanently() {
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform, input0(null, new byte[]{ 0x00, 0x00 }));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void connectionRefusedFailsTemporarily() throws Exception {
        int closedPort;
        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        try (SchemaRegistryClient unreachable = new SchemaRegistryClient(
                java.net.URI.create("http://127.0.0.1:" + closedPort), null,
                java.time.Duration.ofSeconds(1), 16, java.time.Duration.ofSeconds(30))) {
            RecordTransform transform = configure(config("recordValue"), unreachable);
            TransformException failure = transformFailure(transform,
                    input0(null, TestSupport.framed(1, TestSupport.avroWidget("gadget", 1))));
            Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
        }
    }

    @Test
    void registryTimeoutFailsTemporarily() throws Exception {
        // the registry accepts the connection but never answers within the client's request timeout
        registry.registerHang(31, 10_000);
        try (SchemaRegistryClient impatient = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofMillis(300), 16, java.time.Duration.ofSeconds(30))) {
            RecordTransform transform = configure(config("recordValue"), impatient);
            TransformException failure = transformFailure(transform,
                    input0(null, TestSupport.framed(31, TestSupport.avroWidget("gadget", 1))));
            Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
        }
    }

    @Test
    void bodyThatIsNotJsonFailsPermanently() {
        registry.registerRaw(32, 200, "this is not json");
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(32, TestSupport.avroWidget("gadget", 1))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("32").contains("not JSON");
    }

    @Test
    void unparseableAvroSchemaFailsPermanently() {
        registry.register(33, "{not avro at all", "AVRO");
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(33, TestSupport.avroWidget("gadget", 1))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("33").contains("Avro");
    }

    @Test
    void uncompilableJsonSchemaFailsPermanently() {
        registry.register(34, "{ \"items\": 5 }", "JSON");
        RecordTransform transform = configure(config("recordValue"));
        TransformException failure = transformFailure(transform,
                input0(null, TestSupport.framed(34, TestSupport.json("{\"items\":[]}"))));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("34").contains("JSON");
    }

    @Test
    void brokenSchemaIsFetchedOnceAndServedFromThePoisonCache() {
        registry.registerRaw(40, 200, "this is not json");
        RecordTransform transform = configure(config("recordValue"));
        TransformException first = transformFailure(transform,
                input0(null, TestSupport.framed(40, TestSupport.avroWidget("gadget", 1))));
        TransformException second = transformFailure(transform,
                input0(null, TestSupport.framed(40, TestSupport.avroWidget("gadget", 1))));
        Assertions.assertThat(first).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(second).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(registry.requestCount()).isEqualTo(1);
    }

    @Test
    void poisonEntriesCountTowardMaxCacheEntriesAndAreEvictedLeastRecentlyUsed() throws Exception {
        registry.register(41, TestSupport.AVRO_SCHEMA, "AVRO");
        registry.registerRaw(42, 200, "garbage");
        registry.register(43, TestSupport.AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient small = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 2, java.time.Duration.ofSeconds(30))) {
            RecordTransform transform = configure(config("recordValue"), small);
            // fill the cache with one positive entry and one poison entry; both count toward the bound
            assertValid(transform, null, TestSupport.framed(41, TestSupport.avroWidget("a", 1)));
            transformFailure(transform, input0(null, TestSupport.framed(42, TestSupport.avroWidget("a", 1))));
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
            // a third id evicts the least-recently-used entry (41); the poison entry (42) survives
            assertValid(transform, null, TestSupport.framed(43, TestSupport.avroWidget("a", 1)));
            Assertions.assertThat(registry.requestCount()).isEqualTo(3);
            // the poison entry is served from the cache: no fetch
            transformFailure(transform, input0(null, TestSupport.framed(42, TestSupport.avroWidget("a", 1))));
            Assertions.assertThat(registry.requestCount()).isEqualTo(3);
            // 41 was evicted by the poison entry occupying a slot: it is fetched again
            assertValid(transform, null, TestSupport.framed(41, TestSupport.avroWidget("a", 1)));
            Assertions.assertThat(registry.requestCount()).isEqualTo(4);
        }
    }

    @Test
    void negativeCacheTtlZeroDisablesNegativeCaching() {
        try (SchemaRegistryClient zeroTtl = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 16, java.time.Duration.ZERO)) {
            RecordTransform transform = configure(config("recordValue"), zeroTtl);
            TransformException first = transformFailure(transform,
                    input0(null, TestSupport.framed(77, TestSupport.avroWidget("gadget", 1))));
            TransformException second = transformFailure(transform,
                    input0(null, TestSupport.framed(77, TestSupport.avroWidget("gadget", 1))));
            Assertions.assertThat(first).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(second).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void expiredNegativeEntryIsRefetched() throws Exception {
        try (SchemaRegistryClient shortTtl = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 16, java.time.Duration.ofMillis(50))) {
            RecordTransform transform = configure(config("recordValue"), shortTtl);
            transformFailure(transform,
                    input0(null, TestSupport.framed(78, TestSupport.avroWidget("gadget", 1))));
            Thread.sleep(150);
            registry.register(78, TestSupport.AVRO_SCHEMA, "AVRO");
            assertValid(transform, null, TestSupport.framed(78, TestSupport.avroWidget("gadget", 1)));
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

}
