/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

class SchemaRegistryValidateTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), TestSupport.compilers());
        registry.register(1, TestSupport.AVRO_SCHEMA, "AVRO");
        registry.register(2, TestSupport.JSON_SCHEMA, "JSON");
        registry.register(3, "syntax = \"proto3\";", "PROTOBUF");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private static SchemaRegistryValidate.Config configService(String service, Integer avroMaxDecodedItems) {
        return new SchemaRegistryValidate.Config(service, avroMaxDecodedItems, null, null);
    }

    private static SchemaRegistryValidate.Config configService(String service, Integer avroMaxDecodedItems, String treeType) {
        return new SchemaRegistryValidate.Config(service, avroMaxDecodedItems, treeType, null);
    }

    private PayloadTransform configure(SchemaRegistryValidate.Config config) {
        return configure(config, client);
    }

    private PayloadTransform configure(SchemaRegistryValidate.Config config, SchemaRegistryClient serviceClient) {
        return configure(config, serviceClient, MapNameResolvers.none());
    }

    private PayloadTransform configure(SchemaRegistryValidate.Config config, SchemaRegistryClient serviceClient,
                                       MapNameResolvers plugins) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                return plugins.resolve(pluginClass, implementationName);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "'");
                }
                return serviceClass.cast(serviceClient);
            }
        };
        return new SchemaRegistryValidate().configure(config, context);
    }

    private static Payload present(byte[] bytes) {
        return Payload.ofBytes(java.nio.ByteBuffer.wrap(bytes));
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Result<Payload> outcome(PayloadTransform transform, Payload member) throws Exception {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
    }

    private static Throwable failure(PayloadTransform transform, Payload member) {
        try {
            Result<Payload> result = outcome(transform, member);
            Assertions.fail("expected the transform to fail, but it completed with " + result);
            throw new IllegalStateException();
        }
        catch (Exception e) {
            return unwrap(e);
        }
    }

    private static void assertValid(PayloadTransform transform, int schemaId, byte[] payload) throws Exception {
        Assertions.assertThat(outcome(transform, present(TestSupport.framed(schemaId, payload))))
                .isInstanceOf(Result.Value.class);
    }

    @Test
    void validAvroMemberPassesAndIsReturnedReferenceIdentical() throws Exception {
        PayloadTransform transform = configure(configService("registry", null));
        Payload member = present(TestSupport.framed(1, TestSupport.avroWidget("gadget", 3)));

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void validJsonMemberPasses() throws Exception {
        PayloadTransform transform = configure(configService("registry", null));
        Result<Payload> result = outcome(transform,
                present(TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"}"))));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void validJsonMemberIsReturnedReferenceIdentical() throws Exception {
        PayloadTransform transform = configure(configService("registry", null));
        Payload member = present(TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"}")));

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void nonConformingAvroMemberFailsWithSchemaConformanceExceptionNotRegistryContent() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(1, new byte[]{ 1, 2, 3 })));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class)
                .isNotInstanceOf(io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException.class);
        Assertions.assertThat(failure.getMessage()).contains("decode");
        Assertions.assertThat(((SchemaConformanceException) failure).problems()).isNotEmpty()
                .allSatisfy(problem -> {
                    Assertions.assertThat(problem.code()).isNotBlank();
                    Assertions.assertThat(problem.locator()).isNotNull();
                    Assertions.assertThat(problem.message()).isNotNull();
                });
    }

    @Test
    void nonConformingJsonMemberFailsWithSchemaConformanceException() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform,
                present(TestSupport.framed(2, TestSupport.json("{\"name\":42}"))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void avroWithTrailingGarbageFailsWithSchemaConformanceException() {
        PayloadTransform transform = configure(configService("registry", null));
        byte[] valid = TestSupport.avroWidget("gadget", 3);
        byte[] withGarbage = Arrays.copyOf(valid, valid.length + 2);
        withGarbage[valid.length] = 0x01;
        withGarbage[valid.length + 1] = 0x02;
        Throwable failure = failure(transform, present(TestSupport.framed(1, withGarbage)));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(failure.getMessage()).contains("trailing");
    }

    @Test
    void avroNullItemBombFailsWithTheDefaultItemBudget() {
        registry.register(50, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        PayloadTransform transform = configure(configService("registry", null));

        Throwable failure = failure(transform, present(TestSupport.framed(50, TestSupport.avroNullItems(2_000_000L))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(failure.getMessage()).contains("decode");
    }

    @Test
    void anExplicitLowItemBudgetReachesTheArtifact() throws Exception {
        registry.register(51, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        PayloadTransform transform = configure(configService("registry", 1000));

        Throwable failure = failure(transform, present(TestSupport.framed(51, TestSupport.avroNullItems(2_000_000L))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void avroItemBudgetCanBeRelaxedToZero() throws Exception {
        registry.register(52, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        PayloadTransform transform = configure(configService("registry", 0));

        Result<Payload> result = outcome(transform, present(TestSupport.framed(52, TestSupport.avroNullItems(2_000_000L))));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void filterWidePreFlightWalkFalseTurnsTheWalkOffForAScopeThatBindsNothing() throws Exception {
        // the service binds a filter-wide preFlightWalk: false on the built-in Avro compiler (the step-4
        // wiring channel); the step translates it to formatLimits and the artifact's walk never engages
        registry.register(53, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        try (SchemaRegistryClient wired = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                TestSupport.compilers(), Map.of("AvroSchemaCompiler", new AvroSchemaCompilerConfig(false)))) {
            PayloadTransform transform = configure(configService("registry", 1000), wired);

            Result<Payload> result = outcome(transform, present(TestSupport.framed(53, TestSupport.avroNullItems(2_000_000L))));

            Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        }
    }

    @Test
    void filterWidePreFlightWalkFalseLeavesTheDefaultOnWhenNothingIsBound() {
        // nothing bound anywhere: the artifact's default is unconditionally on, including for a low explicit bound
        registry.register(54, TestSupport.AVRO_NULL_ITEMS_SCHEMA, "AVRO");
        PayloadTransform transform = configure(configService("registry", 1000));

        Throwable failure = failure(transform, present(TestSupport.framed(54, TestSupport.avroNullItems(2_000_000L))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void explicitAvroMaxDecodedItemsWithNoLoadedAvroCompilerFailsConfiguration() {
        try (SchemaRegistryClient jsonOnly = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of(new JsonSchemaCompiler())))) {
            Assertions.assertThatThrownBy(() -> configure(configService("registry", 42), jsonOnly))
                    .isInstanceOf(PluginConfigurationException.class)
                    .hasMessageContaining("avroMaxDecodedItems")
                    .hasMessageContaining("avro.maxDeclaredItems")
                    .hasMessageContaining("JsonSchemaCompiler");
        }
    }

    @Test
    void explicitAvroMaxDecodedItemsWithNoLoadedCompilersFailsConfiguration() {
        try (SchemaRegistryClient none = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of()))) {
            Assertions.assertThatThrownBy(() -> configure(configService("registry", 42), none))
                    .isInstanceOf(PluginConfigurationException.class)
                    .hasMessageContaining("avroMaxDecodedItems")
                    .hasMessageContaining("no loaded AVRO");
        }
    }

    @Test
    void negativeAvroMaxDecodedItemsFailsAtConstruction() {
        Assertions.assertThatThrownBy(() -> new SchemaRegistryValidate.Config("registry", -1, null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("avroMaxDecodedItems");
    }

    @Test
    void blankTreeTypeFailsAtConstruction() {
        Assertions.assertThatThrownBy(() -> new SchemaRegistryValidate.Config("registry", null, "   ", null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("treeType");
    }

    @Test
    void jsonWithTrailingGarbageFailsWithSchemaConformanceException() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform,
                present(TestSupport.framed(2, TestSupport.json("{\"name\":\"gadget\"} garbage"))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void jsonWithConcatenatedDocumentsFailsWithSchemaConformanceException() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform,
                present(TestSupport.framed(2, TestSupport.json("{\"name\":\"a\"}{\"name\":\"b\"}"))));

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void jsonSchemaWithoutSchemaKeywordCompilesAgainst2020Default() throws Exception {
        registry.register(5,
                "{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\"}},\"required\":[\"name\"]}",
                "JSON");
        PayloadTransform transform = configure(configService("registry", null));

        Result<Payload> ok = outcome(transform, present(TestSupport.framed(5, TestSupport.json("{\"name\":\"gadget\"}"))));
        Assertions.assertThat(ok).isInstanceOf(Result.Value.class);

        Throwable failure = failure(transform, present(TestSupport.framed(5, TestSupport.json("{\"name\":42}"))));
        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void missingFramingFailsPermanentlyNamingTheFramingExpectation() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present("plain string".getBytes()));

        Assertions.assertThat(failure)
                .isInstanceOf(PermanentTransformException.class)
                .isNotInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(failure.getMessage()).contains("not in Confluent wire format");
    }

    @Test
    void framingTooShortFailsPermanently() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(new byte[]{ 0x00, 0x00 }));
        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void unknownSchemaIdFailsPermanently() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform,
                present(TestSupport.framed(987654, TestSupport.avroWidget("gadget", 1))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("987654");
    }

    @Test
    void registryFailureFailsTemporarily() {
        registry.registerRaw(4, 500, "{\"error_code\":500}");
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(4, TestSupport.avroWidget("gadget", 1))));

        Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void unsupportedSchemaTypeFailsPermanentlyNamingTheRawType() {
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(3, "whatever".getBytes())));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("PROTOBUF");
    }

    @Test
    void connectionRefusedFailsTemporarily() throws Exception {
        int closedPort;
        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            closedPort = socket.getLocalPort();
        }
        try (SchemaRegistryClient unreachable = new SchemaRegistryClient(
                java.net.URI.create("http://127.0.0.1:" + closedPort), null,
                java.time.Duration.ofSeconds(1), 16, java.time.Duration.ofSeconds(30), TestSupport.compilers())) {
            PayloadTransform transform = configure(configService("registry", null), unreachable);
            Throwable failure = failure(transform, present(TestSupport.framed(1, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
        }
    }

    @Test
    void registryTimeoutFailsTemporarily() throws Exception {
        registry.registerHang(31, 10_000);
        try (SchemaRegistryClient impatient = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofMillis(300), 16, java.time.Duration.ofSeconds(30), TestSupport.compilers())) {
            PayloadTransform transform = configure(configService("registry", null), impatient);
            Throwable failure = failure(transform, present(TestSupport.framed(31, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(failure).isInstanceOf(TemporaryTransformException.class);
        }
    }

    @Test
    void bodyThatIsNotJsonFailsPermanently() {
        registry.registerRaw(32, 200, "this is not json");
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(32, TestSupport.avroWidget("gadget", 1))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("32").contains("not JSON");
    }

    @Test
    void unparseableAvroSchemaFailsPermanently() {
        registry.register(33, "{not avro at all", "AVRO");
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(33, TestSupport.avroWidget("gadget", 1))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        // the failure names the flavor that failed to compile at fetch time (the recorded cause carries the detail)
        Assertions.assertThat(failure.getMessage()).contains("33").contains("avro-generic");
    }

    @Test
    void uncompilableJsonSchemaFailsPermanently() {
        registry.register(34, "{ \"items\": 5 }", "JSON");
        PayloadTransform transform = configure(configService("registry", null));
        Throwable failure = failure(transform, present(TestSupport.framed(34, TestSupport.json("{\"items\":[]}"))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("34").contains("JSON");
    }

    @Test
    void brokenSchemaIsFetchedOnceAndServedFromThePoisonCache() {
        registry.registerRaw(40, 200, "this is not json");
        PayloadTransform transform = configure(configService("registry", null));
        Throwable first = failure(transform, present(TestSupport.framed(40, TestSupport.avroWidget("gadget", 1))));
        Throwable second = failure(transform, present(TestSupport.framed(40, TestSupport.avroWidget("gadget", 1))));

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
                java.time.Duration.ofSeconds(2), 2, java.time.Duration.ofSeconds(30), TestSupport.compilers())) {
            PayloadTransform transform = configure(configService("registry", null), small);
            // fill the cache with one positive entry and one poison entry; both count toward the bound
            assertValid(transform, 41, TestSupport.avroWidget("a", 1));
            failure(transform, present(TestSupport.framed(42, TestSupport.avroWidget("a", 1))));
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
            // a third id evicts the least-recently-used entry (41); the poison entry (42) survives
            assertValid(transform, 43, TestSupport.avroWidget("a", 1));
            Assertions.assertThat(registry.requestCount()).isEqualTo(3);
            // the poison entry is served from the cache: no fetch
            failure(transform, present(TestSupport.framed(42, TestSupport.avroWidget("a", 1))));
            Assertions.assertThat(registry.requestCount()).isEqualTo(3);
            // 41 was evicted by the poison entry occupying a slot: it is fetched again
            assertValid(transform, 41, TestSupport.avroWidget("a", 1));
            Assertions.assertThat(registry.requestCount()).isEqualTo(4);
        }
    }

    @Test
    void negativeCacheTtlZeroDisablesNegativeCaching() {
        try (SchemaRegistryClient zeroTtl = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 16, java.time.Duration.ZERO, TestSupport.compilers())) {
            PayloadTransform transform = configure(configService("registry", null), zeroTtl);
            Throwable first = failure(transform, present(TestSupport.framed(77, TestSupport.avroWidget("gadget", 1))));
            Throwable second = failure(transform, present(TestSupport.framed(77, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(first).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(second).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void expiredNegativeEntryIsRefetched() throws Exception {
        try (SchemaRegistryClient shortTtl = new SchemaRegistryClient(
                java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 16, java.time.Duration.ofMillis(50), TestSupport.compilers())) {
            PayloadTransform transform = configure(configService("registry", null), shortTtl);
            failure(transform, present(TestSupport.framed(78, TestSupport.avroWidget("gadget", 1))));
            Thread.sleep(150);
            registry.register(78, TestSupport.AVRO_SCHEMA, "AVRO");
            assertValid(transform, 78, TestSupport.avroWidget("gadget", 1));
            Assertions.assertThat(registry.requestCount()).isEqualTo(2);
        }
    }

    @Test
    void nullMemberIsReturnedReferenceIdenticalWithoutAnyRegistryCall() throws Exception {
        PayloadTransform transform = configure(configService("registry", null));

        Result<Payload> result = outcome(transform, Payload.Null.INSTANCE);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
        Assertions.assertThat(registry.requestCount()).isZero();
    }

    @Test
    void emptyMemberFailsWithSchemaConformanceExceptionWithoutAnyRegistryCall() {
        PayloadTransform transform = configure(configService("registry", null));

        Throwable failure = failure(transform, Payload.Empty.INSTANCE);

        Assertions.assertThat(failure).isInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(((SchemaConformanceException) failure).problems())
                .singleElement()
                .satisfies(problem -> Assertions.assertThat(problem.code()).isEqualTo("empty"));
        Assertions.assertThat(registry.requestCount()).isZero();
    }

    @Test
    void aParserThrowingARuntimeExceptionMapsToAPermanentStaticFailure() throws Exception {
        registry.register(60, TestSupport.AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient fixture = fixtureClient(List.of(
                new MisbehavingParserCompiler(MisbehavingParserCompiler.Misbehaviour.RUNTIME_EXCEPTION)))) {
            PayloadTransform transform = configure(configService("registry", null), fixture);

            Throwable failure = failure(transform, present(TestSupport.framed(60, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class)
                    .isNotInstanceOf(SchemaConformanceException.class);
            Assertions.assertThat(failure.getMessage()).contains("payload failed to decode");
        }
    }

    @Test
    void aParserThrowingAStackOverflowMapsToAPermanentStaticFailure() throws Exception {
        registry.register(61, TestSupport.AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient fixture = fixtureClient(List.of(
                new MisbehavingParserCompiler(MisbehavingParserCompiler.Misbehaviour.STACK_OVERFLOW)))) {
            PayloadTransform transform = configure(configService("registry", null), fixture);

            Throwable failure = failure(transform, present(TestSupport.framed(61, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(failure.getMessage()).contains("payload failed to decode");
        }
    }

    @Test
    void aParserReturningClearMapsToAPermanentFailureNeverToClear() throws Exception {
        registry.register(62, TestSupport.AVRO_SCHEMA, "AVRO");
        try (SchemaRegistryClient fixture = fixtureClient(List.of(
                new MisbehavingParserCompiler(MisbehavingParserCompiler.Misbehaviour.RETURNS_CLEAR)))) {
            PayloadTransform transform = configure(configService("registry", null), fixture);

            Throwable failure = failure(transform, present(TestSupport.framed(62, TestSupport.avroWidget("gadget", 1))));

            Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
            Assertions.assertThat(failure.getMessage()).contains("never produces");
        }
    }

    @Test
    void absentTreeTypeWithTwoLoadedCompilersForARawTypeFailsConfigurationNamingTheCandidates() {
        SchemaCompilers twoForAvro = SchemaCompilers.of(List.of(
                new AvroSchemaCompiler(),
                new FixtureCompiler("AVRO", new TreeType.AvroSpecific(String.class)),
                new JsonSchemaCompiler()));
        try (SchemaRegistryClient ambiguous = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), twoForAvro)) {
            Assertions.assertThatThrownBy(() -> configure(configService("registry", null), ambiguous))
                    .isInstanceOf(PluginConfigurationException.class)
                    .hasMessageContaining("AVRO")
                    .hasMessageContaining("avro-generic")
                    .hasMessageContaining("avro-specific")
                    .hasMessageContaining("treeType");
        }
    }

    @Test
    void unknownTreeTypeFailsConfigurationListingSupportedNames() {
        Assertions.assertThatThrownBy(() -> configure(configService("registry", null, "no-such-token")))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("no-such-token")
                .hasMessageContaining("avro-generic")
                .hasMessageContaining("jackson2");
    }

    @Test
    void treeTypeMatchingIsCaseInsensitive() throws Exception {
        PayloadTransform transform = configure(configService("registry", null, "AVRO-Generic"));
        assertValid(transform, 1, TestSupport.avroWidget("gadget", 3));
    }

    @Test
    void aSharedTokenReportedByTwoCompilersFailsConfigurationNamingTheCandidates() {
        // same token in different case spellings — unique case-sensitively, so SchemaCompilers.of loads them;
        // the step matches tokens case-insensitively and fails closed on the ambiguity
        SchemaCompilers shared = SchemaCompilers.of(List.of(
                new FixtureCompiler("AVRO", new FixtureTreeType("Fixture-Token")),
                new FixtureCompilerB("AVRO", new FixtureTreeType("FIXTURE-token"))));
        try (SchemaRegistryClient sharedToken = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), shared)) {
            Assertions.assertThatThrownBy(() -> configure(configService("registry", null, "fixture-token"), sharedToken))
                    .isInstanceOf(PluginConfigurationException.class)
                    .hasMessageContaining("fixture-token")
                    .hasMessageContaining(FixtureCompiler.class.getName())
                    .hasMessageContaining(FixtureCompilerB.class.getName());
        }
    }

    @Test
    void pinnedTreeTypeIsUsedForTheRawType() throws Exception {
        PayloadTransform transform = configure(configService("registry", null, "avro-generic"));
        assertValid(transform, 1, TestSupport.avroWidget("gadget", 3));
    }

    @Test
    void pinnedTreeTypeWithNoFlavorForTheRawTypeFailsTheMemberPermanently() {
        // a global pin: the raw type's artifacts carry no jackson2 flavor, so the member fails closed
        PayloadTransform transform = configure(configService("registry", null, "jackson2"));
        Throwable failure = failure(transform, present(TestSupport.framed(1, TestSupport.avroWidget("gadget", 1))));

        Assertions.assertThat(failure).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(failure.getMessage()).contains("jackson2");
    }

    @Test
    void rejectsUnknownService() {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new IllegalStateException("not used");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service named '" + instanceName + "'");
            }
        };
        Assertions.assertThatThrownBy(() -> new SchemaRegistryValidate()
                .configure(configService("nope", null), context))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void rejectsBlankService() {
        Assertions.assertThatThrownBy(() -> configure(configService("   ", null)))
                .isInstanceOf(PluginConfigurationException.class);
    }

    private SchemaRegistryClient fixtureClient(List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> compilers) {
        return new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), SchemaCompilers.of(compilers));
    }

    /** A plugin-name → instance map for the rare tests that need plugins resolvable through the context. */
    private record MapNameResolvers(java.util.Map<String, Object> byName) {

        static MapNameResolvers none() {
            return new MapNameResolvers(java.util.Map.of());
        }

        @SuppressWarnings("unchecked")
        <P> P resolve(Class<P> pluginClass, String implementationName) {
            Object found = byName.get(implementationName);
            if (found == null) {
                throw new IllegalStateException("no plugin named: " + implementationName);
            }
            return pluginClass.cast(found);
        }
    }
}
