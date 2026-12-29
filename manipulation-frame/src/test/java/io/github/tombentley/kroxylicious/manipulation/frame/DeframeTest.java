/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

import static io.github.tombentley.kroxylicious.manipulation.frame.FrameTestSupport.JSON_SCHEMA;
import static io.github.tombentley.kroxylicious.manipulation.frame.FrameTestSupport.STRING_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@link Deframe} step, end to end against an in-process registry: both framing families, both formats,
 * every failure mode, and the tag-reuse contract.
 */
class DeframeTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;
    private SchemaRegistryClient jsonOnlyClient;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = FrameTestSupport.client(registry,
                SchemaCompilers.of(List.of(new AvroSchemaCompiler(), new JsonSchemaCompiler())));
        jsonOnlyClient = FrameTestSupport.client(registry,
                SchemaCompilers.of(List.of(new JsonSchemaCompiler())));
    }

    @AfterEach
    void tearDown() {
        client.close();
        jsonOnlyClient.close();
        registry.close();
    }

    /** A context carrying the given headers, with no record context beyond them. */
    private static PayloadContext contextWith(List<HeaderView> headers) {
        PayloadContext simple = PayloadContext.simple();
        return new PayloadContext() {
            @Override
            public <T> T read(Payload payload, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<T> codec) {
                return simple.read(payload, codec);
            }

            @Override
            public <T> Payload write(io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<T> codec, T tree) {
                return simple.write(codec, tree);
            }

            @Override
            public <T> Payload writeFramed(io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<T> codec, T tree,
                                           ByteBuffer originalMember) {
                return simple.writeFramed(codec, tree, originalMember);
            }

            @Override
            public List<HeaderView> headers() {
                return headers;
            }
        };
    }

    private PayloadTransform deframer(SchemaRegistryClient registryClient, String framing, String idHeader,
                                      Integer idBytes, String treeType) {
        Deframe.Config config = new Deframe.Config("registry", framing, idHeader, idBytes, treeType, null);
        return new Deframe().configure(config, FrameTestSupport.serviceContext(registryClient));
    }

    private static Throwable await(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Throwable t = stage.handle((result, error) -> error).toCompletableFuture().join();
        // apply() may return the raw failure directly or wrapped — normalise for the assertions
        while (t instanceof CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Payload payloadOf(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        try {
            return ((Result.Value<Payload>) stage.toCompletableFuture().get()).root();
        }
        catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    // --- the confluent (magic-byte) family, AVRO ---

    @Test
    void aFramedAvroMemberIsParsedOnceAndCarriesItsIdentity() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
        assertThat(payload.framing()).isNotNull();
        assertThat(payload.framing().family()).isEqualTo("confluent");
        assertThat(payload.framing().prefixLength()).isEqualTo(5);
        assertThat(payload.framing().header()).isNull();
        assertThat(payload.framing().encoding()).isEqualTo("binary");
        assertThat(copy(payload.bytes())).containsExactly(member);
        assertThat(copy(payload.unframedBytes())).containsExactly(FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
    }

    private static ByteBuffer Buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes);
    }

    @Test
    void aFramedAvroMemberIsParsedExactlyOnceAcrossSteps() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        PayloadContext context = PayloadContext.simple();
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), context));
        // two more steps read the member through tag reuse — zero additional parses
        Schema schema = new Schema.Parser().parse(STRING_SCHEMA);
        var shell = new io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ConfluentAvroGenericCodec(42L, schema);
        assertThat(context.read(payload, shell)).isInstanceOf(GenericRecord.class);
        assertThat(context.read(payload, shell)).isInstanceOf(GenericRecord.class);
    }

    @Test
    void anAbsentMemberPassesThroughReferenceIdentical() {
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        Result<Payload> result = transform.apply(Payload.Null.INSTANCE, PayloadContext.simple())
                .toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsPermanently() {
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        Throwable error = await(transform.apply(Payload.Empty.INSTANCE, PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anUnframedMemberFailsPermanentlyNotAsARegistryFailure() {
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 1, 2, 3 })), PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error).isNotInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anUnknownIdFailsPermanentlyAndIsCached() {
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(404L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        for (int i = 0; i < 2; i++) {
            Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member.clone())), PayloadContext.simple()));
            assertThat(error).isInstanceOf(PermanentTransformException.class);
        }
        assertThat(registry.requestCount()).isEqualTo(1); // the 404 is negative-cached
    }

    @Test
    void aPoisonedContentFailureIsCachedWithoutRefetching() {
        registry.registerRaw(42, 422, "{\"error_code\":42201,\"message\":\"unparseable\"}");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        for (int i = 0; i < 2; i++) {
            Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member.clone())), PayloadContext.simple()));
            assertThat(error).isInstanceOf(PermanentTransformException.class);
        }
        assertThat(registry.requestCount()).isEqualTo(1);
    }

    @Test
    void anAvroMemberThatDoesNotConformFailsPermanently() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        // declares two ints, ends after one byte: not conformant
        byte[] member = FrameTestSupport.frame(42L, new byte[]{ 0, 1, 2 });
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aRegistryOutageYieldsTemporaryFailures() {
        registry.registerRaw(42, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(TemporaryTransformException.class);
    }

    // --- the confluent (magic-byte) family, JSON ---

    @Test
    void aFramedJsonMemberParsesWithItsIdentityAndKeepsExactBytes() {
        registry.register(42, JSON_SCHEMA, "JSON");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, "{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8));
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
        assertThat(payload.framing().encoding()).isEqualTo("strict");
        assertThat(copy(payload.bytes())).containsExactly(member); // whitespace retained
        assertThat(copy(payload.unframedBytes()))
                .containsExactly("{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void aFramedNonJsonMemberFailsPermanently() {
        registry.register(42, JSON_SCHEMA, "JSON");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, new byte[]{ 1, 2, 3 });
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    // --- the header family ---

    @Test
    void aHeaderFramedAvroMemberLeavesTheMemberBytesExactlyThePayload() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "header", "__value_schema_id", null, null);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 }))));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
        assertThat(result.framing().family()).isEqualTo("header");
        assertThat(result.framing().header()).isEqualTo("__value_schema_id");
        assertThat(result.framing().prefixLength()).isZero();
        assertThat(result.framing().idBytes()).isEqualTo(4);
        assertThat(copy(result.bytes())).containsExactly(payload); // byte fidelity, no prefix
        assertThat(copy(result.unframedBytes())).containsExactly(payload);
    }

    @Test
    void aHeaderFramedMemberWithAWrongLengthIdFailsPermanently() {
        PayloadTransform transform = deframer(client, "header", "__value_schema_id", null, null);
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 1 }))));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })), context));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__value_schema_id'")
                .hasMessageContaining("2 bytes");
    }

    @Test
    void aHeaderFramedMemberWithAMissingHeaderFailsPermanently() {
        PayloadTransform transform = deframer(client, "header", "__value_schema_id", null, null);
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })),
                contextWith(List.of())));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__value_schema_id'")
                .hasMessageContaining("absent");
    }

    @Test
    void aNullValuedHeaderFailsPermanently() {
        PayloadTransform transform = deframer(client, "header", "__value_schema_id", null, null);
        PayloadContext context = contextWith(List.of(new HeaderView("__value_schema_id", null)));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })), context));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("null-valued");
    }

    @Test
    void theFirstOccurrenceOfADuplicatedHeaderWins() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "header", "__value_schema_id", null, null);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 })),
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 7 }))));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
    }

    @Test
    void anEightByteHeaderIdBeyondInt32FailsPermanently() {
        PayloadTransform transform = deframer(client, "header", "apicurio.value.contentId", 8, null);
        ByteBuffer value = ByteBuffer.allocate(8);
        value.putLong(0x0100000000L);
        value.flip();
        PayloadContext context = contextWith(List.of(new HeaderView("apicurio.value.contentId", value)));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })), context));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("32-bit");
    }

    @Test
    void anEightByteHeaderIdRoundTripsAndResolves() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "header", "apicurio.value.contentId", 8, null);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        ByteBuffer value = ByteBuffer.allocate(8);
        value.putLong(42L);
        value.flip();
        PayloadContext context = contextWith(List.of(new HeaderView("apicurio.value.contentId", value)));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
    }

    // --- binding-time configuration checks ---

    @Test
    void glueIsRefusedLoudlyNamingTheFutureModule() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "glue", null, null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("glue")
                .hasMessageContaining("manipulation-framing-glue");
    }

    @Test
    void unknownFramingIsRefused() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "carrier-pigeon", null, null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("carrier-pigeon");
    }

    @Test
    void headerFramingRequiresAnIdHeader() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "header", null, null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
    }

    @Test
    void confluentFramingRejectsAnIdHeader() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "confluent", "__value_id", null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
    }

    @Test
    void confluentFramingRejectsIdBytes() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "confluent", null, 8, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idBytes");
    }

    @Test
    void anInvalidIdBytesIsRefused() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "header", "h", 5, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idBytes");
    }

    @Test
    void aMissingServiceIsRefused() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config(null, "confluent", null, null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("service");
    }

    @Test
    void anUnknownTreeTypePinIsRefused() {
        assertThatThrownBy(() -> new Deframe().configure(
                new Deframe.Config("registry", "confluent", null, null, "avro-specific", null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("avro-specific");
    }

    @Test
    void aNegativeDecodeBoundIsRefused() {
        assertThatThrownBy(() -> new Deframe.Config("registry", "confluent", null, null, null, -1))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void anAvroMemberUnderAJsonOnlyClasspathFailsPermanently() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(jsonOnlyClient, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void theDefaultFetchIsCoalescedAcrossCallers() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = deframer(client, "confluent", null, null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        payloadOf(transform.apply(Payload.ofBytes(Buffer(member.clone())), PayloadContext.simple()));
        assertThat(registry.requestCount()).isEqualTo(1);
    }
}
