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

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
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
 * The {@link Reframe} step: re-tagging a deframed member for a target schema id, with and without an encoding
 * change, against an in-process registry.
 */
class ReframeTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = FrameTestSupport.client(registry,
                SchemaCompilers.of(List.of(new AvroSchemaCompiler(), new JsonSchemaCompiler())));
        registry.register(42, STRING_SCHEMA, "AVRO");
        registry.register(43, STRING_SCHEMA, "AVRO");
        registry.register(44, JSON_SCHEMA, "JSON");
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private PayloadTransform deframer(String framing, String idHeader) {
        return new Deframe().configure(
                new Deframe.Config("registry", framing, idHeader, null, null, null),
                FrameTestSupport.serviceContext(client));
    }

    private PayloadTransform reframe(Long targetId, String encoding) {
        return new Reframe().configure(
                new Reframe.Config("registry", targetId, encoding, null),
                FrameTestSupport.serviceContext(client));
    }

    private Payload deframeAvroMember(PayloadTransform deframer, long id, String datum) {
        byte[] member = FrameTestSupport.frame(id, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", datum));
        Result<Payload> result = deframer.apply(Payload.ofBytes(ByteBuffer.wrap(member)), PayloadContext.simple())
                .toCompletableFuture().join();
        return ((Result.Value<Payload>) result).root();
    }

    private static Throwable await(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Throwable t = stage.handle((result, error) -> error).toCompletableFuture().join();
        while (t instanceof CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    @Test
    void aNoOpReframePassesTheMemberThroughReferenceIdentical() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(null, null);
        Result<Payload> result = reframe.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void aTargetIdReTagsTheMemberAndTheBoundaryReEncodesForIt() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        assertThat(reTagged.framing().family()).isEqualTo("confluent");
        assertThat(copy(reTagged.bytes()))
                .containsExactly(FrameTestSupport.frame(43L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu")));
    }

    @Test
    void anEncodingChangeReEncodesWithoutTouchingTheDatum() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(null, "json");
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        assertThat(reTagged.framing().encoding()).isEqualTo("json");
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42));
        String payload = new String(copy(reTagged.bytes()), 5, reTagged.bytes().remaining() - 5,
                StandardCharsets.UTF_8);
        assertThat(payload).isEqualTo("{\"s\":\"tofu\"}");
    }

    @Test
    void anUnknownTargetIdFailsPermanently() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(404L, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aRegistryOutageForTheTargetYieldsTemporaryFailures() {
        registry.registerRaw(500, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(500L, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void aNonDeframedMemberFailsPermanentlyNamingTheMissingStep() {
        Payload member = Payload.ofBytes(ByteBuffer.wrap(
                FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"))));
        PayloadTransform reframe = reframe(null, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("deframed")
                .hasMessageContaining("Deframe");
    }

    @Test
    void anEncodingThatDoesNotFitTheFormatFailsPermanently() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(null, "strict");
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("strict");
    }

    @Test
    void reFramingAcrossFormatsFailsPermanently() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(44L, null); // a JSON schema
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("AVRO to JSON");
    }

    @Test
    void aNegativeTargetIdIsRefusedAtBinding() {
        assertThatThrownBy(() -> new Reframe().configure(
                new Reframe.Config("registry", -1L, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("targetId");
    }

    @Test
    void anUnknownEncodingTokenIsRefusedAtBinding() {
        assertThatThrownBy(() -> new Reframe().configure(
                new Reframe.Config("registry", null, "xml", null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("encoding");
    }

    @Test
    void theCarriedDatumSurvivesATargetIdRewriteByteIdentically() {
        PayloadTransform deframer = deframer("confluent", null);
        Payload member = deframeAvroMember(deframer, 42L, "tofu");
        PayloadTransform reframe = reframe(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        // the re-encoded member decodes to an equal datum under the target schema
        Schema schema = new Schema.Parser().parse(STRING_SCHEMA);
        GenericRecord record = (GenericRecord) new io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ConfluentAvroGenericCodec(43L, schema)
                .read(reTagged.bytes());
        assertThat(record.get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void aHeaderFramedTargetRewriteCarriesTheNewIdInTheHeader() {
        PayloadTransform deframer = deframer("header", "__value_schema_id");
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = new PayloadContext() {
            private final PayloadContext simple = PayloadContext.simple();

            @Override
            public <T> T read(Payload p, io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<T> codec) {
                return simple.read(p, codec);
            }

            @Override
            public <T> Payload write(io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<T> codec, T tree) {
                return simple.write(codec, tree);
            }

            @Override
            public List<io.github.tombentley.kroxylicious.manipulation.records.HeaderView> headers() {
                return List.of(new io.github.tombentley.kroxylicious.manipulation.records.HeaderView(
                        "__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 })));
            }
        };
        Result<Payload> deframed = deframer.apply(Payload.ofBytes(ByteBuffer.wrap(payload)), context)
                .toCompletableFuture().join();
        Payload member = ((Result.Value<Payload>) deframed).root();
        PayloadTransform reframe = reframe(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, context)
                .toCompletableFuture().join()).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        assertThat(reTagged.framing().header()).isEqualTo("__value_schema_id");
        assertThat(reTagged.framing().encode(reTagged.schemaId())).containsExactly(0, 0, 0, 43);
    }
}
