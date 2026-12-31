/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame;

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

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ReadAvro;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.ReadAvroConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.ReframeConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;

import static io.github.tombentley.kroxylicious.manipulation.plugin.frame.FrameTestSupport.JSON_SCHEMA;
import static io.github.tombentley.kroxylicious.manipulation.plugin.frame.FrameTestSupport.STRING_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@link Reframe} step: re-tagging a resolved member for a target schema id, with and without an encoding
 * change, with and without a target registry — against an in-process registry.
 *
 * <p>The two modes are exercised separately: with {@code targetService} the target entry is fetched and carried;
 * without it no registry is named anywhere and no fetch may happen — those cases run against a context whose
 * {@code serviceClient} blows up, proving the no-registry-I/O mode performs none. Members are produced by the
 * real resolving head and read step ({@code SchemaResolution} then {@code ReadAvro}), exactly as they arrive in
 * a pipeline.</p>
 */
class ReframeTest {

    /** A context in which naming any registry service fails — proves a pipeline names no registry anywhere. */
    private static final PayloadInitializationContext NO_SERVICES = new PayloadInitializationContext() {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new PluginConfigurationException("no plugins in this test");
        }

        @Override
        public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
            throw new PluginConfigurationException("no registry in this test");
        }
    };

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

    private PayloadTransform resolver(String framing, String idHeader) {
        return new SchemaResolution().configure(
                new SchemaResolutionConfig(framing, "registry", idHeader, null, null),
                FrameTestSupport.serviceContext(client));
    }

    private PayloadTransform reader() {
        return new ReadAvro().configure(new ReadAvroConfig(null, null), NO_SERVICES);
    }

    private PayloadTransform reframe(Long targetId, String encoding) {
        return new Reframe().configure(
                new ReframeConfig(targetId, encoding, null), NO_SERVICES);
    }

    private PayloadTransform reframeAdopting(Long targetId, String encoding) {
        return new Reframe().configure(
                new ReframeConfig(targetId, encoding, "registry"),
                FrameTestSupport.serviceContext(client));
    }

    private Payload readAvroMember(String framing, String idHeader, long id, String datum) {
        return readAvroMember(framing, idHeader, id, datum, PayloadContext.simple());
    }

    private Payload readAvroMember(String framing, String idHeader, long id, String datum, PayloadContext context) {
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", datum);
        byte[] member = "header".equals(framing) ? payload : FrameTestSupport.frame(id, payload);
        Result<Payload> resolved = resolver(framing, idHeader)
                .apply(Payload.ofBytes(ByteBuffer.wrap(member)), context)
                .toCompletableFuture().join();
        Result<Payload> result = reader()
                .apply(((Result.Value<Payload>) resolved).root(), context)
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
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframe(null, null);
        Result<Payload> result = reframe.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = new Reframe().configure(null, NO_SERVICES);
        Result<Payload> result = reframe.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void aTargetIdReTagsTheMemberAndTheBoundaryReEncodesForIt() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframe(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        assertThat(reTagged.framing().family()).isEqualTo("confluent");
        assertThat(copy(reTagged.bytes()))
                .containsExactly(FrameTestSupport.frame(43L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu")));
    }

    @Test
    void aTargetIdReTagWithoutATargetServicePerformsNoRegistryIO() {
        // reframe(null-encoding, no service) against a context whose serviceClient blows up — the migration
        // case: the carried entry rides under the new id, no registry is consulted
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframe(43L, null);
        Result<Payload> result = reframe.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        Payload reTagged = ((Result.Value<Payload>) result).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        // the carried entry rides on — the identity triple is replaced as one unit
        assertThat(reTagged.resolvedSchema()).isSameAs(member.resolvedSchema());
    }

    @Test
    void anAdoptingTargetIdFetchesAndCarriesTheTargetEntry() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframeAdopting(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        // the fetched target entry rides the payload — not the carried one
        assertThat(reTagged.resolvedSchema()).isNotSameAs(member.resolvedSchema());
        assertThat(copy(reTagged.bytes()))
                .containsExactly(FrameTestSupport.frame(43L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu")));
    }

    @Test
    void anEncodingChangeReEncodesWithoutTouchingTheDatum() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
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
    void anUnknownTargetIdFailsPermanentlyWhenAnAdoptingServiceIsNamed() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframeAdopting(404L, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void anUnknownTargetIdPassesWithoutAServiceBecauseNoneIsConsulted() {
        // without targetService there is no fetch to fail — the operator asserted content-identity
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframe(404L, null);
        Result<Payload> result = reframe.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root().schemaId())
                .isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(404));
    }

    @Test
    void aRegistryOutageForTheTargetYieldsTemporaryFailures() {
        registry.registerRaw(500, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframeAdopting(500L, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void aMemberWithoutAResolvingStepFailsPermanentlyNamingTheMissingStep() {
        Payload member = Payload.ofBytes(ByteBuffer.wrap(
                FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"))));
        PayloadTransform reframe = reframe(null, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("schema identity")
                .hasMessageContaining("SchemaResolution");
    }

    @Test
    void aPreParseMemberFailsPermanentlyNamingTheMissingReadStep() {
        // a SchemaResolution member ahead of the read step — this step never parses
        io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry entry = io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry.of(
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(42),
                "AVRO", java.util.Map.of(), java.util.Map.of());
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                ByteBuffer.wrap(payload), ByteBuffer.wrap(FrameTestSupport.frame(42L, payload)), null);
        PayloadTransform reframe = reframe(null, null);
        Throwable error = await(reframe.apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("no tree")
                .hasMessageContaining("ReadAvro");
    }

    @Test
    void anEncodingThatDoesNotFitTheFormatFailsPermanently() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframe(null, "strict");
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("strict");
    }

    @Test
    void reFramingAcrossFormatsFailsPermanently() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframeAdopting(44L, null); // a JSON schema
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("AVRO to JSON");
    }

    @Test
    void aNegativeTargetIdIsRefusedAtBinding() {
        assertThatThrownBy(() -> new Reframe().configure(
                new ReframeConfig(-1L, null, null), NO_SERVICES))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("targetId");
    }

    @Test
    void aTargetIdBeyondTheSignedIntRangeFailsPermanentlyAtRecordTime() {
        // the binding is wide on purpose — the range rule lives at record time, against the member's framing
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        long tooWide = 1L << 32;
        PayloadTransform reframe = reframe(tooWide, null);
        Throwable error = await(reframe.apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("targetId");
    }

    @Test
    void anUnknownEncodingTokenIsRefusedAtBinding() {
        assertThatThrownBy(() -> new Reframe().configure(
                new ReframeConfig(null, "xml", null), NO_SERVICES))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("encoding");
    }

    @Test
    void aBlankTargetServiceIsRefusedAtBinding() {
        assertThatThrownBy(() -> new Reframe().configure(
                new ReframeConfig(null, null, "   "), NO_SERVICES))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("targetService");
    }

    @Test
    void theCarriedDatumSurvivesATargetIdRewriteByteIdentically() {
        Payload member = readAvroMember("confluent", null, 42L, "tofu");
        PayloadTransform reframe = reframeAdopting(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, PayloadContext.simple())
                .toCompletableFuture().join()).root();
        // the re-encoded member decodes to an equal datum under the target schema
        Schema schema = new Schema.Parser().parse(STRING_SCHEMA);
        GenericRecord record = (GenericRecord) new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ConfluentAvroGenericCodec(43L, schema)
                .read(reTagged.bytes());
        assertThat(record.get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void aHeaderFramedTargetRewriteCarriesTheNewIdInTheHeader() {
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
            public List<io.github.tombentley.kroxylicious.manipulation.spi.record.HeaderView> headers() {
                return List.of(new io.github.tombentley.kroxylicious.manipulation.spi.record.HeaderView(
                        "__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 })));
            }
        };
        Payload member = readAvroMember("header", "__value_schema_id", 42L, "tofu", context);
        PayloadTransform reframe = reframe(43L, null);
        Payload reTagged = ((Result.Value<Payload>) reframe.apply(member, context)
                .toCompletableFuture().join()).root();
        assertThat(reTagged.schemaId()).isEqualTo(new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(43));
        assertThat(reTagged.framing().header()).isEqualTo("__value_schema_id");
        assertThat(reTagged.framing().encode(reTagged.schemaId())).containsExactly(0, 0, 0, 43);
    }
}
