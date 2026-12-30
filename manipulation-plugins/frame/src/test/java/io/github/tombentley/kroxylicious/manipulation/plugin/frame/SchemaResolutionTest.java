/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.core.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.FileSchemaId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.core.schema.TreeType;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.plugin.frame.config.SchemaResolutionConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ConfluentJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaParser;

import static io.github.tombentley.kroxylicious.manipulation.plugin.frame.FrameTestSupport.JSON_SCHEMA;
import static io.github.tombentley.kroxylicious.manipulation.plugin.frame.FrameTestSupport.STRING_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@link SchemaResolution} step, end to end against an in-process registry and against configured
 * (registryless) schemas: both framing families, both formats, the configured file and registry-reference
 * shapes, every failure mode, and the no-parse contract. The parse-side suite lives with the readers; this
 * step only ever produces the pre-parse {@code SchemaTagged} case.
 */
class SchemaResolutionTest {

    private MockRegistry registry;
    private SchemaRegistryClient client;
    private SchemaRegistryClient jsonOnlyClient;

    @TempDir
    Path tempDir;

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
            public <T> T read(Payload payload, io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec<T> codec) {
                return simple.read(payload, codec);
            }

            @Override
            public <T> Payload write(io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec<T> codec, T tree) {
                return simple.write(codec, tree);
            }

            @Override
            public <T> Payload writeFramed(io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec<T> codec, T tree,
                                           ByteBuffer originalMember) {
                return simple.writeFramed(codec, tree, originalMember);
            }

            @Override
            public List<HeaderView> headers() {
                return headers;
            }
        };
    }

    private PayloadTransform resolver(SchemaRegistryClient registryClient, String framing, String idHeader,
                                      Integer idBytes) {
        SchemaResolutionConfig config = new SchemaResolutionConfig(framing, "registry", idHeader, idBytes, null);
        return new SchemaResolution().configure(config, FrameTestSupport.serviceContext(registryClient));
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

    private String schemaFile(String name, String content) {
        try {
            Path file = tempDir.resolve(name);
            Files.writeString(file, content, StandardCharsets.UTF_8);
            return file.toAbsolutePath().toString();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // --- the confluent (magic-byte) family, AVRO ---

    @Test
    void aFramedAvroMemberCarriesItsIdentityAndIsNotParsed() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = resolver(client, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));

        assertThat(payload).isInstanceOf(Payload.SchemaTagged.class);
        Payload.SchemaTagged tagged = (Payload.SchemaTagged) payload;
        assertThat(tagged.schemaId()).isEqualTo(new ContentId(42));
        assertThat(tagged.rawSchemaType()).isEqualTo("AVRO");
        // the carried entry is authoritative: it is the fetched entry, compiled at fetch time
        assertThat(tagged.resolvedSchema()).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry.class);
        var entry = (io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry) tagged.resolvedSchema();
        assertThat(entry.compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE)).isNotNull();
        // verbatim round trip: member bytes untouched, framed bytes == payload bytes + prefix
        assertThat(copy(tagged.bytes())).containsExactly(member);
        assertThat(copy(tagged.unframedBytes()))
                .containsExactly(FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        assertThat(copy(tagged.memberBytes())).containsExactly(member);
        // in-band framing: no descriptor rides the payload
        assertThat(tagged.framing()).isNull();
    }

    @Test
    void theFetchIsCoalescedAcrossCallers() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = resolver(client, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        payloadOf(transform.apply(Payload.ofBytes(Buffer(member.clone())), PayloadContext.simple()));
        assertThat(registry.requestCount()).isEqualTo(1);
    }

    private static ByteBuffer Buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes);
    }

    @Test
    void anAbsentMemberPassesThroughReferenceIdentical() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
        Result<Payload> result = transform.apply(Payload.Null.INSTANCE, PayloadContext.simple())
                .toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsPermanently() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
        Throwable error = await(transform.apply(Payload.Empty.INSTANCE, PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anUnframedMemberFailsPermanentlyNotAsARegistryFailure() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 1, 2, 3 })), PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error).isNotInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anUnknownIdFailsPermanentlyAndIsCached() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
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
        PayloadTransform transform = resolver(client, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        for (int i = 0; i < 2; i++) {
            Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member.clone())), PayloadContext.simple()));
            assertThat(error).isInstanceOf(PermanentTransformException.class);
        }
        assertThat(registry.requestCount()).isEqualTo(1);
    }

    @Test
    void aRegistryOutageYieldsTemporaryFailures() {
        registry.registerRaw(42, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        PayloadTransform transform = resolver(client, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void anAvroMemberUnderAJsonOnlyClasspathStillResolves() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        // the resolver does not select flavors or parse; it attaches the fetched entry as-is
        PayloadTransform transform = resolver(jsonOnlyClient, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu"));
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        // resolution succeeded — the unsupported entry is a fetch-time fact, not a resolution failure
        assertThat(((Payload.SchemaTagged) payload).resolvedSchema())
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry.class);
    }

    // --- the confluent (magic-byte) family, JSON ---

    @Test
    void aFramedJsonMemberIsCarriedVerbatimWithItsIdentity() {
        registry.register(42, JSON_SCHEMA, "JSON");
        PayloadTransform transform = resolver(client, "confluent", null, null);
        byte[] member = FrameTestSupport.frame(42L, "{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8));
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isEqualTo(new ContentId(42));
        assertThat(((Payload.SchemaTagged) payload).framing()).isNull();
        assertThat(copy(payload.bytes())).containsExactly(member); // whitespace retained
        assertThat(copy(payload.unframedBytes()))
                .containsExactly("{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void aFramedNonJsonMemberIsCarriedWithoutParsing() {
        registry.register(42, JSON_SCHEMA, "JSON");
        PayloadTransform transform = resolver(client, "confluent", null, null);
        // bytes that are not JSON at all — the resolver must not care; the reader decides
        byte[] member = FrameTestSupport.frame(42L, new byte[]{ 1, 2, 3 });
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(copy(payload.unframedBytes())).containsExactly(new byte[]{ 1, 2, 3 });
    }

    // --- the header family ---

    @Test
    void aHeaderFramedAvroMemberCarriesTheOutOfBandDescriptor() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 }))));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new ContentId(42));
        var framing = result.framing();
        assertThat(framing).isNotNull();
        assertThat(framing.family()).isEqualTo("header");
        assertThat(framing.header()).isEqualTo("__value_schema_id");
        assertThat(framing.prefixLength()).isZero();
        assertThat(framing.idBytes()).isEqualTo(4);
        assertThat(framing.encoding()).isEqualTo("binary");
        // the out-of-band encoding narrows the carried identity back to the header value on cue
        assertThat(framing.encode(result.schemaId())).containsExactly(new byte[]{ 0, 0, 0, 42 });
        assertThat(copy(result.bytes())).containsExactly(payload); // byte fidelity, no prefix
        assertThat(copy(result.unframedBytes())).containsExactly(payload);
    }

    @Test
    void aHeaderFramedJsonMemberReportsTheStrictEncoding() {
        registry.register(42, JSON_SCHEMA, "JSON");
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 }))));
        byte[] member = "{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8);
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), context));
        assertThat(result.framing().encoding()).isEqualTo("strict");
    }

    @Test
    void aHeaderFramedMemberWithAWrongLengthIdFailsPermanently() {
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 1 }))));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })), context));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__value_schema_id'")
                .hasMessageContaining("2 bytes");
    }

    @Test
    void aHeaderFramedMemberWithAMissingHeaderFailsPermanently() {
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })),
                contextWith(List.of())));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("'__value_schema_id'")
                .hasMessageContaining("absent");
    }

    @Test
    void aNullValuedHeaderFailsPermanently() {
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        PayloadContext context = contextWith(List.of(new HeaderView("__value_schema_id", null)));
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(new byte[]{ 9 })), context));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("null-valued");
    }

    @Test
    void theFirstOccurrenceOfADuplicatedHeaderWins() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = resolver(client, "header", "__value_schema_id", null);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = contextWith(List.of(
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42 })),
                new HeaderView("__value_schema_id", ByteBuffer.wrap(new byte[]{ 0, 0, 0, 7 }))));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new ContentId(42));
    }

    @Test
    void anEightByteHeaderIdBeyondInt32FailsPermanently() {
        PayloadTransform transform = resolver(client, "header", "apicurio.value.contentId", 8);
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
        PayloadTransform transform = resolver(client, "header", "apicurio.value.contentId", 8);
        byte[] payload = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        ByteBuffer value = ByteBuffer.allocate(8);
        value.putLong(42L);
        value.flip();
        PayloadContext context = contextWith(List.of(new HeaderView("apicurio.value.contentId", value)));
        Payload result = payloadOf(transform.apply(Payload.ofBytes(Buffer(payload.clone())), context));
        assertThat(result.schemaId()).isEqualTo(new ContentId(42));
        assertThat(result.framing().idBytes()).isEqualTo(8);
    }

    // --- a mis-wired pipeline: an already-resolved member ahead of this step ---

    @Test
    void aMemberThatAlreadyCarriesAResolvedSchemaFailsPermanently() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
        ByteBuffer bytes = Buffer(new byte[]{ 1, 2, 3 });
        Payload tagged = Payload.SchemaTagged.of(new ContentId(1), "AVRO", null, bytes.duplicate(), bytes, null);
        Throwable error = await(transform.apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("head of the pipeline");
    }

    @Test
    void aTreeMemberAheadOfThisStepFailsPermanently() {
        PayloadTransform transform = resolver(client, "confluent", null, null);
        Payload tree = Payload.Tree.of(new ConfluentJsonCodec(42L), JsonNodeFactory.instance.objectNode());
        Throwable error = await(transform.apply(tree, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("head of the pipeline");
    }

    // --- binding-time configuration checks ---

    @Test
    void glueIsRefusedLoudlyNamingTheFutureModule() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("glue", "registry", null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("glue")
                .hasMessageContaining("manipulation-framing-glue");
    }

    @Test
    void unknownFramingIsRefused() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("carrier-pigeon", "registry", null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("carrier-pigeon");
    }

    @Test
    void headerFramingRequiresAnIdHeader() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("header", "registry", null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
    }

    @Test
    void confluentFramingRejectsAnIdHeader() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("confluent", "registry", "__value_id", null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
    }

    @Test
    void confluentFramingRejectsIdBytes() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("confluent", "registry", null, 8, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idBytes");
    }

    @Test
    void anInvalidIdBytesIsRefused() {
        assertThatThrownBy(() -> new SchemaResolutionConfig("header", "registry", "h", 5, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idBytes");
    }

    @Test
    void aMissingShapeIsRefused() {
        assertThatThrownBy(() -> new SchemaResolutionConfig(null, "registry", null, null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("exactly one shape");
    }

    @Test
    void bothShapesTogetherAreRefused() {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema("/tmp/x", "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolutionConfig("confluent", "registry", null, null, schema))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("mutually exclusive");
    }

    @Test
    void aConfiguredShapeRejectsAFramingService() {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema("/tmp/x", "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolutionConfig(null, "registry", null, null, schema))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("schema.service");
    }

    @Test
    void aConfiguredShapeRejectsIdHeaderAndIdBytes() {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema("/tmp/x", "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolutionConfig(null, null, "__value_schema_id", null, schema))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
        assertThatThrownBy(() -> new SchemaResolutionConfig(null, null, null, 4, schema))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("idHeader");
    }

    @Test
    void aMissingServiceIsRefused() {
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig("confluent", null, null, null, null),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("service");
    }

    @Test
    void anEmptyFramingIsRefused() {
        assertThatThrownBy(() -> new SchemaResolutionConfig("  ", "registry", null, null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("framing");
    }

    // --- the configured file shape ---

    @Test
    void aFileConfiguredAvroPipelineResolvesWithoutAnyRegistry() {
        String path = schemaFile("orders.avsc", STRING_SCHEMA);
        Map<String, io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompiler> compilers = Map.of("AvroSchemaCompiler", new AvroSchemaCompiler());
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "AvroSchemaCompiler",
                null, null);
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(compilers, null)); // null client: any registry resolution blows up
        byte[] member = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));

        assertThat(payload).isInstanceOf(Payload.SchemaTagged.class);
        Payload.SchemaTagged tagged = (Payload.SchemaTagged) payload;
        assertThat(tagged.schemaId()).isInstanceOf(FileSchemaId.class);
        FileSchemaId id = (FileSchemaId) tagged.schemaId();
        assertThat(id.rawSchemaType()).isEqualTo("AVRO");
        assertThat(id.sha256Hex()).hasSize(64);
        assertThat(copy(tagged.bytes())).containsExactly(member); // wire bytes verbatim, no frame
        assertThat(copy(tagged.unframedBytes())).containsExactly(member);
        assertThat(tagged.framing()).isNull();
        assertThat(((io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry) tagged.resolvedSchema())
                .compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE)).isNotNull();
    }

    @Test
    void aFileConfiguredJsonPipelineResolvesWithoutAnyRegistry() {
        String path = schemaFile("orders.schema.json", JSON_SCHEMA);
        Map<String, io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompiler> compilers = Map.of("JsonSchemaCompiler", new JsonSchemaCompiler());
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "JSON", "JsonSchemaCompiler",
                null, null);
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(compilers, null));
        byte[] member = "{ \"s\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8);
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isInstanceOf(FileSchemaId.class);
        assertThat(((FileSchemaId) payload.schemaId()).rawSchemaType()).isEqualTo("JSON");
        assertThat(((io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry) payload.resolvedSchema())
                .compiledAs(JsonSchemaParser.class, TreeType.Jackson2.INSTANCE)).isNotNull();
    }

    @Test
    void anIdenticalFileContentSharesAnIdentityAcrossPaths() {
        String path1 = schemaFile("one.avsc", STRING_SCHEMA);
        String path2 = schemaFile("two.avsc", STRING_SCHEMA);
        Map<String, io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompiler> compilers = Map.of("AvroSchemaCompiler", new AvroSchemaCompiler());
        SchemaId first = identityOf(path1, compilers);
        SchemaId second = identityOf(path2, compilers);
        assertThat(first).isEqualTo(second);
    }

    private static FileSchemaId identityOf(String path,
                                           Map<String, io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompiler> compilers) {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "AvroSchemaCompiler",
                null, null);
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(compilers, null));
        byte[] member = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        return (FileSchemaId) payload.schemaId();
    }

    @Test
    void aMissingSchemaFileFailsConfiguration() {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(tempDir.resolve("nope.avsc").toString(),
                "AVRO", "AvroSchemaCompiler", null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("AvroSchemaCompiler", new AvroSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("nope.avsc");
    }

    @Test
    void anEmptySchemaFileFailsConfiguration() throws IOException {
        String path = schemaFile("empty.avsc", "");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("AvroSchemaCompiler", new AvroSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("empty");
    }

    @Test
    void anOversizeSchemaFileFailsConfiguration() {
        // the bound is 8 MiB; the file just has to be over it
        Path big = tempDir.resolve("big.avsc");
        try {
            byte[] chunk = new byte[1024 * 1024];
            try (java.io.OutputStream out = Files.newOutputStream(big)) {
                for (int i = 0; i < 9; i++) {
                    out.write(chunk);
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(big.toString(), "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("AvroSchemaCompiler", new AvroSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("bound");
    }

    @Test
    void anUncompilableSchemaFailsConfigurationNamingTheCompiler() {
        String path = schemaFile("broken.avsc", "{ not json at all ");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "AvroSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("AvroSchemaCompiler", new AvroSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("not compilable")
                .hasMessageContaining("AvroSchemaCompiler");
    }

    @Test
    void anUnknownCompilerNameFailsConfiguration() {
        String path = schemaFile("orders.avsc", STRING_SCHEMA);
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "NoSuchCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("AvroSchemaCompiler", new AvroSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("NoSuchCompiler");
    }

    @Test
    void aRawTypeAndCompilerMismatchFailsConfiguration() {
        String path = schemaFile("orders.schema.json", JSON_SCHEMA);
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(path, "AVRO", "JsonSchemaCompiler",
                null, null);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.pluginContext(Map.of("JsonSchemaCompiler", new JsonSchemaCompiler()), null)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("raw type");
    }

    @Test
    void aFileSchemaRequiresRawTypeAndCompiler() {
        String path = schemaFile("orders.avsc", STRING_SCHEMA);
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(path, null, "AvroSchemaCompiler", null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("rawType");
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(path, "AVRO", null, null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("compiler");
    }

    @Test
    void bothSourcesInOneSchemaBlockAreRefused() {
        String path = schemaFile("orders.avsc", STRING_SCHEMA);
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(path, "AVRO", "AvroSchemaCompiler",
                "registry", 1))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("exactly one source");
    }

    @Test
    void aRegistryReferenceRequiresServiceAndContentIdTogether() {
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, null, null, "registry", null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("service");
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, null, null, null, 42))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("service");
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, null, null, "registry", -1))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("contentId");
    }

    @Test
    void aRegistryReferenceRejectsFileModeKeys() {
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, "AVRO", null, "registry", 42))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("rawType");
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, null, "AvroSchemaCompiler", "registry", 42))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("compiler");
    }

    @Test
    void anEmptySchemaBlockIsRefused() {
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema(null, null, null, null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("exactly one source");
    }

    @Test
    void aBlankSchemaFilePathIsRefused() {
        assertThatThrownBy(() -> new SchemaResolutionConfig.Schema("   ", "AVRO", "AvroSchemaCompiler", null, null))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("file");
    }

    // --- the configured registry-reference shape ---

    @Test
    void aRegistryReferenceProbesAtConfigureAndResolvesAtRecordTime() {
        registry.register(42, STRING_SCHEMA, "AVRO");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(null, null, null, "registry", 42);
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.serviceContext(client));
        // the probe consumed the fetch; the record-time resolve is a cache hit
        assertThat(registry.requestCount()).isEqualTo(1);
        byte[] member = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isEqualTo(new ContentId(42));
        assertThat(payload.rawSchemaType()).isEqualTo("AVRO");
        assertThat(registry.requestCount()).isEqualTo(1);
        assertThat(copy(payload.bytes())).containsExactly(member);
        assertThat(payload.framing()).isNull();
    }

    @Test
    void aRegistryReferenceToAnUnknownIdFailsConfiguration() {
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(null, null, null, "registry", 404);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("404");
    }

    @Test
    void aRegistryReferenceToAPoisonedSchemaFailsConfiguration() {
        registry.registerRaw(42, 422, "{\"error_code\":42201,\"message\":\"unparseable\"}");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(null, null, null, "registry", 42);
        assertThatThrownBy(() -> new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.serviceContext(client)))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("42");
    }

    @Test
    void aRegistryReferenceDegradesToRecordTimeFetchOnATransportFault() {
        registry.registerRaw(42, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(null, null, null, "registry", 42);
        // the outage must not stop the proxy: configure succeeds, records fail temporary
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.serviceContext(client));
        byte[] member = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Throwable error = await(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(TemporaryTransformException.class);
    }

    @Test
    void aRegistryReferenceRecoversOnceTheRegistryHeals() {
        registry.registerRaw(42, 500, "{\"error_code\":50001,\"message\":\"boom\"}");
        SchemaResolutionConfig.Schema schema = new SchemaResolutionConfig.Schema(null, null, null, "registry", 42);
        PayloadTransform transform = new SchemaResolution().configure(
                new SchemaResolutionConfig(null, null, null, null, schema),
                FrameTestSupport.serviceContext(client));
        // the registry recovers — transport failures are never cached
        registry.register(42, STRING_SCHEMA, "AVRO");
        byte[] member = FrameTestSupport.avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload payload = payloadOf(transform.apply(Payload.ofBytes(Buffer(member)), PayloadContext.simple()));
        assertThat(payload.schemaId()).isEqualTo(new ContentId(42));
    }

}
