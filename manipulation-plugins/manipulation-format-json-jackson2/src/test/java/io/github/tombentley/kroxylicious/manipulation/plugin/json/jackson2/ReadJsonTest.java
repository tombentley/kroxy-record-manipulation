/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.ReadJsonConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@link ReadJson} step: the schemaless and schemaful shapes, all the framing shapes (in-band magic byte,
 * out-of-band header, unframed), the failure taxonomy, and the one-parse-per-member contract. Members are minted
 * by hand as {@code SchemaTagged}/{@code Bytes} payloads exactly as the resolving head produces them — no
 * registry, no network.
 */
class ReadJsonTest {

    private static final String OBJECT_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}""";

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

    private static PayloadTransform reader(Map<String, Boolean> readFeatures, Map<String, Boolean> deserializationFeatures) {
        return new ReadJson().configure(new ReadJsonConfig(readFeatures, deserializationFeatures), NO_SERVICES);
    }

    private static SchemaEntry jsonEntry(SchemaId id) {
        Object artifact = new JsonSchemaCompiler().compile(id, OBJECT_SCHEMA);
        return SchemaEntry.of(id, "JSON", Map.of(TreeType.Jackson2.INSTANCE, artifact), Map.of());
    }

    private static byte[] json(String document) {
        return document.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    private static ByteBuffer buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes);
    }

    /**
     * An in-band (magic-byte) member, exactly as the resolving head produces it: the member bytes carry the
     * framing, the payload bytes are the member minus the five framing prefix bytes, no descriptor rides.
     */
    private static Payload.SchemaTagged framedTagged(long id, byte[] payload, SchemaEntry entry) {
        byte[] member = frame(id, payload);
        return Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                buffer(payload), buffer(member), null);
    }

    /** An out-of-band (header) member: member bytes are exactly the payload; the descriptor rides the tag. */
    private static Payload.SchemaTagged headerTagged(long id, int idBytes, byte[] payload, SchemaEntry entry) {
        FramingTestDescriptor descriptor = new FramingTestDescriptor("__value_schema_id", idBytes, "strict");
        return Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                buffer(payload), buffer(payload), descriptor);
    }

    /** An unframed member: no framing anywhere — member bytes are the payload (a configured file schema). */
    private static Payload.SchemaTagged unframedTagged(SchemaId id, byte[] payload, SchemaEntry entry) {
        return Payload.SchemaTagged.of(id, "JSON", entry, buffer(payload), buffer(payload), null);
    }

    private static Object payloadOf(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        try {
            Result<Payload> result = stage.toCompletableFuture().get();
            assertThat(result).isInstanceOf(Result.Value.class);
            return ((Result.Value<Payload>) result).root();
        }
        catch (InterruptedException | ExecutionException e) {
            throw new IllegalStateException(e);
        }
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

    // --- the happy paths, per framing shape ---

    @Test
    void aFramedMemberIsDecodedOnceAndKeepsItsIdentity() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(new ContentId(42));
        assertThat(tree.rawSchemaType()).isEqualTo("JSON");
        assertThat(tree.resolvedSchema()).isSameAs(entry);
        // the original member bytes (framing included) are retained — an unedited member re-emits verbatim
        assertThat(copy(tree.bytes())).containsExactly(frame(42L, payload));
        assertThat(copy(tree.unframedBytes())).containsExactly(payload);
        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().family()).isEqualTo("confluent");
        assertThat(tree.framing().prefixLength()).isEqualTo(5);
        assertThat(tree.framing().header()).isNull();
        assertThat(tree.framing().encoding()).isEqualTo("strict");
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(new ReadJson().configure(null, NO_SERVICES)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(new ContentId(42));
    }

    @Test
    void aHeaderMemberIsDecodedAndCarriesTheHeaderDescriptor() {
        SchemaEntry entry = jsonEntry(new ContentId(7));
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(headerTagged(7L, 4, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(new ContentId(7));
        // member bytes are exactly the payload — no prefix to slice, the descriptor rides the tree
        assertThat(copy(tree.bytes())).containsExactly(payload);
        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().family()).isEqualTo("header");
        assertThat(tree.framing().header()).isEqualTo("__value_schema_id");
        assertThat(tree.framing().idBytes()).isEqualTo(4);
        assertThat(tree.framing().encoding()).isEqualTo("strict");
    }

    @Test
    void aHeaderMemberWithEightByteIdsIsHandledWidthAware() {
        SchemaEntry entry = jsonEntry(new ContentId(7));
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(headerTagged(7L, 8, payload, entry), PayloadContext.simple()));

        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().idBytes()).isEqualTo(8);
    }

    @Test
    void anUnframedMemberIsDecodedWithABareCodecAndKeepsItsIdentity() {
        FileSchemaId id = new FileSchemaId("JSON", "ab".repeat(32));
        SchemaEntry entry = jsonEntry(id);
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(unframedTagged(id, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(id);
        assertThat(tree.rawSchemaType()).isEqualTo("JSON");
        assertThat(tree.resolvedSchema()).isSameAs(entry);
        assertThat(tree.framing()).isNull();
        assertThat(copy(tree.bytes())).containsExactly(payload);
        assertThat(copy(tree.unframedBytes())).containsExactly(payload);
    }

    @Test
    void theValidatingArtifactIsNeverRead() {
        // the artifact is a real, compiled one — and the member does not conform to it; the reader does not care
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("\"not an object\"");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(((Payload.Tree) tree).as(new JsonCodec())).isNotNull();
    }

    // --- the schemaless mode ---

    @Test
    void aSchemalessMemberIsDecodedAndCarriesNoIdentity() {
        byte[] payload = json("{\"s\":\"tofu\"}");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isNull();
        assertThat(tree.rawSchemaType()).isNull();
        assertThat(tree.resolvedSchema()).isNull();
        assertThat(tree.framing()).isNull();
        // the original member bytes are retained — an unedited member re-emits verbatim
        assertThat(copy(tree.bytes())).containsExactly(payload);
    }

    @Test
    void aSchemalessMemberPassesTheRawTypeTokenVerbatim() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        // the raw type token is matched case-insensitively, verbatim on the tree
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "JsOn", entry,
                buffer(payload), buffer(payload), null);
        Payload tree = (Payload) payloadOf(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(tree.rawSchemaType()).isEqualTo("JSON");
    }

    @Test
    void aSchemalessDocumentWithTrailingGarbageFailsAsConformance() {
        byte[] payload = json("{\"a\":1} trailing");
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aSchemalessEmptyDocumentFailsAsConformance() {
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(new byte[0])), PayloadContext.simple()));
        // ofBytes normalises a zero-remaining buffer to Empty — conformance either way
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aSchemalessAllWhitespaceDocumentFailsAsConformance() {
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(json("   \n\t  "))), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aSchemalessDocumentWithDuplicateKeysFailsAsConformance() {
        byte[] payload = json("{\"a\":1,\"a\":2}");
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aSchemalessNonUtf8DocumentFailsAsConformance() {
        byte[] payload = new byte[]{ (byte) 0xC3, (byte) 0x28 }; // invalid UTF-8 sequence
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aSchemalessDocumentWithLeadingBomIsTolerated() {
        byte[] payload = new byte[]{ (byte) 0xEF, (byte) 0xBB, (byte) 0xBF };
        byte[] withBom = java.util.Arrays.copyOf(payload, payload.length + json("{\"a\":1}").length);
        System.arraycopy(json("{\"a\":1}"), 0, withBom, payload.length, json("{\"a\":1}").length);
        Payload tree = (Payload) payloadOf(reader(null, null).apply(Payload.ofBytes(buffer(withBom)), PayloadContext.simple()));
        assertThat(((Payload.Tree) tree).as(new JsonCodec()).get("a").asInt()).isEqualTo(1);
    }

    @Test
    void theReadFeaturesOverrideRelaxesCommentHandling() {
        byte[] payload = json("{\"a\": /* a comment */ 1}");
        Payload tree = (Payload) payloadOf(reader(Map.of("ALLOW_JAVA_COMMENTS", true), null)
                .apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));
        assertThat(((Payload.Tree) tree).as(new JsonCodec()).get("a").asInt()).isEqualTo(1);
    }

    @Test
    void theDeserializationFeaturesOverrideRelaxesDupKeyHandling() {
        byte[] payload = json("{\"a\":1,\"a\":2}");
        Payload tree = (Payload) payloadOf(reader(null, Map.of("FAIL_ON_READING_DUP_TREE_KEY", false))
                .apply(Payload.ofBytes(buffer(payload)), PayloadContext.simple()));
        assertThat(((Payload.Tree) tree).as(new JsonCodec()).get("a").asInt()).isEqualTo(2);
    }

    @Test
    void theOverridesApplyToSchemafulFramedMembersToo() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"a\": /* a comment */ 1}");
        Payload tree = (Payload) payloadOf(reader(Map.of("ALLOW_JAVA_COMMENTS", true), null)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(tree).isInstanceOf(Payload.Tree.class);
    }

    @Test
    void anUnknownReadFeatureNameFailsConfiguration() {
        assertThatThrownBy(() -> new ReadJson().configure(new ReadJsonConfig(Map.of("NOPE", true), null), NO_SERVICES))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("readFeatures")
                .hasMessageContaining("NOPE");
    }

    @Test
    void anUnknownDeserializationFeatureNameFailsConfiguration() {
        assertThatThrownBy(() -> new ReadJson().configure(new ReadJsonConfig(null, Map.of("NOPE", true)), NO_SERVICES))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("deserializationFeatures")
                .hasMessageContaining("NOPE");
    }

    // --- the case-split contract ---

    @Test
    void anAbsentMemberPassesThroughReferenceIdentical() {
        Result<Payload> result = reader(null, null).apply(Payload.Null.INSTANCE, PayloadContext.simple())
                .toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsPermanently() {
        Throwable error = await(reader(null, null).apply(Payload.Empty.INSTANCE, PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aTreeMemberFailsPermanentlyNamingTheCase() {
        Payload tree = Payload.Tree.of(new JsonCodec(), new com.fasterxml.jackson.databind.node.ObjectNode(
                com.fasterxml.jackson.databind.node.JsonNodeFactory.instance));
        Throwable error = await(reader(null, null).apply(tree, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("Tree");
    }

    @Test
    void aForeignRawTypeFailsPermanentlyNamingIt() {
        SchemaId id = new ContentId(42);
        SchemaEntry entry = SchemaEntry.of(id, "AVRO", Map.of(), Map.of());
        Payload member = Payload.SchemaTagged.of(id, "AVRO", entry,
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("AVRO");
    }

    @Test
    void aMissingRawSchemaTypeFailsPermanently() {
        Payload member = Payload.SchemaTagged.of(new ContentId(1), null, null,
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void anIdOnlyMemberFailsPermanentlyNamingTheMissingEntry() {
        Payload member = Payload.SchemaTagged.of(new ContentId(1), "JSON", null,
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("resolved schema");
    }

    @Test
    void aForeignResolvedSchemaTypeFailsPermanentlyNamingIt() {
        Payload member = Payload.SchemaTagged.of(new ContentId(1), "JSON", "not-an-entry",
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("String");
    }

    @Test
    void aFrameCarryingNoPayloadFailsAsConformance() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] member = frame(42L, new byte[0]);
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                buffer(new byte[0]), buffer(member), null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anUnknownInBandPrefixFailsPermanentlyNamingTheFraming() {
        // member carries three bytes the payload view does not — an in-band framing this reader does not support
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        byte[] member = new byte[]{ 1, 2, 3 };
        ByteBuffer memberBytes = ByteBuffer.allocate(member.length + payload.length)
                .put(member).put(payload).flip();
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                buffer(payload), memberBytes, null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("framing");
    }

    @Test
    void aConfluentShapedPrefixWithoutTheMagicByteFailsPermanently() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        byte[] member = frame(42L, payload);
        member[0] = 0x7F; // not the confluent magic byte
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "JSON", entry,
                buffer(payload), buffer(member), null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aFileIdentityUnderAFramedMemberFailsPermanently() {
        FileSchemaId fileId = new FileSchemaId("JSON", "ab".repeat(32)); // not an int-shaped identity
        SchemaEntry entry = jsonEntry(fileId);
        byte[] payload = json("{\"s\":\"tofu\"}");
        // carry a file id under an in-band framed member — the shell cannot be built from it
        Payload tagged = Payload.SchemaTagged.of(fileId, "JSON", entry,
                buffer(payload), buffer(frame(42L, payload)), null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("non-registry schema identity");
    }

    @Test
    void aFileIdentityUnderAHeaderMemberFailsPermanently() {
        FileSchemaId fileId = new FileSchemaId("JSON", "ab".repeat(32)); // not an int-shaped identity
        SchemaEntry entry = jsonEntry(fileId);
        byte[] payload = json("{\"s\":\"tofu\"}");
        // a header framing descriptor riding a file-mode member — the shell cannot be built from the id
        Payload.SchemaTagged tagged = headerTagged(42L, 4, payload, entry);
        Payload withFileId = Payload.SchemaTagged.of(fileId, "JSON", entry,
                tagged.payloadBytes(), tagged.memberBytes(), tagged.framing());
        Throwable error = await(reader(null, null).apply(withFileId, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("non-registry schema identity");
    }

    // --- the one-parse-per-member contract (ported) ---

    @Test
    void aFramedMemberIsParsedExactlyOnceAcrossSteps() {
        SchemaEntry entry = jsonEntry(new ContentId(42));
        byte[] payload = json("{\"s\":\"tofu\"}");
        PayloadContext context = PayloadContext.simple();
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(framedTagged(42L, payload, entry), context));

        // a later step reaching for the carried tree through a tag-compatible codec pays zero parses
        CountingCodec counting = new CountingCodec(new ConfluentJsonCodec(42L));
        Object first = context.read(tree, counting);
        Object second = context.read(tree, counting);
        assertThat(first).isInstanceOf(JsonNode.class);
        assertThat(second).isSameAs(first);
        assertThat(counting.reads.get()).isZero();
    }

    @Test
    void anUnframedMemberIsParsedExactlyOnceAcrossSteps() {
        FileSchemaId id = new FileSchemaId("JSON", "ef".repeat(32));
        SchemaEntry entry = jsonEntry(id);
        byte[] payload = json("{\"s\":\"tofu\"}");
        PayloadContext context = PayloadContext.simple();
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(unframedTagged(id, payload, entry), context));

        CountingCodec counting = new CountingCodec(new JsonCodec());
        Object first = context.read(tree, counting);
        assertThat(first).isInstanceOf(JsonNode.class);
        assertThat(context.read(tree, counting)).isSameAs(first);
        assertThat(counting.reads.get()).isZero();
    }

    @Test
    void aSchemalessMemberIsParsedExactlyOnceAcrossSteps() {
        byte[] payload = json("{\"s\":\"tofu\"}");
        PayloadContext context = PayloadContext.simple();
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(Payload.ofBytes(buffer(payload)), context));

        CountingCodec counting = new CountingCodec(new JsonCodec());
        Object first = context.read(tree, counting);
        assertThat(first).isInstanceOf(JsonNode.class);
        assertThat(context.read(tree, counting)).isSameAs(first);
        assertThat(counting.reads.get()).isZero();
    }

    // --- configuration ---

    @Test
    void theConfigurationBindsBothOverrideMaps() {
        ReadJsonConfig config = new ReadJsonConfig(
                Map.of("ALLOW_JAVA_COMMENTS", true),
                Map.of("FAIL_ON_READING_DUP_TREE_KEY", false));
        assertThat(config.readFeatures()).containsEntry("ALLOW_JAVA_COMMENTS", true);
        assertThat(config.deserializationFeatures()).containsEntry("FAIL_ON_READING_DUP_TREE_KEY", false);
    }

    @Test
    void anEmptyConfigurationBindsToTheDefaults() {
        ReadJsonConfig config = new ReadJsonConfig(null, null);
        assertThat(config.readFeatures()).isNull();
        assertThat(config.deserializationFeatures()).isNull();
    }

    /** A codec that mints the delegate's tag verbatim and counts read() calls — the parse detector. */
    private static final class CountingCodec<T> implements PayloadCodec<T> {

        private final PayloadCodec<T> delegate;
        final java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();

        CountingCodec(PayloadCodec<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public CodecTag tag() {
            return delegate.tag();
        }

        @Override
        public T read(ByteBuffer bytes) {
            reads.incrementAndGet();
            return delegate.read(bytes);
        }

        @Override
        public ByteBuffer write(T tree) {
            return delegate.write(tree);
        }

        @Override
        public Class<T> treeType() {
            return delegate.treeType();
        }
    }

    /** A minimal out-of-band descriptor — what the resolving head mints for the header framing. */
    private record FramingTestDescriptor(String header, int idBytes, String encoding)
            implements io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing {

        @Override
        public String family() {
            return "header";
        }

        @Override
        public int prefixLength() {
            return 0;
        }

        @Override
        public String encoding() {
            return encoding;
        }

        @Override
        public byte[] encode(Object schemaId) {
            if (schemaId instanceof ContentId contentId) {
                return HeaderFraming.encode(contentId.value(), idBytes);
            }
            if (schemaId instanceof GlobalId32 globalId) {
                return HeaderFraming.encode(globalId.value(), idBytes);
            }
            throw new PermanentTransformException("test descriptor narrows registry content ids only");
        }
    }
}
