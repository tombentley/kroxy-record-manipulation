/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.ReadAvroConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.RegistryContentException;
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
 * The {@link ReadAvro} step: both encodings, all the framing shapes (in-band magic byte, out-of-band header,
 * unframed), the failure taxonomy, and the one-parse-per-member contract. Members are minted by hand as
 * {@code SchemaTagged} payloads exactly as the resolving head produces them — no registry, no network.
 */
class ReadAvroTest {

    private static final String STRING_SCHEMA = """
            {"type":"record","name":"Str","fields":[{"name":"s","type":"string"}]}""";

    private static final String ARRAY_SCHEMA = """
            {"type":"record","name":"R","fields":[{"name":"a","type":{"type":"array","items":"int"}}]}""";

    private static final Schema STRING_AVRO_SCHEMA = new Schema.Parser().parse(STRING_SCHEMA);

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

    private static PayloadTransform reader(String encoding, Integer avroMaxDecodedItems) {
        return new ReadAvro().configure(new ReadAvroConfig(encoding, avroMaxDecodedItems), NO_SERVICES);
    }

    private static SchemaEntry avroEntry(SchemaId id) {
        Object artifact = new AvroSchemaCompiler().compile(id, STRING_SCHEMA);
        return SchemaEntry.of(id, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE, artifact), Map.of());
    }

    private static SchemaEntry arrayEntry(SchemaId id) {
        Object artifact = new AvroSchemaCompiler().compile(id, ARRAY_SCHEMA);
        return SchemaEntry.of(id, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE, artifact), Map.of());
    }

    private static byte[] avroBinary(String schemaText, String fieldName, Object value) {
        Schema schema = new Schema.Parser().parse(schemaText);
        GenericData.Record record = new GenericData.Record(schema);
        record.put(fieldName, value);
        return avroEncode(schema, record);
    }

    private static byte[] avroEncode(Schema schema, Object datum) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<>(schema).write(datum, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private static byte[] avroJson(String schemaText, String fieldName, Object value) {
        Schema schema = new Schema.Parser().parse(schemaText);
        GenericData.Record record = new GenericData.Record(schema);
        record.put(fieldName, value);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().jsonEncoder(schema, out);
            new GenericDatumWriter<>(schema).write(record, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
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
        return Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                buffer(payload), buffer(member), null);
    }

    /** An out-of-band (header) member: member bytes are exactly the payload; the descriptor rides the tag. */
    private static Payload.SchemaTagged headerTagged(long id, int idBytes, byte[] payload, SchemaEntry entry) {
        FramingTestDescriptor descriptor = new FramingTestDescriptor("__value_schema_id", idBytes, "binary");
        return Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                buffer(payload), buffer(payload), descriptor);
    }

    /** An unframed member: no framing anywhere — member bytes are the payload (a configured file schema). */
    private static Payload.SchemaTagged unframedTagged(SchemaId id, byte[] payload, SchemaEntry entry) {
        return Payload.SchemaTagged.of(id, "AVRO", entry, buffer(payload), buffer(payload), null);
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
    void binaryConfluentMemberIsDecodedOnceAndKeepsItsIdentity() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(new ContentId(42));
        assertThat(tree.rawSchemaType()).isEqualTo("AVRO");
        assertThat(tree.resolvedSchema()).isSameAs(entry);
        // the original member bytes (framing included) are retained — an unedited member re-emits verbatim
        assertThat(copy(tree.bytes())).containsExactly(frame(42L, payload));
        assertThat(copy(tree.unframedBytes())).containsExactly(payload);
        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().family()).isEqualTo("confluent");
        assertThat(tree.framing().prefixLength()).isEqualTo(5);
        assertThat(tree.framing().header()).isNull();
        assertThat(tree.framing().encoding()).isEqualTo("binary");
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(new ReadAvro().configure(null, NO_SERVICES)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(new ContentId(42));
    }

    @Test
    void binaryHeaderMemberIsDecodedAndCarriesTheHeaderDescriptor() {
        SchemaEntry entry = avroEntry(new ContentId(7));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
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
        assertThat(tree.framing().encoding()).isEqualTo("binary");
    }

    @Test
    void binaryHeaderMemberWithEightByteIdsIsHandledWidthAware() {
        SchemaEntry entry = avroEntry(new ContentId(7));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(headerTagged(7L, 8, payload, entry), PayloadContext.simple()));

        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().idBytes()).isEqualTo(8);
    }

    @Test
    void binaryUnframedMemberIsDecodedWithABareCodec() {
        FileSchemaId id = new FileSchemaId("AVRO", "ab".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(unframedTagged(id, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(tree.schemaId()).isEqualTo(id);
        assertThat(tree.framing()).isNull();
        assertThat(copy(tree.bytes())).containsExactly(payload);
        assertThat(copy(tree.unframedBytes())).containsExactly(payload);
    }

    @Test
    void jsonFramedMemberIsDecodedThroughAvroJson() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroJson(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(reader("json", null)
                .apply(framedTagged(42L, payload, entry), PayloadContext.simple()));

        assertThat(tree).isInstanceOf(Payload.Tree.class);
        assertThat(copy(tree.bytes())).containsExactly(frame(42L, payload));
        assertThat(tree.framing()).isNotNull();
        assertThat(tree.framing().encoding()).isEqualTo("json");
        Object datum = PayloadContext.simple().read(tree, new ConfluentAvroJsonCodec(42L, STRING_AVRO_SCHEMA));
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void jsonUnframedMemberIsDecodedWithABareJsonCodec() {
        FileSchemaId id = new FileSchemaId("AVRO", "cd".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroJson(STRING_SCHEMA, "s", "tofu");
        Payload tree = (Payload) payloadOf(reader("json", null)
                .apply(unframedTagged(id, payload, entry), PayloadContext.simple()));

        Object datum = PayloadContext.simple().read(tree, new AvroJsonCodec(STRING_AVRO_SCHEMA));
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    // --- encoding mismatch is ordinary non-conformance ---

    @Test
    void jsonConfigOnBinaryBytesFailsAsConformance() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Throwable error = await(reader("json", null).apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void binaryConfigOnJsonBytesFailsAsConformance() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroJson(STRING_SCHEMA, "s", "tofu");
        Throwable error = await(reader(null, null).apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void trailingGarbageFailsAsConformance() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        byte[] bloated = java.util.Arrays.copyOf(payload, payload.length + 1);
        Throwable error = await(reader(null, null).apply(framedTagged(42L, bloated, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
        assertThat(((SchemaConformanceException) error).problems())
                .anySatisfy(problem -> assertThat(problem.code()).isEqualTo("trailing-garbage"));
    }

    @Test
    void emptyFramedPayloadFailsAsConformance() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        Throwable error = await(reader(null, null).apply(framedTagged(42L, new byte[0], entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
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
    void aBytesMemberFailsPermanentlyNamingTheMissingResolutionStep() {
        Throwable error = await(reader(null, null).apply(Payload.ofBytes(buffer(new byte[]{ 1, 2, 3 })), PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("SchemaResolution");
    }

    @Test
    void aTreeMemberFailsPermanentlyNamingTheCase() {
        Payload tree = Payload.Tree.of(new AvroGenericCodec(STRING_AVRO_SCHEMA),
                new GenericData.Record(STRING_AVRO_SCHEMA));
        Throwable error = await(reader(null, null).apply(tree, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("Tree");
    }

    @Test
    void aForeignRawTypeFailsPermanentlyNamingIt() {
        SchemaId id = new ContentId(42);
        SchemaEntry entry = SchemaEntry.of(id, "JSON", Map.of(), Map.of());
        Payload member = Payload.SchemaTagged.of(id, "JSON", entry,
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("JSON");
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
        Payload member = Payload.SchemaTagged.of(new ContentId(1), "AVRO", null,
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("resolved schema");
    }

    @Test
    void aForeignResolvedSchemaTypeFailsPermanentlyNamingIt() {
        Payload member = Payload.SchemaTagged.of(new ContentId(1), "AVRO", "not-an-entry",
                buffer(new byte[]{ 1 }), buffer(new byte[]{ 1 }), null);
        Throwable error = await(reader(null, null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("String");
    }

    @Test
    void anEntryWithNoAvroGenericFlavorFailsPermanently() {
        SchemaId id = new ContentId(9);
        SchemaEntry entry = SchemaEntry.of(id, "AVRO", Map.of(), Map.of());
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Throwable error = await(reader(null, null).apply(unframedTagged(id, payload, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(RegistryContentException.class);
    }

    @Test
    void anEntryWithARecordedAvroGenericFailureFailsPermanently() {
        SchemaId id = new ContentId(9);
        SchemaEntry entry = SchemaEntry.of(id, "AVRO", Map.of(),
                Map.of(TreeType.AvroGeneric.INSTANCE, new RegistryContentException("recorded at fetch time")));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        Throwable error = await(reader(null, null).apply(unframedTagged(id, payload, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(RegistryContentException.class);
    }

    @Test
    void anUnknownInBandPrefixFailsPermanentlyNamingTheFraming() {
        // member carries three bytes the payload view does not — an in-band framing this reader does not support
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        byte[] member = new byte[]{ 1, 2, 3 };
        ByteBuffer memberBytes = ByteBuffer.allocate(member.length + payload.length)
                .put(member).put(payload).flip();
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                buffer(payload), memberBytes, null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("framing");
    }

    @Test
    void aConfluentShapedPrefixWithoutTheMagicByteFailsPermanently() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        byte[] member = frame(42L, payload);
        member[0] = 0x7F; // not the confluent magic byte
        Payload tagged = Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                buffer(payload), buffer(member), null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aFileIdentityUnderAFramedMemberFailsPermanently() {
        FileSchemaId fileId = new FileSchemaId("AVRO", "ab".repeat(32)); // not an int-shaped identity
        SchemaEntry entry = avroEntry(fileId);
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        // carry a file id under an in-band framed member — the shell cannot be built from it
        Payload tagged = Payload.SchemaTagged.of(fileId, "AVRO", entry,
                buffer(payload), buffer(frame(42L, payload)), null);
        Throwable error = await(reader(null, null).apply(tagged, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
        assertThat(error.getMessage()).contains("non-registry schema identity");
    }

    // --- the declared-items bound ---

    @Test
    void aBinaryMemberDeclaringMoreItemsThanTheBoundFailsAsConformance() {
        SchemaEntry entry = arrayEntry(new ContentId(42));
        Schema schema = new Schema.Parser().parse(ARRAY_SCHEMA);
        GenericData.Record record = new GenericData.Record(schema);
        List<Integer> items = new java.util.ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            items.add(i);
        }
        record.put("a", items);
        byte[] payload = avroEncode(schema, record);
        Throwable error = await(reader(null, 10).apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(error).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void theDeclaredItemsBoundCanBeDisabled() {
        SchemaEntry entry = arrayEntry(new ContentId(42));
        Schema schema = new Schema.Parser().parse(ARRAY_SCHEMA);
        GenericData.Record record = new GenericData.Record(schema);
        List<Integer> items = new java.util.ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            items.add(i);
        }
        record.put("a", items);
        byte[] payload = avroEncode(schema, record);
        Payload tree = (Payload) payloadOf(reader(null, 0).apply(framedTagged(42L, payload, entry), PayloadContext.simple()));
        assertThat(tree).isInstanceOf(Payload.Tree.class);
    }

    // --- the one-parse-per-member contract (ported) ---

    @Test
    void aFramedAvroMemberIsParsedExactlyOnceAcrossSteps() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = PayloadContext.simple();
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(framedTagged(42L, payload, entry), context));

        // a later step reaching for the carried tree through a tag-compatible codec pays zero parses
        CountingCodec counting = new CountingCodec(new ConfluentAvroGenericCodec(42L, STRING_AVRO_SCHEMA));
        Object first = context.read(tree, counting);
        Object second = context.read(tree, counting);
        assertThat(first).isInstanceOf(GenericRecord.class);
        assertThat(second).isSameAs(first);
        assertThat(counting.reads.get()).isZero();
    }

    @Test
    void anUnframedMemberIsParsedExactlyOnceAcrossSteps() {
        FileSchemaId id = new FileSchemaId("AVRO", "ef".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroBinary(STRING_SCHEMA, "s", "tofu");
        PayloadContext context = PayloadContext.simple();
        Payload tree = (Payload) payloadOf(reader(null, null)
                .apply(unframedTagged(id, payload, entry), context));

        CountingCodec counting = new CountingCodec(new AvroGenericCodec(STRING_AVRO_SCHEMA));
        Object first = context.read(tree, counting);
        assertThat(first).isInstanceOf(GenericRecord.class);
        assertThat(context.read(tree, counting)).isSameAs(first);
        assertThat(counting.reads.get()).isZero();
    }

    // --- configuration ---

    @Test
    void anUnknownEncodingFailsConfiguration() {
        assertThatThrownBy(() -> new ReadAvroConfig("weird", null))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void aBlankEncodingFailsConfiguration() {
        assertThatThrownBy(() -> new ReadAvroConfig("  ", null))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void aNegativeBoundFailsConfiguration() {
        assertThatThrownBy(() -> new ReadAvroConfig(null, -1))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void aBoundWithJsonEncodingFailsConfiguration() {
        assertThatThrownBy(() -> new ReadAvroConfig("json", 1000))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void theEncodingTokenIsNormalised() {
        assertThat(new ReadAvroConfig(" Binary ", null).encoding()).isEqualTo("binary");
        assertThat(new ReadAvroConfig("JSON", null).encoding()).isEqualTo("json");
    }

    /** A codec that mints the delegate's tag verbatim and counts read() calls — the parse detector. */
    private static final class CountingCodec implements PayloadCodec<Object> {

        private final PayloadCodec<Object> delegate;
        final java.util.concurrent.atomic.AtomicInteger reads = new java.util.concurrent.atomic.AtomicInteger();

        CountingCodec(PayloadCodec<Object> delegate) {
            this.delegate = delegate;
        }

        @Override
        public CodecTag tag() {
            return delegate.tag();
        }

        @Override
        public Object read(ByteBuffer bytes) {
            reads.incrementAndGet();
            return delegate.read(bytes);
        }

        @Override
        public ByteBuffer write(Object tree) {
            return delegate.write(tree);
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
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
