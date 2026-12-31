/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.WriteAvroConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId;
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

/**
 * The {@link WriteAvro} step: the encoding re-tag, both framing shapes, the no-op rule, the identity ride, and
 * the failure taxonomy. Members are minted by hand as {@code Payload.Tree}s exactly as the read stage produces
 * them — no registry, no network.
 */
class WriteAvroTest {

    private static final String STRING_SCHEMA = """
            {"type":"record","name":"Str","fields":[{"name":"s","type":"string"}]}""";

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

    private static PayloadTransform writer(String encoding) {
        return new WriteAvro().configure(new WriteAvroConfig(encoding), NO_SERVICES);
    }

    private static SchemaEntry avroEntry(SchemaId id) {
        Object artifact = new AvroSchemaCompiler().compile(id, STRING_SCHEMA);
        return SchemaEntry.of(id, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE, artifact), Map.of());
    }

    private static byte[] avroBinary(String datum) {
        GenericData.Record record = new GenericData.Record(STRING_AVRO_SCHEMA);
        record.put("s", new org.apache.avro.util.Utf8(datum));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<>(STRING_AVRO_SCHEMA).write(record, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    private static byte[] avroJson(String datum) {
        GenericData.Record record = new GenericData.Record(STRING_AVRO_SCHEMA);
        record.put("s", new org.apache.avro.util.Utf8(datum));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().jsonEncoder(STRING_AVRO_SCHEMA, out);
            new GenericDatumWriter<>(STRING_AVRO_SCHEMA).write(record, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new IllegalStateException(e);
        }
        return out.toByteArray();
    }

    /** An in-band (magic-byte) member tree, exactly as the reader produces it, retaining the original bytes. */
    private static Payload.Tree framedTree(long id, String encoding, SchemaEntry entry, byte[] payload) {
        byte[] member = frame(id, payload);
        PayloadCodec<Object> shell = shellFor("confluent", encoding, id, null, 4);
        Object tree = read(STRING_AVRO_SCHEMA, encoding, payload);
        return Payload.Tree.of(shell, tree, ByteBuffer.wrap(member), entry.schemaId(), "AVRO", entry);
    }

    /** An out-of-band (header) member tree, exactly as the reader produces it. */
    private static Payload.Tree headerTree(long id, int idBytes, String encoding, SchemaEntry entry, byte[] payload) {
        PayloadCodec<Object> shell = shellFor("header", encoding, id, "__value_schema_id", idBytes);
        Object tree = read(STRING_AVRO_SCHEMA, encoding, payload);
        return Payload.Tree.of(shell, tree, ByteBuffer.wrap(payload), entry.schemaId(), "AVRO", entry);
    }

    /** An unframed member tree, exactly as the reader produces it for a configured schema. */
    private static Payload.Tree unframedTree(SchemaId id, String encoding, SchemaEntry entry, byte[] payload) {
        PayloadCodec<Object> bare = "json".equals(encoding)
                ? new AvroJsonCodec(STRING_AVRO_SCHEMA)
                : new AvroGenericCodec(STRING_AVRO_SCHEMA);
        Object tree = read(STRING_AVRO_SCHEMA, encoding, payload);
        return Payload.Tree.of(bare, tree, ByteBuffer.wrap(payload), id, "AVRO", entry);
    }

    private static Object read(Schema schema, String encoding, byte[] payload) {
        try {
            GenericDatumReader<Object> reader = new GenericDatumReader<>(schema);
            if ("json".equals(encoding)) {
                return reader.read(null, DecoderFactory.get()
                        .jsonDecoder(schema, new String(payload, java.nio.charset.StandardCharsets.UTF_8)));
            }
            return reader.read(null, DecoderFactory.get().binaryDecoder(payload, null));
        }
        catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(ConfluentFraming.HEADER_BYTES + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    @SuppressWarnings("unchecked")
    private static PayloadCodec<Object> shellFor(String family, String encoding, long id,
                                                 @edu.umd.cs.findbugs.annotations.Nullable String header, int idBytes) {
        Schema schema = STRING_AVRO_SCHEMA;
        boolean json = "json".equals(encoding);
        return (PayloadCodec<Object>) switch (family) {
            case "confluent" -> json ? new ConfluentAvroJsonCodec(id, schema) : new ConfluentAvroGenericCodec(id, schema);
            case "header" -> json
                    ? new HeaderAvroJsonCodec(id, schema, header, idBytes)
                    : new HeaderAvroGenericCodec(id, schema, header, idBytes);
            default -> throw new IllegalStateException(family);
        };
    }

    private static Throwable await(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        Throwable t = stage.handle((result, error) -> error).toCompletableFuture().join();
        while (t instanceof CompletionException && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Payload resultValue(java.util.concurrent.CompletionStage<Result<Payload>> stage) {
        try {
            Result<Payload> result = stage.toCompletableFuture().get();
            assertThat(result).isInstanceOf(Result.Value.class);
            return ((Result.Value<Payload>) result).root();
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

    // --- the happy paths ---

    @Test
    void aFramedMemberWhoseEncodingAlreadyEqualsTheConfiguredOneTransitsReferenceIdentical() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary("tofu");
        Payload member = framedTree(42L, "binary", entry, payload);
        Payload result = resultValue(writer(null).apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
        // and the retained original bytes re-emit verbatim
        assertThat(copy(result.bytes())).containsExactly(frame(42L, payload));
    }

    @Test
    void anAbsentConfigurationIsAllDefaults() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary("tofu");
        Payload member = framedTree(42L, "binary", entry, payload);
        Payload result = resultValue(new WriteAvro().configure(null, NO_SERVICES).apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
    }

    @Test
    void anEncodingMigrationReTagsTheMemberAndReEncodesAtTheBoundary() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary("tofu");
        Payload member = framedTree(42L, "binary", entry, payload);
        Payload migrated = resultValue(writer("json").apply(member, PayloadContext.simple()));

        assertThat(migrated).isNotSameAs(member);
        assertThat(migrated.schemaId()).isEqualTo(new ContentId(42));
        assertThat(migrated.rawSchemaType()).isEqualTo("AVRO");
        assertThat(migrated.resolvedSchema()).isSameAs(entry);
        assertThat(migrated.framing()).isNotNull();
        assertThat(migrated.framing().family()).isEqualTo("confluent");
        assertThat(migrated.framing().encoding()).isEqualTo("json");
        // the retained original is dropped — the boundary re-encodes; the datum survives the round trip
        Object datum = new ConfluentAvroJsonCodec(42L, STRING_AVRO_SCHEMA).read(migrated.bytes());
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void anEncodingMigrationOfAJsonMemberToBinaryWorksAndKeepsTheIdentity() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroJson("tofu");
        Payload member = framedTree(42L, "json", entry, payload);
        Payload migrated = resultValue(writer("binary").apply(member, PayloadContext.simple()));

        assertThat(migrated.framing().encoding()).isEqualTo("binary");
        assertThat(migrated.schemaId()).isEqualTo(new ContentId(42));
        Object datum = new ConfluentAvroGenericCodec(42L, STRING_AVRO_SCHEMA).read(migrated.bytes());
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void anUnframedMemberIsAlwaysRetaggedAndTheDatumSurvives() {
        FileSchemaId id = new FileSchemaId("AVRO", "ab".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroBinary("tofu");
        Payload member = unframedTree(id, "binary", entry, payload);
        Payload result = resultValue(writer(null).apply(member, PayloadContext.simple()));

        // the carrier's encoding is not observable for an unframed member — it is always re-tagged
        assertThat(result).isNotSameAs(member);
        assertThat(result.schemaId()).isEqualTo(id);
        assertThat(result.framing()).isNull();
        Object datum = new AvroGenericCodec(STRING_AVRO_SCHEMA).read(result.bytes());
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void anUnframedMemberMigratesToAvroJsonWithoutARegistry() {
        FileSchemaId id = new FileSchemaId("AVRO", "cd".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroBinary("tofu");
        Payload member = unframedTree(id, "binary", entry, payload);
        Payload migrated = resultValue(writer("json").apply(member, PayloadContext.simple()));

        assertThat(migrated.framing()).isNull();
        Object datum = new AvroJsonCodec(STRING_AVRO_SCHEMA).read(migrated.bytes());
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void aHeaderFramedMemberMigrationKeepsTheHeaderDescriptor() {
        SchemaEntry entry = avroEntry(new ContentId(7));
        byte[] payload = avroBinary("tofu");
        Payload member = headerTree(7L, 4, "binary", entry, payload);
        Payload migrated = resultValue(writer("json").apply(member, PayloadContext.simple()));

        assertThat(migrated.framing()).isNotNull();
        assertThat(migrated.framing().family()).isEqualTo("header");
        assertThat(migrated.framing().header()).isEqualTo("__value_schema_id");
        assertThat(migrated.framing().idBytes()).isEqualTo(4);
        assertThat(migrated.framing().encoding()).isEqualTo("json");
        Object datum = new HeaderAvroJsonCodec(7L, STRING_AVRO_SCHEMA, "__value_schema_id", 4).read(migrated.bytes());
        assertThat(((GenericRecord) datum).get("s").toString()).isEqualTo("tofu");
    }

    @Test
    void aNoOpOnAHeaderFramedMemberIsReferenceIdentical() {
        SchemaEntry entry = avroEntry(new ContentId(7));
        byte[] payload = avroBinary("tofu");
        Payload member = headerTree(7L, 4, "binary", entry, payload);
        Payload result = resultValue(writer("binary").apply(member, PayloadContext.simple()));
        assertThat(result).isSameAs(member);
    }

    @Test
    void aTagCompatibleReTagNeedsNoReParseDownstream() {
        // re-tag with the same configured encoding on a json member — tag equality lets downstream steps reuse the tree
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroJson("tofu");
        Payload member = framedTree(42L, "json", entry, payload);
        Payload result = resultValue(writer("json").apply(member, PayloadContext.simple()));
        // framed + equal encoding is a no-op — reference-identical
        assertThat(result).isSameAs(member);
    }

    // --- the case-split contract ---

    @Test
    void anAbsentMemberPassesThroughReferenceIdentical() {
        Result<Payload> result = writer(null).apply(Payload.Null.INSTANCE, PayloadContext.simple())
                .toCompletableFuture().join();
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void anEmptyMemberFailsPermanently() {
        Throwable error = await(writer(null).apply(Payload.Empty.INSTANCE, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void aBytesMemberFailsNamingTheMissingReadStep() {
        Payload member = Payload.ofBytes(ByteBuffer.wrap(avroBinary("tofu")));
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("Bytes")
                .hasMessageContaining("ReadAvro");
    }

    @Test
    void aSchemaTaggedMemberFailsNamingTheMissingReadStep() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary("tofu");
        Payload member = Payload.SchemaTagged.of(entry.schemaId(), "AVRO", entry,
                ByteBuffer.wrap(payload), ByteBuffer.wrap(frame(42L, payload)), null);
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("Tree")
                .hasMessageContaining("ReadAvro");
    }

    @Test
    void aTreeOfAForeignRawTypeFailsNamingIt() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        Object tree = read(STRING_AVRO_SCHEMA, "binary", avroBinary("tofu"));
        Payload member = Payload.Tree.of(new AvroGenericCodec(STRING_AVRO_SCHEMA), tree, null,
                entry.schemaId(), "JSON", entry);
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("JSON")
                .hasMessageContaining("AVRO");
    }

    @Test
    void aTreeCarryingNoIdentityFailsNamingIt() {
        Object tree = read(STRING_AVRO_SCHEMA, "binary", avroBinary("tofu"));
        Payload member = Payload.Tree.of(new AvroGenericCodec(STRING_AVRO_SCHEMA), tree);
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("identity");
    }

    @Test
    void aTreeCarryingAnIdWithoutItsEntryFailsNamingIt() {
        Object tree = read(STRING_AVRO_SCHEMA, "binary", avroBinary("tofu"));
        Payload member = Payload.Tree.of(new AvroGenericCodec(STRING_AVRO_SCHEMA), tree, null,
                new ContentId(42), "AVRO", null);
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("entry");
    }

    @Test
    void aTreeWhoseResolvedSchemaIsNotAnEntryFailsNamingIt() {
        Object tree = read(STRING_AVRO_SCHEMA, "binary", avroBinary("tofu"));
        Payload member = Payload.Tree.of(new AvroGenericCodec(STRING_AVRO_SCHEMA), tree, null,
                new ContentId(42), "AVRO", "not an entry");
        Throwable error = await(writer(null).apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("SchemaEntry");
    }

    @Test
    void aFramedMemberCarryingANonRegistryIdentityFailsOnTheReTagPath() {
        // framed + encoding change ⇒ the shell needs a registry id; a FileSchemaId cannot mint one
        FileSchemaId id = new FileSchemaId("AVRO", "ab".repeat(32));
        SchemaEntry entry = avroEntry(id);
        byte[] payload = avroBinary("tofu");
        Payload member = unframedTree(id, "binary", entry, payload);
        // mint a framed tree by hand around the same identity (as a third-party head might produce)
        PayloadCodec<Object> shell = new ConfluentAvroGenericCodec(42L, STRING_AVRO_SCHEMA);
        Payload framed = Payload.Tree.of(shell, member.tree(), ByteBuffer.wrap(frame(42L, payload)), id, "AVRO", entry);
        Throwable error = await(writer("json").apply(framed, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("non-registry schema identity");
    }

    @Test
    void aFramedMemberCarryingAForeignFramingFamilyFailsNamingIt() {
        SchemaEntry entry = avroEntry(new ContentId(42));
        byte[] payload = avroBinary("tofu");
        // family is minted by the test codec — the writer supports the header and confluent families only
        PayloadCodec<Object> foreign = new ForeignFramingCodec(STRING_AVRO_SCHEMA);
        Object tree = read(STRING_AVRO_SCHEMA, "binary", payload);
        Payload member = Payload.Tree.of(foreign, tree, ByteBuffer.wrap(payload), entry.schemaId(), "AVRO", entry);
        Throwable error = await(writer("json").apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class)
                .hasMessageContaining("family");
    }

    @Test
    void anEntryWithNoAvroGenericFlavorFailsPermanently() {
        SchemaEntry entry = SchemaEntry.of(new ContentId(42), "AVRO", Map.of(), Map.of());
        Object tree = read(STRING_AVRO_SCHEMA, "binary", avroBinary("tofu"));
        PayloadCodec<Object> bare = new AvroGenericCodec(STRING_AVRO_SCHEMA);
        Payload member = Payload.Tree.of(bare, tree, null, entry.schemaId(), "AVRO", entry);
        Throwable error = await(writer("json").apply(member, PayloadContext.simple()));
        assertThat(error).isInstanceOf(PermanentTransformException.class);
    }

    private record ForeignFramingCodec(Schema schema)
            implements PayloadCodec<Object>, io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec {
        @Override
        public CodecTag tag() {
            return new CodecTag(ForeignFramingCodec.class, 42L);
        }

        @Override
        public Object read(ByteBuffer bytes) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer write(Object tree) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
        }

        @Override
        public io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing() {
            return new io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing() {
                @Override
                public String family() {
                    return "glue";
                }

                @Override
                public int prefixLength() {
                    return 0;
                }

                @Override
                public @edu.umd.cs.findbugs.annotations.Nullable String header() {
                    return "glue-header";
                }

                @Override
                public int idBytes() {
                    return 4;
                }

                @Override
                public String encoding() {
                    return "binary";
                }

                @Override
                public byte[] encode(Object schemaId) {
                    return new byte[]{ 0 };
                }
            };
        }
    }
}
