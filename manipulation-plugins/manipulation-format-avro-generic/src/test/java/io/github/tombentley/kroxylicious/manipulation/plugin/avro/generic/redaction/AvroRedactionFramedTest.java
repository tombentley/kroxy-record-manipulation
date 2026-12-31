/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.redaction;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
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
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType;

/**
 * Framed-mode behaviour, end to end against an in-process registry: records are produced with the Confluent
 * wire framing, decoded by the strict artifact, masked and written back with the carried shell codec — the
 * artefact cache, the zero-candidate poison policy and the re-framing path are exercised for real.
 */
class AvroRedactionFramedTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String CARD_SCHEMA = """
            {"type":"record","name":"Order","fields":[
              {"name":"card","type":{"type":"record","name":"Card","fields":[
                {"name":"number","type":"string"},
                {"name":"cvv","type":"string"}
              ]}},
              {"name":"backup","type":{"type":"record","name":"Backup","fields":[
                {"name":"cvv","type":"string"}
              ]}},
              {"name":"count","type":"int"},
              {"name":"note","type":["null","string"],"default":null}
            ]}""";

    private static final String COLL_SCHEMA = """
            {"type":"record","name":"Coll","fields":[
              {"name":"items","type":{"type":"array","items":{"type":"record","name":"Item","fields":[
                {"name":"b","type":"string"},
                {"name":"keep","type":"string"}
              ]}}},
              {"name":"attrs","type":{"type":"map","values":{"type":"record","name":"Attr","fields":[
                {"name":"b","type":"string"}
              ]}}}
            ]}""";

    private static final String PRIM_SCHEMA = """
            {"type":"record","name":"Prim","fields":[
              {"name":"n","type":"int"},
              {"name":"s","type":"string"},
              {"name":"blob","type":"bytes"},
              {"name":"toggle","type":"boolean"}
            ]}""";

    private static final String FIXED_SCHEMA = """
            {"type":"record","name":"Fix","fields":[
              {"name":"fxd","type":{"type":"fixed","name":"Four","size":4}}
            ]}""";

    private static final String NOPE_SCHEMA = """
            {"type":"record","name":"Nope","fields":[
              {"name":"nope","type":"string"}
            ]}""";

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of(new AvroSchemaCompiler())));
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private static JsonNode json(String literal) {
        try {
            return MAPPER.readTree(literal);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static AvroRedactionConfig.Mask mask(String path, String withLiteral) {
        return new AvroRedactionConfig.Mask(path, json(withLiteral), null);
    }

    private static AvroRedactionConfig.Mask base64Mask(String path, String base64) {
        return new AvroRedactionConfig.Mask(path, null, base64);
    }

    private static AvroRedactionConfig.Mask nullMask(String path) {
        return new AvroRedactionConfig.Mask(path, MAPPER.nullNode(), null);
    }

    private PayloadTransform masked(AvroRedactionConfig.Mask... entries) {
        return masked(null, null, entries);
    }

    private PayloadTransform masked(String treeType, AvroRedactionConfig.Mask... entries) {
        return masked(treeType, null, entries);
    }

    private PayloadTransform masked(String treeType, String encoding, AvroRedactionConfig.Mask... entries) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service is named in this suite anymore");
            }
        };
        return new AvroRedaction().configure(
                new AvroRedactionConfig(treeType, encoding, List.of(entries)), context);
    }

    private static Schema parse(String schema) {
        return new Schema.Parser().parse(schema);
    }

    private static byte[] encode(String schema, GenericRecord record) {
        try {
            Schema parsed = parse(schema);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(parsed);
            org.apache.avro.io.BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The entry the resolving step would have fetched and compiled, fetched from the in-process registry. */
    private io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry carriedEntry(int schemaId) {
        try {
            return client.schemaForIdAsync(schemaId).toCompletableFuture().join();
        }
        catch (java.util.concurrent.CompletionException e) {
            throw new IllegalStateException("the fixture registry could not serve schema id " + schemaId, e);
        }
    }

    /** A file-configured (unframed) AVRO entry, compiled at startup by the resolving step's shape. */
    private static io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry fileEntry(String schema) {
        io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId id = new io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId("AVRO",
                "ab".repeat(32));
        Object artifact = new AvroSchemaCompiler().compile(id, schema);
        return io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry.of(
                id, "AVRO", Map.of(io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType.AvroGeneric.INSTANCE, artifact),
                Map.of());
    }

    /** A registry-referenced (unframed) AVRO entry, as a configured {@code schema: {service, contentId}} would ride. */
    private io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry registryRefEntry(int schemaId) {
        return carriedEntry(schemaId);
    }

    /** Builds a payload in the shape the resolving head and the read step produce: tree-backed, tagged (ShellCodec, id), carrying the identity triple. */
    private Payload resolvedRecord(int schemaId, String schema, GenericRecord record) {
        Schema parsed = parse(schema);
        return Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ConfluentAvroGenericCodec(
                        schemaId, parsed),
                record, ByteBuffer.wrap(frame(schemaId, encode(schema, record))),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "AVRO",
                carriedEntry(schemaId));
    }

    /** An unframed member built the shape a configured-schema pipeline produces: bare codec, file-mode entry. */
    private static Payload unframedRecord(String schema, GenericRecord record) {
        Schema parsed = parse(schema);
        io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry entry = fileEntry(schema);
        return Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroGenericCodec(parsed),
                record, ByteBuffer.wrap(encode(schema, record)), entry.schemaId(), "AVRO", entry);
    }

    private static byte[] frame(int schemaId, byte[] payload) {
        byte[] framed = new byte[5 + payload.length];
        framed[0] = 0x00;
        ByteBuffer.wrap(framed).putInt(1, schemaId);
        System.arraycopy(payload, 0, framed, 5, payload.length);
        return framed;
    }

    private static GenericRecord card(String number, String cvv, String backupCvv, int count) {
        Schema schema = parse(CARD_SCHEMA);
        GenericRecord card = new GenericData.Record(schema.getField("card").schema());
        card.put("number", number);
        card.put("cvv", cvv);
        GenericRecord backup = new GenericData.Record(schema.getField("backup").schema());
        backup.put("cvv", backupCvv);
        GenericRecord record = new GenericData.Record(schema);
        record.put("card", card);
        record.put("backup", backup);
        record.put("count", count);
        record.put("note", null);
        return record;
    }

    private static GenericRecord prim(int n, String s, byte[] blob, boolean toggle) {
        Schema schema = parse(PRIM_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("n", n);
        record.put("s", s);
        record.put("blob", ByteBuffer.wrap(blob));
        record.put("toggle", toggle);
        return record;
    }

    private static Result<Payload> outcome(PayloadTransform transform, Payload member) throws Exception {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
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

    private static GenericRecord readBack(byte[] framed, String schema) throws java.io.IOException {
        Schema parsed = parse(schema);
        ConfluentFraming.Frame frame = ConfluentFraming.require(ByteBuffer.wrap(framed));
        return new org.apache.avro.generic.GenericDatumReader<GenericRecord>(parsed)
                .read(null, org.apache.avro.io.DecoderFactory.get().binaryDecoder(toByteArray(frame.payload()), null));
    }

    private static byte[] toByteArray(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    @Test
    void unsupportedTreeTypePinFailsTheFirstMemberNamingThePin() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked("avro-weird", mask("$.s", "\"x\""));

        Throwable t = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("avro-weird");
    }

    // ──────────────────────────────────────────────────────────────
    // presence and framing
    // ──────────────────────────────────────────────────────────────

    @Test
    void nullMemberPassesReferenceIdenticalWithoutInspection() throws Exception {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Result<Payload> result = outcome(transform, Payload.Null.INSTANCE);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
        Assertions.assertThat(registry.requestCount()).isZero();
    }

    @Test
    void emptyMemberFailsClosed() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Throwable t = failure(transform, Payload.ofBytes(ByteBuffer.wrap(new byte[0])));

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void memberWithoutDeframingFailsClosedNamingTheMissingStep() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Throwable t = failure(transform, Payload.ofBytes(ByteBuffer.wrap(encode(PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)))));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("SchemaResolution");
    }

    @Test
    void anUnframedFileConfiguredMemberMatchingAMaskIsMaskedWithTheDeclaredEncoding() throws Exception {
        PayloadTransform transform = masked(null, "binary", mask("$.s", "\"masked\""));
        GenericRecord record = prim(1, "original", new byte[]{ 1 }, true);

        Result<Payload> result = outcome(transform, unframedRecord(PRIM_SCHEMA, record));

        Payload out = ((Result.Value<Payload>) result).root();
        GenericRecord readBack = new org.apache.avro.generic.GenericDatumReader<GenericRecord>(parse(PRIM_SCHEMA))
                .read(null, org.apache.avro.io.DecoderFactory.get()
                        .binaryDecoder(toByteArray(out.bytes()), null));
        Assertions.assertThat(readBack.get("s")).hasToString("masked");
        Assertions.assertThat(out.schemaId()).isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId.class);
    }

    @Test
    void anUnframedFileConfiguredMemberMatchingAMaskWithoutEncodingFailsNamingTheKey() {
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));
        GenericRecord record = prim(1, "original", new byte[]{ 1 }, true);

        Throwable t = failure(transform, unframedRecord(PRIM_SCHEMA, record));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("encoding");
    }

    @Test
    void anUnframedAvroJsonMemberIsMaskedWithEncodingJsonDeclared() throws Exception {
        // ReadAvro encoding: json on an unframed member — the mask must re-encode with the same encoding
        PayloadTransform transform = masked(null, "json", mask("$.s", "\"masked\""));
        Schema parsed = parse(PRIM_SCHEMA);
        GenericRecord record = prim(1, "original", new byte[]{ 1 }, true);
        io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry entry = fileEntry(PRIM_SCHEMA);
        // materialise the Avro-JSON document by encoding the fixture through the JSON encoder
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        org.apache.avro.io.Encoder encoder = org.apache.avro.io.EncoderFactory.get().jsonEncoder(parsed, buffer);
        new GenericDatumWriter<GenericRecord>(parsed).write(record, encoder);
        encoder.flush();
        Payload member = Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroJsonCodec(parsed),
                record, ByteBuffer.wrap(buffer.toByteArray()),
                entry.schemaId(), "AVRO", entry);

        Result<Payload> result = outcome(transform, member);

        Payload rewritten = ((Result.Value<Payload>) result).root();
        GenericRecord readBack = new org.apache.avro.generic.GenericDatumReader<GenericRecord>(parsed)
                .read(null, org.apache.avro.io.DecoderFactory.get().jsonDecoder(parsed,
                        new String(toByteArray(rewritten.bytes()), java.nio.charset.StandardCharsets.UTF_8)));
        Assertions.assertThat(readBack.get("s")).hasToString("masked");
    }

    @Test
    void aHeaderFramedMemberIsMaskedWithTheFramingDescriptorPreserved() throws Exception {
        registry.register(3, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));
        Schema parsed = parse(PRIM_SCHEMA);
        GenericRecord record = prim(3, "original", new byte[]{ 1 }, true);
        Payload member = Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.HeaderAvroGenericCodec(
                        3, parsed, "__value_schema_id", 4),
                record, ByteBuffer.wrap(encode(PRIM_SCHEMA, record)),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(3), "AVRO", carriedEntry(3));

        Result<Payload> result = outcome(transform, member);

        Payload out = ((Result.Value<Payload>) result).root();
        Assertions.assertThat(out.framing()).isNotNull();
        Assertions.assertThat(out.framing().family()).isEqualTo("header");
        Assertions.assertThat(out.framing().header()).isEqualTo("__value_schema_id");
        Assertions.assertThat(out.schemaId()).isEqualTo(member.schemaId());
        GenericRecord readBack = new org.apache.avro.generic.GenericDatumReader<GenericRecord>(parsed)
                .read(null, org.apache.avro.io.DecoderFactory.get()
                        .binaryDecoder(toByteArray(out.bytes()), null));
        Assertions.assertThat(readBack.get("s")).hasToString("masked");
    }

    @Test
    void aSchemaTaggedMemberFailsNamingTheReadStep() {
        // the resolving step ran but nothing read the member — a pipeline wiring mistake; fail loudly
        registry.register(1, PRIM_SCHEMA, "AVRO");
        Payload member = Payload.SchemaTagged.of(
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(1), "AVRO", carriedEntry(1),
                ByteBuffer.wrap(encode(PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true))).asReadOnlyBuffer(),
                ByteBuffer.wrap(frame(1, encode(PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)))), null);
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("ReadAvro");
    }

    @Test
    void anUnframedFileConfiguredMemberMatchingNoPositionsTransitsReferenceIdentical() throws Exception {
        // a map key position that may exist in some datum — no poison; this datum lacks it
        PayloadTransform transform = masked(mask("$.attrs.needed", "\"x\""));
        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("items", new GenericData.Array<>(0, schema.getField("items").schema()));
        record.put("attrs", Map.of());
        Payload member = unframedRecord(COLL_SCHEMA, record);

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    /** A tree-backed codec tagged with a Long registry key whose bytes the strict artifact rejects. */
    private static final class GarbageBytesCodec implements io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<Object> {
        private final io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag tag = new io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag(
                GarbageBytesCodec.class, 1L);

        @Override
        public io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag tag() {
            return tag;
        }

        @Override
        public Object read(ByteBuffer bytes) {
            throw new IllegalStateException("never read");
        }

        @Override
        public ByteBuffer write(Object tree) {
            return ByteBuffer.wrap(new byte[]{ 0x7F });
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
        }
    }

    @Test
    void anEntryWhoseAvroFlavorIsPoisonedAtFetchTimeFailsPermanently() {
        // the registry serves the id, the document parses as JSON, but the AVRO flavor cannot compile —
        // the failure rides the entry's flavor and the first member surfaces it, fail closed
        registry.register(6, "{\"type\":\"bogus\"}", "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Throwable t = failure(transform, resolvedRecord(6, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void framedMemberFailsClosedWhenTheRegistryServesTheWrongRawType() {
        registry.register(1, PRIM_SCHEMA, "JSON");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));

        Throwable t = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
    }

    // ──────────────────────────────────────────────────────────────
    // masking pass
    // ──────────────────────────────────────────────────────────────

    @Test
    void noMatchReturnsMemberReferenceIdentical() throws Exception {
        registry.register(1, COLL_SCHEMA, "AVRO");
        // an out-of-bounds index is a candidate position (indexes always are), so no poison — and no match either
        PayloadTransform transform = masked(mask("$.items[999].b", "\"x\""));

        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("items", new GenericData.Array<>(0, schema.getField("items").schema()));
        record.put("attrs", Map.of());
        Payload member = resolvedRecord(1, COLL_SCHEMA, record);
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void nestedFieldIsMaskedAndFramingIdIsUnchanged() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.card.number", "\"0000-0000-0000-0000\""));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111111111111111", "123", "123", 1));
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Payload out = ((Result.Value<Payload>) result).root();
        Assertions.assertThat(out).isNotSameAs(member);
        ConfluentFraming.Frame frame = ConfluentFraming.require(out.bytes().duplicate());
        Assertions.assertThat(frame.schemaId()).isEqualTo(1);

        GenericRecord readBack = readBack(toByteArray(out.bytes()), CARD_SCHEMA);
        Assertions.assertThat(readBack.get("card"))
                .isEqualTo(card("0000-0000-0000-0000", "123", "123", 1).get("card"));
        Assertions.assertThat(((GenericRecord) readBack.get("backup")).get("cvv")).hasToString("123");
        // the unrelated positions survive the round trip byte-for-byte
        Assertions.assertThat(readBack.get("count")).isEqualTo(1);
        Assertions.assertThat(readBack.get("note")).isNull();
    }

    @Test
    void maskedRecordRoundTripsThroughTheStrictArtifact() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.card.number", "\"0000-0000-0000-0000\""));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111111111111111", "123", "123", 1));
        Result<Payload> result = outcome(transform, member);

        Payload out = ((Result.Value<Payload>) result).root();
        byte[] framed = toByteArray(out.bytes());
        byte[] bytes = toByteArray(ByteBuffer.wrap(framed).position(5).slice());

        var entry = client.schemaForIdAsync(1).toCompletableFuture().get();
        TreeType flavor = client.compilers().forRawType("AVRO").get(0).treeType();
        var artifact = entry.compiledAs(io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaParser.class, flavor);
        var parsed = artifact.parse(ByteBuffer.wrap(bytes),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions(1, Map.of()));
        Assertions.assertThat(parsed).isInstanceOf(Result.Value.class);
    }

    @Test
    void everyCvvAtAnyDepthIsMasked() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$..cvv", "\"000\""));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111111111111111", "123", "999", 1));
        Result<Payload> result = outcome(transform, member);

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), CARD_SCHEMA);
        Assertions.assertThat(((GenericRecord) readBack.get("card")).get("cvv")).hasToString("000");
        Assertions.assertThat(((GenericRecord) readBack.get("backup")).get("cvv")).hasToString("000");
        Assertions.assertThat(((GenericRecord) readBack.get("card")).get("number")).hasToString("4111111111111111");
    }

    @Test
    void wildcardMasksEveryItemFieldAndMapValueAtSelectorArm() throws Exception {
        registry.register(1, COLL_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.items[*].b", "\"***\""), mask("$.attrs[*].b", "\"***\""));

        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        GenericData.Array<GenericRecord> items = new GenericData.Array<>(2, schema.getField("items").schema());
        for (String name : List.of("one", "two")) {
            GenericRecord item = new GenericData.Record(schema.getField("items").schema().getElementType());
            item.put("b", name);
            item.put("keep", "keep-" + name);
            items.add(item);
        }
        record.put("items", items);
        Map<org.apache.avro.util.Utf8, GenericRecord> attrs = new java.util.LinkedHashMap<>();
        for (String name : List.of("x", "y")) {
            GenericRecord attr = new GenericData.Record(schema.getField("attrs").schema().getValueType());
            attr.put("b", name);
            attrs.put(new org.apache.avro.util.Utf8(name + "-key"), attr);
        }
        record.put("attrs", attrs);

        Result<Payload> result = outcome(transform, resolvedRecord(1, COLL_SCHEMA, record));

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), COLL_SCHEMA);
        @SuppressWarnings("unchecked")
        GenericData.Array<GenericRecord> readItems = (GenericData.Array<GenericRecord>) readBack.get("items");
        Assertions.assertThat((List<GenericRecord>) readItems).extracting(item -> item.get("b").toString()).containsExactly("***", "***");
        Assertions.assertThat((List<GenericRecord>) readItems).extracting(item -> item.get("keep").toString()).containsExactly("keep-one", "keep-two");
        @SuppressWarnings("unchecked")
        Map<org.apache.avro.util.Utf8, GenericRecord> readAttrs = (Map<org.apache.avro.util.Utf8, GenericRecord>) readBack.get("attrs");
        Assertions.assertThat(readAttrs.values()).extracting(attr -> attr.get("b").toString()).containsExactly("***", "***");
    }

    @Test
    void rootReplacementSubstitutesTheWholeDatum() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$", """
                {"card": {"number": "masked", "cvv": "000"},
                 "backup": {"cvv": "000"},
                 "count": 0,
                 "note": null}"""));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111111111111111", "123", "999", 7));
        Result<Payload> result = outcome(transform, member);

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), CARD_SCHEMA);
        Assertions.assertThat(((GenericRecord) readBack.get("card")).get("number")).hasToString("masked");
        Assertions.assertThat(((GenericRecord) readBack.get("card")).get("cvv")).hasToString("000");
        Assertions.assertThat(readBack.get("count")).isEqualTo(0);
    }

    @Test
    void masksApplyInConfiguredOrderLastWriteWins() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform first = masked(mask("$.card.number", "\"aaa\""), mask("$.card.number", "\"bbb\""));
        PayloadTransform second = masked(mask("$.card.number", "\"bbb\""), mask("$.card.number", "\"aaa\""));

        Result<Payload> one = outcome(first, resolvedRecord(1, CARD_SCHEMA, card("4111", "123", "123", 1)));
        Result<Payload> two = outcome(second, resolvedRecord(1, CARD_SCHEMA, card("4111", "123", "123", 1)));
        GenericRecord oneRead = readBack(toByteArray(((Result.Value<Payload>) one).root().bytes()), CARD_SCHEMA);
        GenericRecord twoRead = readBack(toByteArray(((Result.Value<Payload>) two).root().bytes()), CARD_SCHEMA);

        Assertions.assertThat(((GenericRecord) oneRead.get("card")).get("number")).hasToString("bbb");
        Assertions.assertThat(((GenericRecord) twoRead.get("card")).get("number")).hasToString("aaa");
    }

    @Test
    void wholeSubtreeIsReplacedWithAConformingLiteral() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.card", "{\"number\":\"masked\",\"cvv\":\"000\"}"));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111111111111111", "123", "999", 1));
        Result<Payload> result = outcome(transform, member);

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), CARD_SCHEMA);
        Assertions.assertThat(((GenericRecord) readBack.get("card")).get("number")).hasToString("masked");
        Assertions.assertThat(((GenericRecord) readBack.get("backup")).get("cvv")).hasToString("999");
    }

    @Test
    void withBase64MasksBytesPositionsVerbatim() throws Exception {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(base64Mask("$.blob", "AAECAw=="));

        Payload member = resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 9, 9, 9 }, true));
        Result<Payload> result = outcome(transform, member);

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), PRIM_SCHEMA);
        ByteBuffer blob = (ByteBuffer) readBack.get("blob");
        byte[] bytes = new byte[blob.remaining()];
        blob.duplicate().get(bytes);
        Assertions.assertThat(bytes).containsExactly(0, 1, 2, 3);
    }

    @Test
    void withBase64WrongFixedSizeFailsPermanentlyNamingFixed() throws Exception {
        registry.register(1, FIXED_SCHEMA, "AVRO");
        PayloadTransform transform = masked(base64Mask("$.fxd", "AAEC")); // 3 bytes, fixed(4) wants 4

        Throwable t = failure(transform, resolvedRecord(1, FIXED_SCHEMA, fixRecord()));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("fixed(4)");
    }

    private static GenericRecord fixRecord() {
        Schema schema = parse(FIXED_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("fxd", new GenericData.Fixed(schema.getField("fxd").schema(), new byte[]{ 1, 2, 3, 4 }));
        return record;
    }

    @Test
    void withBase64OfRightFixedSizeSucceeds() throws Exception {
        registry.register(1, FIXED_SCHEMA, "AVRO");
        PayloadTransform transform = masked(base64Mask("$.fxd", "AAECAw=="));

        Result<Payload> result = outcome(transform, resolvedRecord(1, FIXED_SCHEMA, fixRecord()));

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), FIXED_SCHEMA);
        Assertions.assertThat(((GenericData.Fixed) readBack.get("fxd")).bytes()).containsExactly(0, 1, 2, 3);
    }

    @Test
    void explicitNullLiteralReplacesNullablePositions() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        PayloadTransform transform = masked(nullMask("$.note"));

        Schema schema = parse(CARD_SCHEMA);
        GenericRecord record = card("4111", "123", "123", 1);
        record.put("note", "left at the gate");
        Result<Payload> result = outcome(transform, resolvedRecord(1, CARD_SCHEMA, record));

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), CARD_SCHEMA);
        Assertions.assertThat(readBack.get("note")).isNull();
    }

    @Test
    void explicitNullLiteralIntoNonNullablePositionFailsPermanently() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(nullMask("$.s"));

        Throwable t = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("/s");
        Assertions.assertThat(t.getMessage()).contains("string");
    }

    @Test
    void coercionFailureIsPermanentNamingPathLocatorAndExpectedType() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.n", "\"not-a-number\""));

        Throwable t = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("$.n").contains("/n").contains("int");
        // the replacement value never reaches the message
        Assertions.assertThat(t.getMessage()).doesNotContain("not-a-number");
    }

    // ──────────────────────────────────────────────────────────────
    // zero-candidate poisoning
    // ──────────────────────────────────────────────────────────────

    @Test
    void zeroCandidateSelectorPoisonsTheArtifactAndADifferentArtifactIsUnaffected() {
        registry.register(1, PRIM_SCHEMA, "AVRO"); // no 'nope' position
        registry.register(2, NOPE_SCHEMA, "AVRO"); // has 'nope'
        PayloadTransform transform = masked(mask("$.nope", "\"x\""));

        Throwable first = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(1, "s", new byte[]{ 1 }, true)));
        Assertions.assertThat(first).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(first.getMessage()).contains("$.nope");
        Assertions.assertThat(first.getMessage()).contains("schema id");

        Throwable second = failure(transform, resolvedRecord(1, PRIM_SCHEMA, prim(2, "s", new byte[]{ 1 }, false)));
        // the poison is cached: every later record under this artifact fails identically
        Assertions.assertThat(second.getMessage()).isEqualTo(first.getMessage());

        // a different artifact — the same config against a schema that has the position — is unaffected
        GenericRecord withNope = new GenericData.Record(parse(NOPE_SCHEMA));
        withNope.put("nope", "x");
        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(2, NOPE_SCHEMA, withNope)))
                .doesNotThrowAnyException();
    }

    @Test
    void nullablePositionHoldingNullIsAPositionAndGetsMasked() throws Exception {
        registry.register(1, CARD_SCHEMA, "AVRO");
        // 'note' is nullable; this record carries an explicit null — the position exists, so it matches
        PayloadTransform transform = masked(mask("$.note", "\"masked\""));

        Payload member = resolvedRecord(1, CARD_SCHEMA, card("4111", "123", "123", 1));
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isNotSameAs(member);
        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), CARD_SCHEMA);
        Assertions.assertThat(readBack.get("note")).hasToString("masked");
    }

    @Test
    void optionalMapKeyAbsentPassesReferenceIdentical() throws Exception {
        registry.register(1, COLL_SCHEMA, "AVRO");
        // the path names a map key position, which may exist in some datum — no poison; this datum lacks it
        PayloadTransform transform = masked(mask("$.attrs.needed", "\"***\""));

        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("items", new GenericData.Array<>(0, schema.getField("items").schema()));
        record.put("attrs", Map.of());
        Payload member = resolvedRecord(1, COLL_SCHEMA, record);
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void optionalAbsenceInAMapIsNotPoisonAndPasses() throws Exception {
        registry.register(1, COLL_SCHEMA, "AVRO");
        // the path names a map key position, which may exist in some datum — no poison; this datum lacks it
        PayloadTransform transform = masked(mask("$.attrs.needed", "\"***\""));

        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("items", new GenericData.Array<>(0, schema.getField("items").schema()));
        record.put("attrs", Map.of());

        Payload member = resolvedRecord(1, COLL_SCHEMA, record);
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void outOfBoundsIndexIsNotPoisonAndPasses() throws Exception {
        registry.register(1, COLL_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.items[999].b", "\"***\""));

        Schema schema = parse(COLL_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("items", new GenericData.Array<>(0, schema.getField("items").schema()));
        record.put("attrs", Map.of());

        Payload member = resolvedRecord(1, COLL_SCHEMA, record);
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void aForeignTreeFailsClosedAsNonConformance() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));
        // a tree-backed payload carrying a foreign tree — the admissibility gate rejects it before any walk
        Payload member = Payload.Tree.of(new GarbageBytesCodec(), new Object(), ByteBuffer.wrap(new byte[]{ 0x7F }),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(1), "AVRO", carriedEntry(1));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void aForeignTreeThatIsNotAvroIsRejectedBeforeAnyMatch() {
        registry.register(1, PRIM_SCHEMA, "AVRO");
        PayloadTransform transform = masked(mask("$.s", "\"masked\""));
        // a Jackson tree riding under a foreign codec tag — admissibility fails, and no position is walked
        Payload member = Payload.Tree.of(new GarbageBytesCodec(),
                com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode(),
                ByteBuffer.wrap(new byte[]{ 0x7F }),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(1), "AVRO", carriedEntry(1));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void decimalReplacementRoundTripsThroughTheArtifact() throws Exception {
        registry.register(1, """
                {"type":"record","name":"Price","fields":[
                  {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
                ]}""", "AVRO");
        PayloadTransform transform = masked(mask("$.amount", "\"12.30\""));

        Schema schema = parse("""
                {"type":"record","name":"Price","fields":[
                  {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
                ]}""");
        GenericRecord record = new GenericData.Record(schema);
        record.put("amount", ByteBuffer.wrap(BigDecimal.valueOf(411, 2).unscaledValue().toByteArray()));

        Result<Payload> result = outcome(transform, resolvedRecord(1,
                """
                        {"type":"record","name":"Price","fields":[
                          {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
                        ]}""", record));

        GenericRecord readBack = readBack(toByteArray(((Result.Value<Payload>) result).root().bytes()), """
                {"type":"record","name":"Price","fields":[
                  {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
                ]}""");
        ByteBuffer amount = (ByteBuffer) readBack.get("amount");
        byte[] bytes = new byte[amount.remaining()];
        amount.duplicate().get(bytes);
        Assertions.assertThat(new BigDecimal(new java.math.BigInteger(bytes), 2)).isEqualByComparingTo("12.30");
    }
}
