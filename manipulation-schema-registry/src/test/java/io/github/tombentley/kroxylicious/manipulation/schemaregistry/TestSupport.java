/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ConfluentAvroGenericCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.ConfluentJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepInput;

import edu.umd.cs.findbugs.annotations.Nullable;

final class TestSupport {

    static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[{"name":"name","type":"string"},{"name":"count","type":"int"}]}
            """;

    static final String JSON_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"name":{"type":"string"}},"required":["name"]}
            """;

    static final String AVRO_NULL_ITEMS_SCHEMA = """
            {"type":"record","name":"Bomb","fields":[{"name":"items","type":{"type":"array","items":"null"}}]}
            """;

    static byte[] avroNullItems(long count) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            encoder.writeArrayStart();
            encoder.setItemCount(count);
            encoder.writeArrayEnd();
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private TestSupport() {
    }

    /**
     * Builds a payload in the shape Deframe's head produces, for fixture bytes that are a complete member: the
     * member arrives tree-backed tagged {@code (ShellCodec, id)} and carrying its original buffer — the payload
     * {@code SchemaRegistryValidate} consumes. AVRO is assumed unless the first non-whitespace byte is one of
     * the JSON openers; the Avro fixtures in this suite all use {@link #AVRO_SCHEMA}.
     *
     * <p>For bytes that do not decode as the schema (conformance-failure fixtures), the carried tree is a fresh
     * empty record — it is never encoded (the original buffer is retained and served verbatim); the tree is a
     * defective tree, which is what tree-typed AVRO conformance rejects.</p>
     */
    static Payload deframed(int schemaId, byte[] member) {
        byte first = firstNonWhitespace(member);
        if (first == '{' || first == '[') {
            return deframedJson(schemaId, new String(member, StandardCharsets.UTF_8));
        }
        return deframedAvro(schemaId, member, AVRO_SCHEMA);
    }

    /**
     * Builds a tree-backed payload whose framing descriptor names a family this build cannot re-frame
     * ({@code "alien"}) — the validate step has no shell for it, so it falls back to re-decoding the member's
     * bytes through the registry-compiled artifact (the fallback path: the budget and the pre-flight walk
     * apply there). The carried tree is a conformant/placeholder record as with {@link #deframedAvro}; it is
     * never consulted on this path.
     */
    static Payload deframedAlienAvro(int schemaId, byte[] member) {
        return deframedAvroWith(schemaId, new AlienFramedCodec(schemaId), member, AVRO_SCHEMA);
    }

    /** Builds a deframed AVRO payload for the given schema. */
    static Payload deframedAvro(int schemaId, byte[] member, String schemaText) {
        return deframedAvroWith(schemaId, new ConfluentAvroGenericCodec(schemaId, new Schema.Parser().parse(schemaText)),
                member, schemaText);
    }

    private static Payload deframedAvroWith(int schemaId,
                                            PayloadCodec<Object> shell,
                                            byte[] member, String schemaText) {
        Schema schema = new Schema.Parser().parse(schemaText);
        Object tree;
        try {
            tree = new GenericDatumReader<>(schema).read(null,
                    DecoderFactory.get().binaryDecoder(member, null));
        }
        catch (RuntimeException | IOException e) {
            // the fixture's bytes are not conformant — a placeholder tree stands in (see deframed()); against a
            // record schema an empty record is a defective tree, which tree-typed AVRO conformance rejects
            tree = new GenericData.Record(schema);
        }
        return Payload.Tree.of(shell, tree, ByteBuffer.wrap(framed(schemaId, member)),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "AVRO", null);
    }

    /**
     * A minimal framing shell with an unrecognised family, to drive the no-shell fallback path. The member is
     * built carrying a registry content id as its schema identity (so the member is "deframed") and
     * {@code framing() == this} (so the member is tree-backed with a framing descriptor) — but
     * {@code family()} is one this build cannot re-frame, so the validate step has no shell and re-decodes
     * the bytes.
     */
    private static final class AlienFramedCodec
            implements PayloadCodec<Object>,
            FramedCodec,
            Framing {

        private final CodecTag tag;

        private AlienFramedCodec(long schemaId) {
            this.tag = new CodecTag(AlienFramedCodec.class, schemaId);
        }

        @Override
        public CodecTag tag() {
            return tag;
        }

        @Override
        public Object read(ByteBuffer bytes) {
            throw new IllegalStateException("the fixture shell does not decode; tests on this path re-parse inside the artifact");
        }

        @Override
        public ByteBuffer write(Object tree) {
            throw new IllegalStateException("the fixture shell does not encode; tests on this path never re-encode");
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
        }

        @Override
        public Framing framing() {
            return this;
        }

        @Override
        public String family() {
            return "alien";
        }

        @Override
        public int prefixLength() {
            return ConfluentFraming.HEADER_BYTES;
        }

        @Override
        public @Nullable String header() {
            return null;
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
        public byte[] encode(Object schemaKey) {
            return ConfluentFraming.encodeId(((Long) schemaKey).intValue());
        }
    }

    /** Builds a deframed JSON payload (any valid JSON document — strict-Jackson parse). */
    static Payload deframedJson(int schemaId, String document) {
        JsonNode tree;
        try {
            tree = MAPPER.readTree(document);
        }
        catch (JsonProcessingException e) {
            // the fixture's document is not JSON — a placeholder tree stands in (see deframed()); the JSON
            // artifacts parse bytes themselves in the fallback path
            tree = MAPPER.createObjectNode();
        }
        if (tree == null) {
            tree = MAPPER.createObjectNode();
        }
        return Payload.Tree.of(new ConfluentJsonCodec(schemaId), tree,
                ByteBuffer.wrap(framed(schemaId, document.getBytes(StandardCharsets.UTF_8))),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "JSON", null);
    }

    private static byte firstNonWhitespace(byte[] bytes) {
        for (byte b : bytes) {
            if (b != ' ' && b != '\t' && b != '\n' && b != '\r') {
                return b;
            }
        }
        return 0;
    }

    /** The real built-in compilers (Avro via avro-generic, JSON via jackson2), resolved as the proxy would enumerate them. */
    static SchemaCompilers compilers() {
        return SchemaCompilers
                .of(List.of(new AvroSchemaCompiler(), new JsonSchemaCompiler()));
    }

    /** Prepends the Confluent wire framing (magic byte + big-endian schema id) to a payload. */
    static byte[] framed(int schemaId, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(5 + payload.length);
        buffer.put(ConfluentFraming.MAGIC);
        buffer.putInt(schemaId);
        buffer.put(payload);
        return buffer.array();
    }

    static byte[] avroWidget(String name, int count) {
        Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("name", name);
        record.put("count", count);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    static byte[] json(String document) {
        return document.getBytes(StandardCharsets.UTF_8);
    }

    static ResolvedRecord resolved(byte[] key, byte[] value) {
        return new ResolvedRecord(
                key == null ? null : ByteBuffer.wrap(key).asReadOnlyBuffer(),
                value == null ? null : ByteBuffer.wrap(value).asReadOnlyBuffer(),
                List.of(),
                0L);
    }

    static StepInput stepInput(StepEdit pending, ResolvedRecord resolved) {
        RecordView backing = recordView(resolved.key(), resolved.value());
        return new StepInput() {
            @Override
            public String topic() {
                return "test-topic";
            }

            @Override
            public int partition() {
                return 0;
            }

            @Override
            public Subject subject() {
                return Subject.anonymous();
            }

            @Override
            public BatchView batch() {
                return batchViewProxy();
            }

            @Override
            public long offset() {
                return backing.offset();
            }

            @Override
            public long timestamp() {
                return backing.timestamp();
            }

            @Override
            public int sequence() {
                return backing.sequence();
            }

            @Override
            public int sizeInBytes() {
                return backing.sizeInBytes();
            }

            @Override
            public ResolvedRecord resolved() {
                return resolved;
            }
        };
    }

    static StepEdit keep() {
        return new StepEdit(RecordEdit.keep());
    }

    static StepEdit edit(RecordEdit edit) {
        return new StepEdit(edit);
    }

    static RecordView recordView(ByteBuffer key, ByteBuffer value) {
        return new RecordView() {
            @Override
            public long offset() {
                return 0;
            }

            @Override
            public long timestamp() {
                return 0;
            }

            @Override
            public int sequence() {
                return -1;
            }

            @Override
            public boolean hasKey() {
                return key != null;
            }

            @Override
            public ByteBuffer key() {
                return key;
            }

            @Override
            public boolean hasValue() {
                return value != null;
            }

            @Override
            public ByteBuffer value() {
                return value;
            }

            @Override
            public List<HeaderView> headers() {
                return List.of();
            }

            @Override
            public int sizeInBytes() {
                return 0;
            }
        };
    }

    static BatchView batchViewProxy() {
        return (BatchView) Proxy.newProxyInstance(TestSupport.class.getClassLoader(),
                new Class<?>[]{ BatchView.class },
                (proxy, method, args) -> {
                    Class<?> returnType = method.getReturnType();
                    if (returnType == boolean.class) {
                        return false;
                    }
                    if (returnType.isPrimitive()) {
                        return 0;
                    }
                    if (returnType == String.class) {
                        return "";
                    }
                    if (returnType == List.class) {
                        return List.of();
                    }
                    return null;
                });
    }
}
