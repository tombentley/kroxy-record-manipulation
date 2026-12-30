/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.io.JsonEncoder;

import io.github.tombentley.kroxylicious.manipulation.core.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;

/**
 * The framing-free Avro JSON codec: datum ↔ Avro's JSON encoding, no envelope of any kind, tagged
 * {@code (AvroJsonCodec.class, null)}. Avro JSON is the format the Avro spec defines for JSON payloads written
 * against a schema — it is not interchangeable with JSON Schema documents, and the two are not bridged by this
 * module. It exists so a re-framing step can re-encode an Avro member written against one schema id from binary
 * to Avro JSON under the same (or a different) id.
 *
 * <p>Trees are whatever {@code GenericDatumReader} produces (see {@link AvroGenericCodec}). Instances are
 * schema-scoped and thread-safe; decoder and encoder are created per call. The class is never shaded or
 * relocated.</p>
 */
public final class AvroJsonCodec implements PayloadCodec<Object> {

    private static final CodecTag TAG = new CodecTag(AvroJsonCodec.class, null);

    private final Schema schema;

    /**
     * Creates the codec for one schema.
     * @param schema the writer schema (never null; effectively immutable once parsed)
     */
    public AvroJsonCodec(Schema schema) {
        this.schema = java.util.Objects.requireNonNull(schema, "schema must not be null");
    }

    /**
     * The schema this codec encodes and decodes with.
     * @return the schema (never null)
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("EI_EXPOSE_REP") // deliberate sharing of the parsed Schema; effectively immutable once parsed — same posture as AvroSchemaParser#schema
    public Schema schema() {
        return schema;
    }

    @Override
    public CodecTag tag() {
        return TAG;
    }

    @Override
    public Object read(ByteBuffer bytes) {
        byte[] remaining = new byte[bytes.remaining()];
        bytes.duplicate().get(remaining);
        String document = new String(remaining, StandardCharsets.UTF_8);
        try {
            return new GenericDatumReader<>(schema)
                    .read(null, DecoderFactory.get().jsonDecoder(schema, document));
        }
        catch (IOException | RuntimeException e) {
            throw new IllegalArgumentException("payload is not Avro JSON for the schema: " + e.getMessage(), e);
        }
    }

    @Override
    public ByteBuffer write(Object tree) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            JsonEncoder encoder = EncoderFactory.get().jsonEncoder(schema, out);
            new GenericDatumWriter<>(schema).write(tree, encoder);
            encoder.flush();
            return ByteBuffer.wrap(out.toByteArray());
        }
        catch (IOException | RuntimeException e) {
            throw new IllegalStateException("tree could not be encoded as Avro JSON: " + e.getMessage(), e);
        }
    }

    @Override
    public Class<Object> treeType() {
        return Object.class;
    }
}
