/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.nio.ByteBuffer;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

import io.github.tombentley.kroxylicious.manipulation.core.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;

/**
 * The framing-free Avro binary codec: datum ↔ Avro binary, no envelope of any kind, tagged
 * {@code (AvroGenericCodec.class, null)}. It is the inner encoding the framing shells
 * ({@link ConfluentAvroGenericCodec}, {@link HeaderAvroGenericCodec}) wrap; it is also usable directly for
 * unframed Avro payloads.
 *
 * <p>Trees are whatever {@code GenericDatumReader} produces — {@code GenericRecord} for record schemas, but
 * top-level primitive, enum, fixed, array or map schemas produce their own datum types, so
 * {@link #treeType()} is {@code Object.class}. Instances are schema-scoped and thread-safe; reader and writer
 * are created per call (they are single-use state), which keeps concurrent encodes from different threads
 * safe. The class is never shaded or relocated.</p>
 */
public final class AvroGenericCodec implements PayloadCodec<Object> {

    private static final CodecTag TAG = new CodecTag(AvroGenericCodec.class, null);

    private final Schema schema;

    /**
     * Creates the codec for one schema.
     * @param schema the writer schema (never null; effectively immutable once parsed)
     */
    public AvroGenericCodec(Schema schema) {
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
        try {
            return new GenericDatumReader<>(schema).read(null, DecoderFactory.get().binaryDecoder(remaining, null));
        }
        catch (java.io.IOException e) {
            throw new IllegalArgumentException("payload is not Avro for the schema: " + e.getMessage(), e);
        }
    }

    @Override
    public ByteBuffer write(Object tree) {
        try {
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<>(schema).write(tree, encoder);
            encoder.flush();
            return ByteBuffer.wrap(out.toByteArray());
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException("tree could not be encoded as Avro: " + e.getMessage(), e);
        }
    }

    @Override
    public Class<Object> treeType() {
        return Object.class;
    }
}
