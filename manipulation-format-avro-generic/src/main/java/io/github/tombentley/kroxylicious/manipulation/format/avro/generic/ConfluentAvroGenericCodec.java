/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import java.nio.ByteBuffer;
import java.util.Objects;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * The Confluent-framing shell around {@link AvroGenericCodec}: magic byte {@code 0x00}, a big-endian int32
 * schema id, then the Avro binary payload. One instance per schema id, tagged
 * {@code (ConfluentAvroGenericCodec.class, id)} — the tag is what makes every step behind a deframing step
 * reuse the carried datum instead of re-parsing.
 *
 * <p>Encoding wraps the binary payload in the envelope byte-for-byte as a Confluent serializer would; decoding
 * strips it. A buffer that does not carry the envelope fails permanently — this codec is only for members that
 * do. Instances are schema-scoped and thread-safe; the class is never shaded or relocated (the class is the
 * identity).</p>
 */
public final class ConfluentAvroGenericCodec implements PayloadCodec<Object>, FramedCodec, Framing {

    private final long schemaId;
    private final AvroGenericCodec inner;
    private final CodecTag tag;

    /**
     * Creates the shell for one schema id and schema.
     * @param schemaId the registry content id carried on the wire (a signed int32 on the wire, stored wide)
     * @param schema the writer schema (never null)
     */
    public ConfluentAvroGenericCodec(long schemaId, Schema schema) {
        this.schemaId = schemaId;
        this.inner = new AvroGenericCodec(Objects.requireNonNull(schema, "schema must not be null"));
        this.tag = new CodecTag(ConfluentAvroGenericCodec.class, schemaId);
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public Object read(ByteBuffer bytes) {
        ConfluentFraming.Frame frame = ConfluentFraming.require(bytes);
        return inner.read(frame.payload());
    }

    @Override
    public ByteBuffer write(Object tree) {
        return ConfluentFraming.write((int) schemaId, inner.write(tree));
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
        return "confluent";
    }

    @Override
    public int prefixLength() {
        return ConfluentFraming.HEADER_BYTES;
    }

    @Override
    public @edu.umd.cs.findbugs.annotations.Nullable String header() {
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
    public byte[] encode(Object schemaId) {
        return ConfluentFraming.encodeId(intId(schemaId));
    }

    private static int intId(Object schemaId) {
        if (schemaId instanceof Long longId) {
            return longId.intValue();
        }
        if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId contentId) {
            return contentId.value();
        }
        if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32 globalId) {
            return globalId.value();
        }
        throw new io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException(
                "the confluent framing encodes a registry content id (a Long, a ContentId or a GlobalId32), not " + schemaId);
    }
}
