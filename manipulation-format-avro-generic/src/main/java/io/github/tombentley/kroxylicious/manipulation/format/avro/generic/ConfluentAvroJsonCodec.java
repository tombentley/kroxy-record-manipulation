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
 * The Confluent-framing shell around {@link AvroJsonCodec}: magic byte {@code 0x00}, a big-endian int32 schema
 * id, then the Avro JSON document. One instance per schema id, tagged {@code (ConfluentAvroJsonCodec.class, id)}.
 *
 * <p>This encoding exists for deliberate re-framing of an Avro member from binary to Avro JSON (or the reverse);
 * a producer's wire format is binary in practice. Instances are schema-scoped and thread-safe; the class is
 * never shaded or relocated (the class is the identity).</p>
 */
public final class ConfluentAvroJsonCodec implements PayloadCodec<Object>, FramedCodec, Framing {

    private final long schemaId;
    private final AvroJsonCodec inner;
    private final CodecTag tag;

    /**
     * Creates the shell for one schema id and schema.
     * @param schemaId the registry content id carried on the wire (a signed int32 on the wire, stored wide)
     * @param schema the writer schema (never null)
     */
    public ConfluentAvroJsonCodec(long schemaId, Schema schema) {
        this.schemaId = schemaId;
        this.inner = new AvroJsonCodec(Objects.requireNonNull(schema, "schema must not be null"));
        this.tag = new CodecTag(ConfluentAvroJsonCodec.class, schemaId);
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
        return "json";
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
