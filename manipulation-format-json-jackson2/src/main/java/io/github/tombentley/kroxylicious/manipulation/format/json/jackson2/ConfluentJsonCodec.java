/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * The Confluent-framing shell around {@link JsonCodec}: magic byte {@code 0x00}, a big-endian int32 schema id,
 * then the UTF-8 JSON document. One instance per schema id, tagged {@code (ConfluentJsonCodec.class, id)} —
 * the tag is what makes every step behind a deframing step reuse the carried tree instead of re-parsing.
 *
 * <p>Encoding wraps the document in the envelope; decoding strips it. A buffer that does not carry the envelope
 * fails permanently — this codec is only for members that do. Instances are schema-scoped and thread-safe; the
 * class is never shaded or relocated (the class is the identity — see {@code CodecTag}).</p>
 */
public final class ConfluentJsonCodec implements PayloadCodec<JsonNode>, FramedCodec, Framing {

    private static final int ID_BYTES = ConfluentFraming.HEADER_BYTES - 1;

    private final long schemaId;
    private final JsonCodec inner;
    private final CodecTag tag;

    /**
     * Creates the shell for one schema id.
     * @param schemaId the registry content id carried on the wire (a signed int32 on the wire, stored wide)
     */
    public ConfluentJsonCodec(long schemaId) {
        this.schemaId = schemaId;
        this.inner = new JsonCodec();
        this.tag = new CodecTag(ConfluentJsonCodec.class, schemaId);
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public JsonNode read(ByteBuffer bytes) {
        ConfluentFraming.Frame frame = ConfluentFraming.require(bytes);
        return inner.read(frame.payload());
    }

    @Override
    public ByteBuffer write(JsonNode tree) {
        return ConfluentFraming.write((int) schemaId, inner.write(tree));
    }

    @Override
    public Class<JsonNode> treeType() {
        return JsonNode.class;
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
        return ID_BYTES;
    }

    @Override
    public String encoding() {
        return "strict";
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
