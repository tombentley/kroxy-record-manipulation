/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * The header-framing sibling of {@link ConfluentJsonCodec}: the identity travels in a record header as a signed
 * big-endian integer ({@code __value_schema_id} / {@code __key_schema_id} style — 4 bytes by default, 8 with
 * {@code idBytes: 8}); the member's bytes are exactly the UTF-8 JSON document. The header itself is left alone
 * by every payload-scope step — the record-scope bridge rewrites it at the write-back when (and only when) the
 * carried identity changed.
 *
 * <p>One instance per (schema id, header name, id width), tagged {@code (HeaderJsonCodec.class, id)}. Instances
 * are schema-scoped and thread-safe; the class is never shaded or relocated (the class is the identity).</p>
 */
public final class HeaderJsonCodec implements PayloadCodec<JsonNode>, FramedCodec, Framing {

    private final long schemaId;
    private final String headerName;
    private final int idBytes;
    private final JsonCodec inner;
    private final CodecTag tag;

    /**
     * Creates the shell for one schema id and header configuration.
     * @param schemaId the schema id carried in the header (a registry content id for Confluent-style framing)
     * @param headerName the header carrying the identity (never null)
     * @param idBytes the identity width — {@link HeaderFraming#INT32_BYTES} or {@link HeaderFraming#INT64_BYTES}
     */
    public HeaderJsonCodec(long schemaId, String headerName, int idBytes) {
        HeaderFraming.checkWidth(idBytes);
        this.schemaId = schemaId;
        this.headerName = Objects.requireNonNull(headerName, "headerName must not be null");
        this.idBytes = idBytes;
        this.inner = new JsonCodec();
        this.tag = new CodecTag(HeaderJsonCodec.class, schemaId);
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public JsonNode read(ByteBuffer bytes) {
        // out-of-band framing: the member's bytes are the document — there is nothing to strip
        return inner.read(bytes);
    }

    @Override
    public ByteBuffer write(JsonNode tree) {
        return inner.write(tree);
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
        return "header";
    }

    @Override
    public int prefixLength() {
        return 0;
    }

    @Override
    public String header() {
        return headerName;
    }

    @Override
    public int idBytes() {
        return idBytes;
    }

    @Override
    public String encoding() {
        return "strict";
    }

    @Override
    public byte[] encode(Object schemaId) {
        return HeaderFraming.encode(intId(schemaId), idBytes);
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
                "the header framing encodes a registry content id (a Long, a ContentId or a GlobalId32), not " + schemaId);
    }
}
