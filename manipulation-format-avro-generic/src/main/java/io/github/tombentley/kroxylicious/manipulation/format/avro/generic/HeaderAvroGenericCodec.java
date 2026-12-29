/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import java.nio.ByteBuffer;
import java.util.Objects;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FramedCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;

/**
 * The header-framing sibling of {@link ConfluentAvroGenericCodec}: the identity travels in a record header as a
 * signed big-endian integer (4 bytes by default, 8 with {@code idBytes: 8}); the member's bytes are exactly the
 * Avro binary payload. The header itself is left alone by every payload-scope step — the record-scope bridge
 * rewrites it at the write-back when (and only when) the carried identity changed.
 *
 * <p>One instance per (schema id, header name, id width), tagged {@code (HeaderAvroGenericCodec.class, id)}.
 * Instances are schema-scoped and thread-safe; the class is never shaded or relocated (the class is the
 * identity).</p>
 */
public final class HeaderAvroGenericCodec implements PayloadCodec<Object>, FramedCodec, Framing {

    private final long schemaId;
    private final String headerName;
    private final int idBytes;
    private final AvroGenericCodec inner;
    private final CodecTag tag;

    /**
     * Creates the shell for one schema id and header configuration.
     * @param schemaId the schema id carried in the header
     * @param schema the writer schema (never null)
     * @param headerName the header carrying the identity (never null)
     * @param idBytes the identity width — {@link HeaderFraming#INT32_BYTES} or {@link HeaderFraming#INT64_BYTES}
     */
    public HeaderAvroGenericCodec(long schemaId, Schema schema, String headerName, int idBytes) {
        HeaderFraming.checkWidth(idBytes);
        this.schemaId = schemaId;
        this.headerName = Objects.requireNonNull(headerName, "headerName must not be null");
        this.idBytes = idBytes;
        this.inner = new AvroGenericCodec(Objects.requireNonNull(schema, "schema must not be null"));
        this.tag = new CodecTag(HeaderAvroGenericCodec.class, schemaId);
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public Object read(ByteBuffer bytes) {
        // out-of-band framing: the member's bytes are the Avro binary payload — there is nothing to strip
        return inner.read(bytes);
    }

    @Override
    public ByteBuffer write(Object tree) {
        return inner.write(tree);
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
        return "binary";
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
