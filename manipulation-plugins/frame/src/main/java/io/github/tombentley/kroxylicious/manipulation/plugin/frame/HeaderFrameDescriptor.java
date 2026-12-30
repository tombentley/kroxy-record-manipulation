/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.frame;

import io.github.tombentley.kroxylicious.manipulation.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;

/**
 * The out-of-band descriptor for a member whose schema identity travels in a record header —
 * minted by the resolving step for the {@code framing: header} family, attached to the produced
 * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload.SchemaTagged} payload.
 * It names the header, the identity width and the wire encoding (never a schema, never a parsed
 * artefact); the record-scope bridge consults it at the write-back to re-emit (or leave absent) the
 * header with the carried id, exactly as it does for the descriptors the header shells mint.
 *
 * <p>Instances are immutable and thread-safe. Not public — the resolving step mints it, consumers
 * only read it through {@link io.github.tombentley.kroxylicious.manipulation.core.payload.Payload#framing()}.</p>
 */
final class HeaderFrameDescriptor implements Framing {

    private final String headerName;
    private final int idBytes;
    private final String encoding;

    HeaderFrameDescriptor(String headerName, int idBytes, String encoding) {
        HeaderFraming.checkWidth(idBytes);
        this.headerName = java.util.Objects.requireNonNull(headerName, "headerName must not be null");
        this.encoding = java.util.Objects.requireNonNull(encoding, "encoding must not be null");
        this.idBytes = idBytes;
    }

    @Override
    public String family() {
        return FramingSupport.HEADER;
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
        return encoding;
    }

    @Override
    public byte[] encode(Object schemaId) {
        return HeaderFraming.encode(intId(schemaId), idBytes);
    }

    /**
     * Narrows the carried identity to the wire's signed int32 — the same narrowing the header
     * shells apply: a {@link Long}, a
     * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId} or a
     * {@link io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32}; anything else
     * — including a {@link io.github.tombentley.kroxylicious.manipulation.core.payload.FileSchemaId} —
     * is permanent, naming the offending type, never an opaque cast failure.
     */
    private static int intId(Object schemaId) {
        if (schemaId instanceof Long longId) {
            if (longId < Integer.MIN_VALUE || longId > Integer.MAX_VALUE) {
                throw new PermanentTransformException(
                        "schema id " + longId + " does not fit a signed 32-bit content id; the registry client "
                                + "resolves int ids");
            }
            return longId.intValue();
        }
        if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId contentId) {
            return contentId.value();
        }
        if (schemaId instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32 globalId) {
            return globalId.value();
        }
        String simple = schemaId == null ? "null" : schemaId.getClass().getSimpleName();
        throw new PermanentTransformException(
                "the header framing encodes a registry content id (a Long, a ContentId or a GlobalId32), not " + simple);
    }
}
