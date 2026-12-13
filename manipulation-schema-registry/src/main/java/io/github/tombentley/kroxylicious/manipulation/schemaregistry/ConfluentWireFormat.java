/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.nio.ByteBuffer;

/**
 * The wire framing Confluent serializers write: one magic byte ({@code 0x00}), a big-endian signed
 * 32-bit schema id, then the serialized payload.
 */
final class ConfluentWireFormat {

    static final byte MAGIC = 0x00;
    static final int HEADER_BYTES = 5;

    private ConfluentWireFormat() {
    }

    /**
     * Extracts the schema id and a slice view of the payload. The returned slice shares memory with
     * {@code buffer}; it is positioned at index 0 with the header consumed.
     *
     * @param buffer the record member bytes
     * @return the id and payload view, or null when {@code buffer} does not carry the wire framing
     */
    static Frame read(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        if (dup.remaining() < HEADER_BYTES) {
            return null;
        }
        if (dup.get() != MAGIC) {
            return null;
        }
        int schemaId = dup.getInt();
        return new Frame(schemaId, dup.slice());
    }

    /**
     * The parsed framing.
     * @param schemaId the registry schema id carried by the record
     * @param payload the serialized payload (shares memory with the original buffer; positioned at 0)
     */
    record Frame(int schemaId, ByteBuffer payload) {}
}
