/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing;

import java.nio.ByteBuffer;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The header-carried variant of the Confluent-style envelope: the schema identity travels in a record header
 * (for Confluent, {@code __key_schema_id} / {@code __value_schema_id}); the member's bytes are exactly the
 * serialized payload — no in-band prefix of any kind, so reading and writing never touch them. This class is
 * wire-primitives only: it does not look at record headers itself (the caller — the deframing step — selects
 * the first occurrence of the configured header and hands over its bytes), it does not talk to a registry, and
 * it re-emits nothing for an out-of-band framing except the encoded identity itself.
 *
 * <p>The identity is a signed big-endian integer of {@link #INT32_BYTES} (4-byte, the width classic Confluent
 * clients write) or {@link #INT64_BYTES} (8-byte, the width Apicurio's native v3 header framing writes —
 * {@code apicurio.{key,value}.contentId} is served by the same width). Confluent Platform 8.1.1+ writes a
 * <em>16-byte schema GUID</em> in place of the numeric id ({@code __key_schema_id} / {@code __value_schema_id}
 * with a 1-byte version and 16 GUID bytes); that format is deliberately <em>not</em> served here — it resolves
 * through a different registry API and belongs to its own family module if and when it is committed.</p>
 *
 * <p>Ids are carried as {@code long} everywhere in the framing layer; a 4-byte id is sign-extended as the wire
 * carries it. Confluent ids are non-negative in practice, but no assumption is made here.</p>
 */
public final class HeaderFraming {

    /** Width of a 4-byte header id (Confluent-style). */
    public static final int INT32_BYTES = 4;

    /** Width of an 8-byte header id (Apicurio-native-style). */
    public static final int INT64_BYTES = 8;

    private HeaderFraming() {
    }

    /**
     * Reads the schema id from one header occurrence's value bytes.
     *
     * <p>{@code value} is the value of the <em>first</em> occurrence of the header (the caller documents and
     * applies first-wins); a {@code null} value (a null-valued header), a wrong length, or an empty name is a
     * permanent failure naming the header — never the header's bytes. There is no "not framed" outcome for a
     * present-but-malformed occurrence: the record is at fault.</p>
     *
     * @param value the header occurrence's value bytes, or null for a null-valued header
     * @param headerName the configured header name, used in failure messages (never null)
     * @param idBytes the identity width — {@link #INT32_BYTES} or {@link #INT64_BYTES}
     * @return the schema id as a long (sign-extended for 4-byte ids)
     * @throws PermanentTransformException if the value is null, or its length is not {@code idBytes}
     * @throws IllegalArgumentException if {@code idBytes} is not {@link #INT32_BYTES} or {@link #INT64_BYTES}
     * @throws NullPointerException if {@code headerName} is null
     */
    public static long read(@Nullable ByteBuffer value, String headerName, int idBytes) {
        Objects.requireNonNull(headerName, "headerName must not be null");
        checkWidth(idBytes);
        if (value == null) {
            throw new PermanentTransformException(
                    "header '" + headerName + "' is null-valued; expected " + idBytes + " bytes carrying a schema id");
        }
        ByteBuffer dup = value.duplicate();
        if (dup.remaining() != idBytes) {
            throw new PermanentTransformException(
                    "header '" + headerName + "' is " + dup.remaining() + " bytes; expected " + idBytes
                            + " bytes carrying a schema id");
        }
        return idBytes == INT32_BYTES ? dup.getInt() : dup.getLong();
    }

    /**
     * Encodes a schema id for (re-)emission in a header value. The result is a fresh heap buffer you may hand
     * to anything: a header edit, a test, a log line.
     *
     * @param schemaId the carried schema id (a long; sign-extended to whatever width — for a 4-byte id it must
     *                 fit in a signed 32-bit int)
     * @param idBytes the identity width — {@link #INT32_BYTES} or {@link #INT64_BYTES}
     * @return the header value bytes (never null)
     * @throws PermanentTransformException if {@code schemaId} does not fit in 4 bytes and {@code idBytes} is
     *                                     {@link #INT32_BYTES}
     * @throws IllegalArgumentException if {@code idBytes} is not {@link #INT32_BYTES} or {@link #INT64_BYTES}
     */
    public static byte[] encode(long schemaId, int idBytes) {
        checkWidth(idBytes);
        if (idBytes == INT32_BYTES && (schemaId < Integer.MIN_VALUE || schemaId > Integer.MAX_VALUE)) {
            throw new PermanentTransformException(
                    "schema id " + schemaId + " does not fit in 4 bytes; the framing carries a signed int32 id");
        }
        ByteBuffer out = ByteBuffer.allocate(idBytes);
        if (idBytes == INT32_BYTES) {
            out.putInt((int) schemaId);
        }
        else {
            out.putLong(schemaId);
        }
        return out.array();
    }

    /**
     * Validates a configured identity width. Used by configuration binding so a bad {@code idBytes} fails
     * startup, not a record.
     * @param idBytes the configured width
     * @throws IllegalArgumentException if it is not {@link #INT32_BYTES} or {@link #INT64_BYTES}
     */
    public static void checkWidth(int idBytes) {
        if (idBytes != INT32_BYTES && idBytes != INT64_BYTES) {
            throw new IllegalArgumentException(
                    "idBytes must be " + INT32_BYTES + " (4-byte, Confluent-style) or " + INT64_BYTES
                            + " (8-byte, Apicurio-native-style); was " + idBytes);
        }
    }
}
