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
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The wire framing Confluent serializers write: one magic byte ({@code 0x00}), a big-endian signed 32-bit
 * schema id, then the serialized payload. This is wire-only — it never touches the network, a registry or a
 * cache; pairing an id with the schema behind it is the registry client's job.
 *
 * <p>Reading is deliberately forgiving about framing <em>absence</em> and strict about everything else:</p>
 * <ul>
 *   <li>a buffer shorter than {@link #HEADER_BYTES}, or one whose first byte is not {@link #MAGIC}, is
 *       simply <em>not framed</em> — {@link #read(ByteBuffer)} returns {@code null}, and
 *       {@link #require(ByteBuffer)} throws {@link PermanentTransformException}. Unframed input says
 *       nothing about the record's validity; the caller decides the policy (usually: the record is at fault —
 *       a permanent failure, never a registry failure);</li>
 *   <li>a framed buffer with a well-formed header is returned as a {@link Frame} with a slice view of the
 *       payload sharing memory with the source buffer. There is no "corrupt framing" outcome: whatever bytes
 *       follow the header are the payload, for the consumer (deserializer, validator) to accept or reject.</li>
 * </ul>
 *
 * <p>The schema id is a signed 32-bit int on the wire, matching Confluent's own id space; Confluent ids are
 * non-negative in practice, but no assumption is made here. Codecs that use the id as a tag key widen it to
 * {@code Long}; do not "fix" the type to {@code long}.</p>
 *
 * <p>Apicurio ccompat serves this exact format (its v3 default and its ccompat mapping both emit 4-byte
 * {@code CONFLUENT_PAYLOAD} framing), so ccompat registries need no extra framing — configuration only. The
 * Apicurio v2 8-byte format is a different, incompatible envelope and is deliberately not served here.</p>
 */
public final class ConfluentFraming {

    /** The magic byte every Confluent-framed payload starts with. */
    public static final byte MAGIC = 0x00;

    /** The number of bytes the framing occupies before the payload: one magic byte + a big-endian int32 id. */
    public static final int HEADER_BYTES = 5;

    private ConfluentFraming() {
    }

    /**
     * Extracts the schema id and a slice view of the payload. The returned slice shares memory with
     * {@code buffer}, positioned at index 0 with the header consumed; it must not be mutated by the caller.
     *
     * @param buffer the record member bytes
     * @return the id and payload view, or {@code null} when {@code buffer} does not carry the framing (too
     * short, or a different magic byte)
     * @throws NullPointerException if {@code buffer} is null
     */
    public static @Nullable Frame read(ByteBuffer buffer) {
        Objects.requireNonNull(buffer, "buffer must not be null");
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
     * Like {@link #read(ByteBuffer)} but throws instead of returning {@code null}. Use when unframed input
     * is a caller-visible failure rather than a routing decision.
     *
     * @param buffer the record member bytes
     * @return the id and payload view (never null)
     * @throws PermanentTransformException if {@code buffer} does not carry the framing — a record problem, not
     * a registry problem
     * @throws NullPointerException if {@code buffer} is null
     */
    public static Frame require(ByteBuffer buffer) {
        Frame frame = read(buffer);
        if (frame == null) {
            throw new PermanentTransformException(
                    "not in Confluent wire format (expected magic byte 0x00 and a 4-byte schema id)");
        }
        return frame;
    }

    /**
     * Like {@link #require(ByteBuffer)} but attributes the failure to a member, e.g. {@code "record value"}.
     *
     * @param buffer the record member bytes
     * @param what what is being read, used in the failure message, e.g. {@code "record value"} (never null)
     * @return the id and payload view (never null)
     * @throws PermanentTransformException if {@code buffer} does not carry the framing — a record problem, not
     * a registry problem
     * @throws NullPointerException if {@code buffer} or {@code what} is null
     */
    public static Frame require(ByteBuffer buffer, String what) {
        Objects.requireNonNull(what, "what must not be null");
        Frame frame = read(buffer);
        if (frame == null) {
            throw new PermanentTransformException(
                    what + " is not in Confluent wire format (expected magic byte 0x00 and a 4-byte schema id)");
        }
        return frame;
    }

    /**
     * Encodes the framing prefix alone: magic byte, big-endian int32 id. This is the bytes a re-framer writes
     * before a payload it is composing; it is also {@code write(schemaId, empty)} minus the payload.
     *
     * @param schemaId the registry schema id (a signed 32-bit int on the wire; written as-is)
     * @return the five framing bytes (never null)
     * @throws PermanentTransformException if {@code schemaId} does not fit in a signed 32-bit int
     */
    public static byte[] encodeId(long schemaId) {
        if (schemaId < Integer.MIN_VALUE || schemaId > Integer.MAX_VALUE) {
            throw new PermanentTransformException(
                    "schema id " + schemaId + " does not fit in 4 bytes; the Confluent framing carries a signed int32 id");
        }
        ByteBuffer out = ByteBuffer.allocate(HEADER_BYTES);
        out.put(MAGIC);
        out.putInt((int) schemaId);
        return out.array();
    }

    /**
     * Frames a payload: magic byte, big-endian int32 id, then the payload bytes verbatim. The result is a new
     * heap buffer containing exactly {@code HEADER_BYTES + payload.remaining()} bytes — byte-for-byte what a
     * Confluent serializer would have written.
     *
     * @param schemaId the registry schema id (a signed 32-bit int on the wire; written as-is)
     * @param payload the serialized payload to frame (never null)
     * @return a new buffer carrying the framing and the payload (never null)
     * @throws NullPointerException if {@code payload} is null
     */
    public static ByteBuffer write(int schemaId, ByteBuffer payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        ByteBuffer out = ByteBuffer.allocate(HEADER_BYTES + payload.remaining());
        out.put(MAGIC);
        out.putInt(schemaId);
        out.put(payload.duplicate());
        out.flip();
        return out;
    }

    /**
     * The parsed framing.
     *
     * @param schemaId the registry schema id carried by the record (a signed 32-bit int on the wire)
     * @param payload the serialized payload — a slice sharing memory with the source buffer, positioned at 0;
     * it must not be mutated by the caller (never null)
     */
    @SuppressFBWarnings("EI_EXPOSE_REP") // deliberate zero-copy slice, exactly like HeaderView; see the class contract
    public record Frame(int schemaId, ByteBuffer payload) {

        /**
         * Creates a frame.
         * @param schemaId the registry schema id carried by the record
         * @param payload the serialized payload (shared memory, positioned at 0); never null
         * @throws NullPointerException if {@code payload} is null
         */
        public Frame {
            Objects.requireNonNull(payload, "payload must not be null");
            payload = payload.slice();
        }

        @Override
        public String toString() {
            return "Frame[schemaId=" + schemaId + ", payload=ByteBuffer(remaining=" + payload.remaining() + ")]";
        }
    }
}
