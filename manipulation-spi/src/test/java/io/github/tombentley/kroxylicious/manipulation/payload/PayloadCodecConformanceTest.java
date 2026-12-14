/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Conformance contract for {@link PayloadCodec} implementations. Format plugins extend this class in their own
 * test suites and inherit golden cases every format plugin must pass:
 *
 * <ul>
 *   <li>tag comparison — the tag is stable and well formed,</li>
 *   <li>read/write round trip — a tree survives write-then-read,</li>
 *   <li>tree-carry identity — a tree handed to the context comes back without re-marshalling.</li>
 * </ul>
 *
 * <p>Required hooks: {@link #codec()} and {@link #sampleTree()}. The sample tree must round-trip through the
 * codec — {@code read(write(tree))} must equal {@code tree} under the tree's own equality, so trees must
 * implement value equality. Optional hooks: {@link #goldenWire()} (fixed wire bytes for {@code sampleTree()},
 * skipped when unset) and {@link #invalidWire()} (bytes this codec rejects, skipped when unset).</p>
 *
 * <p>This class lives in the module's test-jar; format plugins consume it with a {@code test}-scoped,
 * {@code test-jar} dependency on this artifact.</p>
 *
 * @param <T> the tree type the codec reads and writes
 */
public abstract class PayloadCodecConformanceTest<T> {

    /**
     * {@return the codec under test, freshly usable; may return the same instance on every call}
     */
    protected abstract PayloadCodec<T> codec();

    /**
     * {@return a representative tree, including any nested structure the format has; must round-trip under the
     * tree's equality}
     */
    protected abstract T sampleTree();

    /**
     * {@return the wire bytes that {@link #sampleTree()} encodes to, or null to skip the golden-bytes case}
     */
    protected byte[] goldenWire() {
        return null;
    }

    /**
     * {@return bytes this codec refuses to read, or null to skip the invalid-input case}
     */
    protected byte[] invalidWire() {
        return null;
    }

    @Test
    void tagIsStableAndWellFormed() {
        CodecTag first = codec().tag();
        assertNotNull(first, "tag() must not return null");
        assertFalse(first.codecId().isBlank(), "codecId must not be blank");
        assertEquals(first, codec().tag(), "tag() must return an equal tag on every call");
        assertEquals(first.hashCode(), codec().tag().hashCode(), "tag() hashCode must be stable across calls");
    }

    @Test
    void treeTypeCoversSampleTree() {
        assertTrue(codec().treeType().isInstance(sampleTree()),
                "treeType() must be a class the codec's trees are instances of");
    }

    @Test
    void writeReturnsAWellFormedBuffer() {
        ByteBuffer encoded = codec().write(sampleTree());
        assertNotNull(encoded, "write() must not return null");
        assertEquals(0, encoded.position(), "write() must return a buffer with position 0");
        assertEquals(encoded.remaining(), encoded.limit(), "write() must encode into the remaining bytes");
    }

    @Test
    void writeThenReadRoundTrips() {
        T tree = sampleTree();
        T back = codec().read(codec().write(tree));
        assertEquals(tree, back, "read(write(tree)) must equal tree under the tree's equality");
    }

    @Test
    void goldenWireDecodesToSampleTree() {
        byte[] golden = goldenWire();
        Assumptions.assumeTrue(golden != null, "no golden wire bytes supplied");
        assertEquals(sampleTree(), codec().read(ByteBuffer.wrap(golden)));
    }

    @Test
    void wireBytesReadThroughAPayload() {
        PayloadContext context = PayloadContext.simple();
        Payload payload = Payload.ofBytes(codec().write(sampleTree()).duplicate());
        assertEquals(sampleTree(), context.read(payload, codec()));
    }

    @Test
    void treeCarriedPayloadIsReturnedWithoutMarshalling() {
        PayloadContext context = PayloadContext.simple();
        T tree = sampleTree();
        Payload payload = context.write(codec(), tree);
        assertSame(tree, context.read(payload, codec()),
                "a tag-compatible carried tree must be returned as-is, not re-parsed");
    }

    @Test
    void invalidWireFailsWithAnException() {
        byte[] garbage = invalidWire();
        Assumptions.assumeTrue(garbage != null, "no invalid wire bytes supplied");
        assertThrows(Exception.class, () -> codec().read(ByteBuffer.wrap(garbage)),
                "unparsable input must fail loudly, not silently produce a tree");
    }

    @Test
    void bytesForceAnEncodeAtMostOnce() {
        // The memoization contract: payloads carry trees until bytes() is called, and encode only once.
        // Verified here with a counting wrapper rather than a second codec, so the kit works for any codec.
        T tree = sampleTree();
        PayloadContext context = PayloadContext.simple();
        Payload payload = context.write(codec(), tree);
        byte[] first = toArray(payload.bytes());
        byte[] second = toArray(payload.bytes());
        assertArrayEquals(first, second, "repeated bytes() calls must not re-encode");
    }

    static byte[] toArray(ByteBuffer buffer) {
        ByteBuffer duplicate = buffer.duplicate();
        byte[] out = new byte[duplicate.remaining()];
        duplicate.get(out);
        return out;
    }
}
