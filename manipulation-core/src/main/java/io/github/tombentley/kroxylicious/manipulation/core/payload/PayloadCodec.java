/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;

/**
 * A symmetric serializer and deserializer for one payload format, plus a cheap identity tag. A codec is
 * created once — typically at the owning plugin's startup — and shared; implementations must be thread-safe.
 * Trees handed out by {@link #read} are not shared between threads (each pipeline invocation carries its own),
 * but the codec instance itself is.
 *
 * @param <T> the tree type this codec reads and writes
 */
public interface PayloadCodec<T> {

    /**
     * The identity of this codec and of the schema its payloads carry, if any. Called on every payload and at
     * every step; implementations that allocate the tag per call pay for it every time.
     * @return the tag (never null, and equal in every call)
     */
    CodecTag tag();

    /**
     * Parses the given payload bytes into a tree. The buffer's remaining bytes are the payload, its position is
     * 0, its limit is the payload's size, and it is read-only. The codec may read and re-index the buffer
     * freely; it must not modify its content. The buffer may be zero-remaining — an {@link Payload.Empty}
     * member is parsed as a zero-remaining buffer, and the codec may accept or reject it as it sees fit. An
     * absent member never reaches this method: reading a {@link Payload.Null} member with a codec throws
     * {@code IllegalStateException} from {@link Payload#as(PayloadCodec)} (and from
     * {@link PayloadContext#read(Payload, PayloadCodec)}) before the codec is invoked.
     * @param bytes the payload bytes (never null)
     * @return the parsed tree (never null)
     * @throws RuntimeException on input this codec does not accept; the exception type and message are for the
     *         codec to choose, and are expected to be legible to the Proxy User (e.g. "payload is not JSON"); the
     *         calling framework makes no promise about the type that surfaces
     */
    T read(ByteBuffer bytes);

    /**
     * Encodes the given tree. The returned buffer's remaining bytes are the encoded form, with position 0 and
     * limit equal to the payload's size. Each call returns a buffer independent of every other call — the
     * caller (the framework, which memoizes the result) keeps it for as long as the payload lives.
     * @param tree the tree to encode (never null)
     * @return the encoded payload buffer (never null)
     * @throws RuntimeException on a tree this codec cannot encode; as with {@link #read}, the type is not
     *         specified
     */
    ByteBuffer write(T tree);

    /**
     * The Java type of the trees this codec reads and writes.
     *
     * <p>Used to decide whether a tree already carried by a payload may be reused as-is rather than re-encoded
     * and re-parsed: the carried tree is reused iff the tags are equal (see {@link CodecTag}) and
     * {@code treeType().isInstance(carriedTree)} holds. A codec that reads and writes Jackson 2 trees and one
     * that reads and writes trees of the same simple name from another Jackson major version may report equal
     * tags, and this check is what keeps them apart.</p>
     *
     * @return the tree type (never null)
     */
    Class<T> treeType();
}
