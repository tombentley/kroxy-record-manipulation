/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A toy {@link PayloadCodec} for tests: the tree is the string with its characters reversed on the wire.
 * Bytes containing a null ({@code 0x00}) byte are rejected, which gives the tests an invalid-input case.
 * Counts its calls; not thread-safe — tests only.
 */
class ReverseStringCodec implements PayloadCodec<String> {

    private final CodecTag tag;
    int reads;
    int writes;

    ReverseStringCodec(@Nullable Object schemaKey) {
        // The third-party recipe: the codec's own class is the identity; subclasses tag as themselves.
        this.tag = new CodecTag(getClass(), schemaKey);
    }

    static ReverseStringCodec jsonLike() {
        return new ReverseStringCodec(null);
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public String read(ByteBuffer bytes) {
        reads++;
        byte[] b = new byte[bytes.remaining()];
        bytes.get(b);
        for (byte x : b) {
            if (x == 0) {
                throw new IllegalArgumentException("null byte is not a valid payload");
            }
        }
        return new StringBuilder(new String(b, StandardCharsets.UTF_8)).reverse().toString();
    }

    @Override
    public ByteBuffer write(String tree) {
        writes++;
        String reversed = new StringBuilder(tree).reverse().toString();
        return ByteBuffer.wrap(reversed.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Class<String> treeType() {
        return String.class;
    }
}
