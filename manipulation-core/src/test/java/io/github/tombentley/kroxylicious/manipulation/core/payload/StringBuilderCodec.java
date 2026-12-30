/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Companion to {@link ReverseStringCodec}: the same tag and the same wire format, but trees are
 * {@link StringBuilder}. Exercises the zero-marshalling rule's tree-type check — a carried String tree must
 * not be handed out by this codec without re-marshalling. The tag deliberately reports {@code ReverseStringCodec.class},
 * not this class, so the codec-class check passes and the tree-type check is what rejects the reuse.
 * Not thread-safe — tests only.
 */
final class StringBuilderCodec implements PayloadCodec<StringBuilder> {

    private final CodecTag tag = new CodecTag(ReverseStringCodec.class, null);
    int reads;
    int writes;

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public StringBuilder read(ByteBuffer bytes) {
        reads++;
        byte[] b = new byte[bytes.remaining()];
        bytes.get(b);
        return new StringBuilder(new StringBuilder(new String(b, StandardCharsets.UTF_8)).reverse());
    }

    @Override
    public ByteBuffer write(StringBuilder tree) {
        writes++;
        String reversed = new StringBuilder(tree).reverse().toString();
        return ByteBuffer.wrap(reversed.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Class<StringBuilder> treeType() {
        return StringBuilder.class;
    }
}
