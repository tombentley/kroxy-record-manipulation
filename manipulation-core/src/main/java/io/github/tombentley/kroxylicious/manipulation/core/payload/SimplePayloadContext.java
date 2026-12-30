/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Stateless pass-through backing {@link PayloadContext#simple()}. The behaviour contract is what the javadoc
 * on {@link PayloadContext} promises; this implementation observes nothing.
 */
final class SimplePayloadContext implements PayloadContext {

    static final SimplePayloadContext INSTANCE = new SimplePayloadContext();

    private SimplePayloadContext() {
    }

    @Override
    public <T> T read(Payload payload, PayloadCodec<T> codec) {
        Objects.requireNonNull(payload, "payload must not be null");
        Objects.requireNonNull(codec, "codec must not be null");
        return payload.as(codec);
    }

    @Override
    public <T> Payload write(PayloadCodec<T> codec, T tree) {
        return Payload.Tree.of(codec, tree);
    }

    @Override
    public <T> Payload writeFramed(PayloadCodec<T> codec, T tree, ByteBuffer originalMember) {
        Objects.requireNonNull(originalMember, "originalMember must not be null");
        return Payload.Tree.of(codec, tree, originalMember, null, null, null);
    }
}
