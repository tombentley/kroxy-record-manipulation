/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.util.Objects;

/**
 * Stateless pass-through backing {@link PayloadContext#simple()}. The behaviour contract is what the javadoc
 * on {@link PayloadContext} promises; this implementation observes nothing. The record context accessors return
 * null / null / null / the empty list, and the header editing methods are the inherited throwing defaults:
 * {@link PayloadContext#appendHeader(String, byte[])} and
 * {@link PayloadContext#removeLastHeader(String)} throw {@code UnsupportedOperationException} — header editing
 * is only available inside a managed pipeline.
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
        return Payload.Present.tree(codec, tree);
    }
}
