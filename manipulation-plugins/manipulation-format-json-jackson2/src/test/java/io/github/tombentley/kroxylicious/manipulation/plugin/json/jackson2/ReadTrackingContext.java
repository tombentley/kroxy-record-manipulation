/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;

/**
 * A payload context that counts how often {@code read} re-used the carried tree versus re-parsed it. Used to
 * prove the no-change path performs zero marshalling. Not thread-safe; test use only.
 */
public final class ReadTrackingContext implements PayloadContext {

    private final PayloadContext delegate = PayloadContext.simple();
    private final Object carriedTree;

    /** Number of {@code read} calls that returned the carried tree as-is. */
    public int reused;

    /** Number of {@code read} calls that re-parsed from bytes. */
    public int parsed;

    public ReadTrackingContext(Object carriedTree) {
        this.carriedTree = carriedTree;
    }

    @Override
    public <T> T read(Payload payload, PayloadCodec<T> codec) {
        T tree = delegate.read(payload, codec);
        if (tree == carriedTree) {
            reused++;
        }
        else {
            parsed++;
        }
        return tree;
    }

    @Override
    public <T> Payload write(PayloadCodec<T> codec, T tree) {
        return delegate.write(codec, tree);
    }
}
