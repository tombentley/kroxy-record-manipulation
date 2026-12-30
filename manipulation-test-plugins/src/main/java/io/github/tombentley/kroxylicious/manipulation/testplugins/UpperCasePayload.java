/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;

/**
 * A payload-scope step that uppercases ASCII letters and leaves every other byte unchanged. Used to prove that
 * the bridge applies a nested payload-scope plugin to the targeted record member. Takes no configuration.
 */
@Plugin(configType = UpperCasePayload.Config.class)
public final class UpperCasePayload implements PayloadTransformService<UpperCasePayload.Config> {

    /**
     * Configuration for the plugin; it takes none.
     */
    public record Config() {}

    /**
     * Creates the plugin.
     * <p>A null configuration is accepted and equivalent to the empty configuration; this plugin takes none,
     * so an absent {@code config:} mapping is all a caller needs to write.</p>
     */
    public UpperCasePayload() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        return UpperCasePayload::upperCase;
    }

    private static java.util.concurrent.CompletionStage<Result<Payload>> upperCase(Payload member, PayloadContext context) {
        if (member instanceof Payload.Null || member instanceof Payload.Empty) {
            // presence passthrough: a stage that does not opt in passes the case through unchanged
            return CompletableFuture.completedFuture(Result.value(member));
        }
        ByteBuffer bytes = member.bytes();
        byte[] out = new byte[bytes.remaining()];
        for (int i = 0; i < out.length; i++) {
            byte b = (byte) bytes.get();
            out[i] = b >= 'a' && b <= 'z' ? (byte) (b - 'a' + 'A') : b;
        }
        return CompletableFuture.completedFuture(Result.value(Payload.ofBytes(ByteBuffer.wrap(out))));
    }
}
