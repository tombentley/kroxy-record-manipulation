/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.concurrent.CompletableFuture;

/**
 * A test step that keeps its argument payload, discovered via ServiceLoader in {@code PayloadTransformServiceTest}.
 */
public final class TestKeepPayload implements PayloadTransformService<String> {

    @Override
    public PayloadTransform configure(String config, PayloadInitializationContext context) {
        return (member, context2) -> CompletableFuture.completedFuture(Result.value(member));
    }
}
