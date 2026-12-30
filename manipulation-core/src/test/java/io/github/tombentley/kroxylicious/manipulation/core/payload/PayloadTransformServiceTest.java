/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Client-perspective tests for {@link PayloadTransformService}: configuring, closing and ServiceLoader wiring.
 */
class PayloadTransformServiceTest {

    private static final PayloadInitializationContext NO_CONTEXT = new PayloadInitializationContext() {
        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new IllegalStateException("no plugins wired in this test");
        }

        @Override
        public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
            throw new IllegalStateException("no services wired in this test");
        }
    };

    @Test
    void configureReturnsATransformThatKeepsThePayload() {
        PayloadTransformService<String> service = new PayloadTransformService<String>() {
            @Override
            public PayloadTransform configure(String config, PayloadInitializationContext context) {
                assertThat(config).isEqualTo("cfg");
                assertThat(context).isSameAs(NO_CONTEXT);
                return (member, ctx) -> CompletableFuture.completedFuture(Result.value(member));
            }
        };

        PayloadTransform transform = service.configure("cfg", NO_CONTEXT);
        Payload member = Payload.ofBytes(ByteBuffer.wrap(new byte[]{ 1, 2, 3 }));
        Result<Payload> result = transform.apply(member, PayloadContext.simple()).toCompletableFuture().join();
        assertThat(result).isInstanceOf(Result.Value.class);
        assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void defaultCloseIsANoOp() {
        PayloadTransformService<String> service = (config, context) -> (member, context2) -> CompletableFuture
                .completedFuture(Result.value(member));
        PayloadTransform transform = service.configure("cfg", NO_CONTEXT);
        // must not throw
        service.close(transform);
    }

    @Test
    void closeCanBeOverridden() {
        boolean[] closed = { false };
        PayloadTransformService<String> service = new PayloadTransformService<String>() {
            @Override
            public PayloadTransform configure(String config, PayloadInitializationContext context) {
                return (member, ctx) -> CompletableFuture.completedFuture(Result.value(member));
            }

            @Override
            public void close(PayloadTransform created) {
                closed[0] = true;
            }
        };
        service.close(service.configure("cfg", NO_CONTEXT));
        assertThat(closed[0]).isTrue();
    }

    @Test
    void configureMayFailStartupWithAnUncheckedException() {
        PayloadTransformService<String> service = (config, context) -> {
            throw new IllegalStateException("bad config");
        };
        assertThatThrownBy(() -> service.configure("cfg", NO_CONTEXT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("bad config");
    }

    @Test
    void serviceLoaderDiscoversSteps() {
        Map<String, PayloadTransformService<?>> discovered = new HashMap<>();
        for (PayloadTransformService<?> service : ServiceLoader.load(PayloadTransformService.class)) {
            discovered.put(service.getClass().getSimpleName(), service);
        }
        assertThat(discovered).containsKey("TestKeepPayload");
    }
}
