/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import io.kroxylicious.identity.Subject;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Client-perspective tests for {@link RecordTransformService}: configuring, closing and ServiceLoader wiring.
 */
class RecordTransformServiceTest {

    private static final TransformInitializationContext NO_CONTEXT = new TransformInitializationContext() {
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
    void configureReturnsATransformThatKeepsTheRecord() {
        RecordTransformService<String> service = new RecordTransformService<String>() {
            @Override
            public RecordTransform configure(String config, TransformInitializationContext context) {
                assertThat(config).isEqualTo("cfg");
                assertThat(context).isSameAs(NO_CONTEXT);
                return input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
            }
        };

        RecordTransform transform = service.configure("cfg", NO_CONTEXT);
        StepOutcome outcome = transform.transform(stubInput(new StepEdit(RecordEdit.keep()))).toCompletableFuture()
                .join();
        assertThat(outcome).isEqualTo(new StepEdit(RecordEdit.keep()));
    }

    @Test
    void defaultCloseIsANoOp() {
        RecordTransformService<String> service = (config, context) -> input -> CompletableFuture
                .completedFuture(new StepEdit(RecordEdit.keep()));
        RecordTransform transform = service.configure("cfg", NO_CONTEXT);
        // must not throw
        service.close(transform);
    }

    @Test
    void closeCanBeOverridden() {
        boolean[] closed = { false };
        RecordTransformService<String> service = new RecordTransformService<String>() {
            @Override
            public RecordTransform configure(String config, TransformInitializationContext context) {
                return input -> CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
            }

            @Override
            public void close(RecordTransform created) {
                closed[0] = true;
            }
        };
        service.close(service.configure("cfg", NO_CONTEXT));
        assertThat(closed[0]).isTrue();
    }

    @Test
    void configureIsAllowedToFailStartupFast() {
        RecordTransformService<String> service = new RecordTransformService<String>() {
            @Override
            public RecordTransform configure(String config, TransformInitializationContext context)
                    throws PluginConfigurationException {
                throw new PluginConfigurationException("bad config");
            }
        };
        assertThatThrownBy(() -> service.configure("cfg", NO_CONTEXT))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessage("bad config");
    }

    @Test
    void serviceLoaderDiscoversSteps() {
        Map<String, RecordTransformService<?>> discovered = new HashMap<>();
        for (RecordTransformService<?> service : ServiceLoader.load(RecordTransformService.class)) {
            discovered.put(service.getClass().getSimpleName(), service);
        }
        assertThat(discovered).containsKey("TestKeepStep");
    }

    private static StageInput stubInput(StepOutcome pending) {
        return new StageInput() {
            @Override
            public String topic() {
                return "test-topic";
            }

            @Override
            public int partition() {
                return 0;
            }

            @Override
            public Subject subject() {
                return Subject.anonymous();
            }

            @Override
            public BatchView batch() {
                throw new UnsupportedOperationException("not needed by this test");
            }

            @Override
            public long offset() {
                throw new UnsupportedOperationException("not needed by this test");
            }

            @Override
            public long timestamp() {
                throw new UnsupportedOperationException("not needed by this test");
            }

            @Override
            public int sequence() {
                throw new UnsupportedOperationException("not needed by this test");
            }

            @Override
            public int sizeInBytes() {
                throw new UnsupportedOperationException("not needed by this test");
            }

            @Override
            public StepOutcome pending() {
                return pending;
            }

            @Override
            public ResolvedRecord resolved() {
                throw new IllegalStateException("pending is this record's first outcome; nothing to resolve");
            }
        };
    }
}
