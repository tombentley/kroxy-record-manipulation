/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;

/**
 * A step that records what it saw and changes nothing. {@code transform} is invoked only while no failure is
 * standing, so one invocation is journalled per record that reached this step: the record's offset, the batch
 * ordinal and the sizes of the resolved members. The journal lives in a static registry keyed by the configured
 * id, so a test may hold no reference to the configured transform. The plugin never absorbs a failure: while a
 * failure is standing this step is not invoked at all — the default {@code recover} leaves the failure standing.
 *
 * <p>Ids are expected to be unique per test; tests should {@link #clear(String)} in setup or teardown.</p>
 */
@Plugin(configType = RecordingPlugin.Config.class)
public final class RecordingPlugin implements RecordTransformService<RecordingPlugin.Config> {

    private static final ConcurrentHashMap<String, State> STATES = new ConcurrentHashMap<>();

    /**
     * Configuration for the plugin.
     * @param id the id under which invocations are journalled (never null nor empty)
     */
    public record Config(@JsonProperty(required = true) String id) {

        /**
         * Creates the configuration.
         * @param id the journal id (never null nor empty)
         * @throws NullPointerException if {@code id} is null
         * @throws IllegalArgumentException if {@code id} is empty
         */
        public Config {
            Objects.requireNonNull(id, "id must not be null");
            if (id.isEmpty()) {
                throw new IllegalArgumentException("id must not be empty");
            }
        }
    }

    /**
     * One recorded invocation.
     *
     * @param offset the record's offset
     * @param batchOrdinal the ordinal of the batch within the partition's batch iteration
     * @param resolvedKeySize the size of the resolved key, or -1 when there is none
     * @param resolvedValueSize the size of the resolved value, or -1 when there is none
     * @param resolvedHeaderCount the number of resolved headers
     */
    public record Invocation(long offset, int batchOrdinal,
                             long resolvedKeySize, long resolvedValueSize, int resolvedHeaderCount) {}

    /**
     * The journal of one configured instance. Thread-safe.
     */
    public static final class State {

        private final List<Invocation> invocations = new CopyOnWriteArrayList<>();
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicInteger maxInFlight = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        private State() {
        }

        /**
         * {@return the invocations journalled so far, in invocation order}
         */
        public List<Invocation> invocations() {
            return List.copyOf(invocations);
        }

        /**
         * {@return the maximum number of invocations observed concurrently, across all records}
         */
        public int maxConcurrent() {
            return maxInFlight.get();
        }

        /**
         * {@return the number of times {@code close} has been called on a transform created by this plugin}
         */
        public int closeCount() {
            return closed.get();
        }

        private void journal(StepInput input) {
            int concurrent = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(concurrent, Math::max);
            try {
                ResolvedRecord resolved = input.resolved();
                long keySize = resolved.key() == null ? -1 : resolved.key().remaining();
                long valueSize = resolved.value() == null ? -1 : resolved.value().remaining();
                int headerCount = resolved.headers().size();
                invocations.add(new Invocation(input.offset(), input.batch().batchOrdinal(),
                        keySize, valueSize, headerCount));
            }
            finally {
                inFlight.decrementAndGet();
            }
        }
    }

    /**
     * {@return the shared journal for the given id, creating it if necessary}
     * @param id the id configured on the plugin (never null)
     */
    public static State state(String id) {
        return STATES.computeIfAbsent(id, k -> new State());
    }

    /**
     * Removes the journal for the given id, if any. Intended for test teardown.
     * @param id the id to clear (never null)
     */
    public static void clear(String id) {
        STATES.remove(id);
    }

    /**
     * Creates the plugin.
     */
    public RecordingPlugin() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(Config config, RecordInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        State state = state(config.id());
        return new RecordingTransform(state);
    }

    @Override
    public void close(RecordTransform created) {
        if (created instanceof RecordingTransform recording) {
            recording.state.closed.incrementAndGet();
        }
    }

    private static final class RecordingTransform implements RecordTransform {

        private final State state;

        private RecordingTransform(State state) {
            this.state = state;
        }

        @Override
        public CompletionStage<StepOutcome> transform(StepInput input) {
            state.journal(input);
            return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
        }
    }
}
