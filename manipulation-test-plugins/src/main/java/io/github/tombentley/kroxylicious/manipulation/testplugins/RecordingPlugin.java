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

import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

/**
 * A step that records what it saw and changes nothing. Every invocation is journalled into the shared
 * {@link State} for the configured {@code id}: the record's offset, the batch ordinal, the shape of the pending
 * outcome and the resolved member sizes. The plugin is otherwise a pass-through: it passes an incoming
 * {@link StepFailure} through unchanged and returns an edit equivalent to {@code RecordEdit.keep()} otherwise.
 *
 * <p>The journal lives in a static registry keyed by the configured id, so a test may hold no reference to the
 * configured transform. Ids are expected to be unique per test; tests should {@link #clear(String)} in setup or
 * teardown.</p>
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
     * @param pending the shape of the pending outcome: {@code keep}, {@code edit}, {@code drop} or {@code failure}
     * @param resolvedKeySize the size of the resolved key, or -1 when there is none or the pending outcome is not a plain edit
     * @param resolvedValueSize the size of the resolved value, or -1 when there is none or the pending outcome is not a plain edit
     * @param resolvedHeaderCount the number of resolved headers, or -1 when the pending outcome is not a plain edit
     */
    public record Invocation(long offset, int batchOrdinal, String pending,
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

        private void journal(StageInput input) {
            int concurrent = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(concurrent, Math::max);
            try {
                StepOutcome pending = input.pending();
                String shape;
                long keySize = -1;
                long valueSize = -1;
                int headerCount = -1;
                if (pending instanceof StepFailure) {
                    shape = "failure";
                }
                else {
                    StepEdit edit = (StepEdit) pending;
                    if (edit.edit().isDrop()) {
                        shape = "drop";
                    }
                    else {
                        shape = edit.edit().isKeep() ? "keep" : "edit";
                        ResolvedRecord resolved = input.resolved();
                        keySize = resolved.key() == null ? -1 : resolved.key().remaining();
                        valueSize = resolved.value() == null ? -1 : resolved.value().remaining();
                        headerCount = resolved.headers().length;
                    }
                }
                invocations.add(new Invocation(input.original().offset(), input.batch().batchOrdinal(), shape,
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
    public RecordTransform configure(Config config, TransformInitializationContext context) {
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
        public CompletionStage<StepOutcome> transform(StageInput input) {
            if (input.pending() instanceof StepFailure failure) {
                state.journal(input);
                return CompletableFuture.completedFuture(failure);
            }
            state.journal(input);
            return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
        }
    }
}
