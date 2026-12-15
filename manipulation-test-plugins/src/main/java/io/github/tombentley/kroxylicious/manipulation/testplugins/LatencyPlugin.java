/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

/**
 * A step whose returned stage is held open until {@link #release(String)} is called with the same configured id.
 * Used to prove bounded-window behaviour: while the stage is held, no later stage of the same record runs and
 * the engine's window slot for the record stays occupied.
 *
 * <p>An incoming {@link StepFailure} is passed through unchanged and does not arm the gate. Tests must
 * {@link #release(String)} every id they armed, and must bound every wait with a timeout; a gate that is never
 * released blocks the record's pipeline forever.</p>
 */
@Plugin(configType = LatencyPlugin.Config.class)
public final class LatencyPlugin implements RecordTransformService<LatencyPlugin.Config> {

    private static final ConcurrentHashMap<String, CompletableFuture<StepOutcome>> GATES = new ConcurrentHashMap<>();

    /**
     * Configuration for the plugin.
     * @param id the id of the gate the returned stage is armed on (never null nor empty)
     */
    public record Config(@JsonProperty(required = true) String id) {

        /**
         * Creates the configuration.
         * @param id the gate id (never null nor empty)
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
     * Releases the gate for the given id, completing the armed stage with an edit equivalent to
     * {@code RecordEdit.keep()}.
     * @param id the gate to release (never null)
     * @return true if a gate was armed under the id and has now been released; false if no gate was armed
     */
    public static boolean release(String id) {
        CompletableFuture<StepOutcome> gate = GATES.remove(id);
        return gate != null && gate.complete(new StepEdit(RecordEdit.keep()));
    }

    /**
     * True if the gate for the given id is currently armed (a transform is waiting on it).
     * @param id the gate to test (never null)
     * @return true if a gate is armed under the id
     */
    public static boolean isArmed(String id) {
        return GATES.containsKey(id);
    }

    /**
     * Creates the plugin.
     */
    public LatencyPlugin() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(Config config, TransformInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        String id = config.id();
        return input -> {
            if (input.pending() instanceof StepFailure failure) {
                // failures are not absorbed: pass them through unchanged, without arming the gate
                return CompletableFuture.completedFuture(failure);
            }
            CompletableFuture<StepOutcome> gate = new CompletableFuture<>();
            GATES.put(id, gate);
            return gate;
        };
    }
}
