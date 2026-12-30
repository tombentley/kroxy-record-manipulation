/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.util.concurrent.CompletionStage;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Computes a {@link RecordEdit} for each
 * record, returning a {@link CompletionStage} so the edit may depend on an asynchronous
 * per-record lookup (for example a schema from a registry, or a key from a KMS).
 *
 * <p>Transforms are invoked synchronously by the bounded-window driver, once per record, in order — on the
 * thread that invokes {@code applyAsync} (the assembly executor, see {@link TransformOptions}). The returned
 * stage may be completed on any thread; completions are marshalled internally. Transforms must not block
 * waiting on unbounded work; a slow per-record operation belongs behind its own asynchronous stage, which is
 * what the {@link CompletionStage} return type is for. Returning a {@code null} stage, or completing the
 * stage with a {@code null} edit, fails the partition exceptionally.</p>
 *
 * <p>Transforms that resolve synchronously (for example from a warm cache, or a {@code keep()}) should return
 * an already-completed stage (via {@link java.util.concurrent.CompletableFuture#completedFuture}); the driver
 * runs those inline on the invoking thread, with no thread hop.</p>
 *
 * <p>The engine does not know the direction of the operation. A fetch-direction record may be
 * {@linkplain RecordEdit#drop() dropped}; rejecting produce-side drops and enforcing any per-direction policy
 * is the caller's responsibility, not the engine's.</p>
 */
@FunctionalInterface
public interface RecordEditor {

    /**
     * Computes the edit to apply to the given record.
     *
     * @param batch the batch the record belongs to
     * @param record the record to transform
     * @return a stage completing with the edit to apply (use {@link RecordEdit#keep()} for no change).
     *         Implementors must not return {@code null}; the driver fails the stage exceptionally if they do.
     */
    @Nullable
    CompletionStage<RecordEdit> transform(BatchView batch, RecordView record);
}
