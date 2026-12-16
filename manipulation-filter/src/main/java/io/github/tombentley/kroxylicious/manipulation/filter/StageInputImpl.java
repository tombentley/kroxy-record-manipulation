/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.Objects;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The framework's {@link StageInput}: a per-step view of one record. A fresh instance is built for every step of
 * a record's pipeline, so the resolved view memoized here is always exactly the record as the pending steps left
 * it — rebuilt on each edit change, never stale by construction.
 */
final class StageInputImpl implements StageInput {

    private final BatchView batch;
    private final RecordView original;
    private final StepOutcome pending;
    private final String topic;
    private final int partition;
    private final Subject subject;
    private @Nullable ResolvedRecord resolved;

    StageInputImpl(BatchView batch, RecordView original, StepOutcome pending, String topic, int partition, Subject subject) {
        this.batch = batch;
        this.original = original;
        this.pending = pending;
        this.topic = Objects.requireNonNull(topic, "topic must not be null");
        this.partition = partition;
        this.subject = Objects.requireNonNull(subject, "subject must not be null");
    }

    @Override
    public String topic() {
        return topic;
    }

    @Override
    public int partition() {
        return partition;
    }

    @Override
    public Subject subject() {
        return subject;
    }

    @Override
    public BatchView batch() {
        return batch;
    }

    @Override
    public long offset() {
        return original.offset();
    }

    @Override
    public long timestamp() {
        return original.timestamp();
    }

    @Override
    public int sequence() {
        return original.sequence();
    }

    @Override
    public int sizeInBytes() {
        return original.sizeInBytes();
    }

    @Override
    public StepOutcome pending() {
        return pending;
    }

    @Override
    public ResolvedRecord resolved() {
        StepOutcome outcome = pending;
        if (!(outcome instanceof StepEdit edit)) {
            StepFailure failure = (StepFailure) outcome;
            throw new IllegalStateException(
                    "the pending outcome is a failure from step " + failure.stepIndex() + " ('" + failure.pluginName() + "') and has no resolved form");
        }
        if (edit.edit().isDrop()) {
            throw new IllegalStateException("the pending edit drops the record and has no resolved form");
        }
        ResolvedRecord view = resolved;
        if (view == null) {
            view = edit.edit().resolve(original);
            resolved = view;
        }
        return view;
    }
}
