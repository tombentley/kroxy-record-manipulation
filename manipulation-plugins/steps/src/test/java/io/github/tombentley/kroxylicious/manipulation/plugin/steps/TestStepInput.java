/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.Objects;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.core.record.BatchView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;
import io.github.tombentley.kroxylicious.manipulation.core.record.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A minimal {@link StepInput} for the steps module's unit tests: the record as read from the wire, plus the
 * accumulated edits of the steps before this one, resolved on demand. The batch is always null — the tests
 * here never observe framing metadata.
 */
final class TestStepInput implements StepInput {

    private final RecordView original;
    private final RecordEdit accumulated;
    private final String topic;
    private final int partition;
    private final Subject subject;
    private @Nullable ResolvedRecord resolved;

    TestStepInput(RecordView original, RecordEdit accumulated, String topic, int partition, Subject subject) {
        this.original = Objects.requireNonNull(original, "original must not be null");
        this.accumulated = Objects.requireNonNull(accumulated, "accumulated must not be null");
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
        return null;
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
    public ResolvedRecord resolved() {
        if (accumulated.isDrop()) {
            throw new IllegalStateException("the accumulated edit drops the record and has no resolved form");
        }
        ResolvedRecord view = resolved;
        if (view == null) {
            view = accumulated.resolve(original);
            resolved = view;
        }
        return view;
    }
}
