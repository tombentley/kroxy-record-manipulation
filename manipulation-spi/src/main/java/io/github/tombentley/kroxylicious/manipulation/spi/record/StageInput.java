/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.record;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;

/**
 * Everything a step may know about one record as it is processed: the batch it belongs to, the metadata of the
 * record as read from the wire, the outcome of the steps configured before it — and where the record is and
 * on whose behalf it is being processed.
 *
 * <p>The buffers returned by {@link #resolved()}, the views themselves, and the headers
 * array are valid only for the duration of the step's invocation: they share memory with the record batch and
 * must not be retained, mutated or handed to another thread. Every buffer is an independent read-only view whose
 * position and limit belong to the caller: repositioning it does not affect any other view of the same bytes —
 * see the buffer-view contract in the {@linkplain io.github.tombentley.kroxylicious.manipulation.records}
 * package documentation.</p>
 */
public interface StageInput {

    /**
     * The topic of the partition this record belongs to. The name is already resolved: for produce and fetch
     * v13+ messages that referenced the topic by id, this is the mapped name, never null. In a managed pipeline
     * this value is always known; test doubles may return any fixed name.
     *
     * @return the topic name (never null)
     */
    String topic();

    /**
     * The 0-based index of the partition this record belongs to, within its topic, exactly as carried by the
     * message. In a managed pipeline this value is always known; test doubles may return any fixed index.
     *
     * @return the partition index
     */
    int partition();

    /**
     * The subject of the client on whose behalf this record is being processed. Which client this is depends on
     * the direction of the flow the step runs in: INTO_CLUSTER, the subject of the producer the proxy is
     * speaking for; OUT_OF_CLUSTER, the subject of the consumer. Anonymous clients see an anonymous subject
     * (empty principals), never null. In a managed pipeline this value is always known; test doubles may return
     * {@code Subject.anonymous()}.
     *
     * @return the client subject (never null)
     */
    Subject subject();

    /**
     * {@return the framing metadata of the batch this record belongs to (never null)}
     */
    BatchView batch();

    /**
     * The record's absolute offset in the log, exactly as carried by the message. Reporting it lets a step
     * correlate and attribute; a step cannot change it. In a managed pipeline this value is always known; test
     * doubles may return any fixed value.
     *
     * @return the offset
     */
    long offset();

    /**
     * The record's timestamp, exactly as carried by the message. Steps cannot change it; the resolved record
     * carries the same timestamp. In a managed pipeline this value is always known; test doubles may return
     * any fixed value.
     *
     * @return the timestamp
     */
    long timestamp();

    /**
     * The record's producer-assigned sequence number, or -1 when the batch carries none (mirroring
     * {@link RecordView#sequence()}). Steps cannot change it.
     *
     * @return the sequence number, or -1
     */
    int sequence();

    /**
     * The record's full on-wire size in bytes (length varint + body), as it appears in the message, unaffected
     * by any step. For legacy (magic &lt; 2) records this does not describe the on-wire encoding reliably; see
     * {@link RecordView#sizeInBytes()}.
     *
     * @return the on-wire size in bytes
     */
    int sizeInBytes();

    /**
     * The outcome of the steps configured before this one, accumulated: for the first step, a {@link StepEdit}
     * carrying an edit equivalent to {@code RecordEdit.keep()}. Never null. Check the concrete type before use;
     * unless this step absorbs failures, return this value unchanged when it is a {@link StepFailure}.
     *
     * @return the accumulated outcome of the steps before this one (never null)
     */
    StepOutcome pending();

    /**
     * The record with the pending outcome applied — the bytes a masking step would see after earlier steps ran,
     * identical to what is written to the wire if no later step changes anything.
     *
     * <p>Defined only when the pending outcome is a {@link StepEdit} carrying an edit that does not drop the
     * record; otherwise throws {@link IllegalStateException}. A step that cannot handle that case should test
     * the pending outcome first.</p>
     *
     * @return the resolved record (never null)
     * @throws IllegalStateException if the pending outcome is a {@link StepFailure} or an edit that drops the record
     */
    ResolvedRecord resolved();
}
