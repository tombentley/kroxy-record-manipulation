/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The resolved form of a record after a {@link RecordEdit} has been applied: the key, value, headers and
 * timestamp to write. Usually obtained from {@link RecordEdit#resolve(RecordView)}; constructing it directly is
 * supported and wraps the components in the same way.
 *
 * <p>Key and value are read-only buffers sharing (without copying) the content of the slices produced by the
 * edit — valid only for the duration of the record's transform, and never to be retained beyond it. The content
 * may change underneath a retained view if another party writes through the original buffer, so retention is
 * unsafe even though the views are read-only. Content-modifying calls ({@code put} and friends, {@code compact})
 * throw {@link java.nio.ReadOnlyBufferException}; {@code position}, {@code limit}, {@code flip()}, {@code clear()}
 * and {@code rewind()} remain available and affect only this view, never the shared content.</p>
 *
 * <p>The header list and its elements cannot be mutated; they must be treated as read-only. Where the edit
 * did not change the headers it is the original record's header list.</p>
 *
 * <p>The timestamp is the original record's timestamp: per-record edits cannot change it. Batch-wide timestamp
 * transforms are {@link BatchEdit}'s axis and are applied when the batch is encoded, not when a record is
 * resolved.</p>
 *
 * @param key the resolved key, or null if there is none; wrapped as a read-only view sharing content
 * @param value the resolved value, or null if there is none; wrapped as a read-only view sharing content
 * @param headers the resolved headers (never null; not copied — treat as read-only)
 * @param timestamp the resolved timestamp; always the original record's timestamp
 */
@SuppressFBWarnings("EI_EXPOSE_REP") // deliberate zero-copy views, exactly like RecordView; see the class javadoc
public record ResolvedRecord(@Nullable ByteBuffer key, @Nullable ByteBuffer value, List<HeaderView> headers, long timestamp) {

    // Buffers are wrapped, not copied: asReadOnlyBuffer shares content and costs two small wrappers per record.

    /**
     * Creates a resolved record. The key and value, if any, are wrapped as read-only views sharing their
     * content — no bytes are copied. The headers array is stored by reference and is not copied; see the class
     * contract for the read-only rule.
     * @param key the resolved key, or null if there is none
     * @param value the resolved value, or null if there is none
     * @param headers the resolved headers (never null; not copied — treat as read-only)
     * @param timestamp the resolved timestamp
     * @throws NullPointerException if {@code headers} is null or contains a null element
     */
    @SuppressFBWarnings("EI_EXPOSE_REP2") // the components ARE the exposed views; retention is governed by the class contract
    public ResolvedRecord {
        Objects.requireNonNull(headers, "headers must not be null");
        for (HeaderView header : headers) {
            Objects.requireNonNull(header, "headers must not contain null elements");
        }
        if (key != null) {
            key = key.asReadOnlyBuffer();
        }
        if (value != null) {
            value = value.asReadOnlyBuffer();
        }
    }

    /**
     * {@return true if the resolved record has a (non-null) key}
     */
    public boolean hasKey() {
        return key != null;
    }

    /**
     * {@return true if the resolved record has a (non-null) value}
     */
    public boolean hasValue() {
        return value != null;
    }
}
