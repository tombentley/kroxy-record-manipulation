/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.internal.BufferViews;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The resolved form of a record after a {@link RecordEdit} has been applied: the key, value, headers and
 * timestamp to write. Usually obtained from {@link RecordEdit#resolve(RecordView)}; constructing it directly is
 * supported and wraps the components in the same way.
 *
 * <p>Key and value are independent read-only views returned fresh by each {@link #key()}/{@link #value()} call,
 * sharing (without copying) the content of the slices produced by the edit — valid only for the duration of the
 * record's transform, and never to be retained beyond it. Position and limit belong to the caller: repositioning
 * a returned view does not affect any other view of the same bytes, including the views returned by earlier or
 * later calls. The content may change underneath a retained view if another party writes through the original
 * buffer, so retention is unsafe even though the views are read-only. Content-modifying calls ({@code put} and
 * friends, {@code compact}) throw {@link java.nio.ReadOnlyBufferException}. See the package documentation
 * ({@code io.github.tombentley.kroxylicious.manipulation.core.record}) for the buffer-view contract in full.</p>
 *
 * <p>The header list and its elements cannot be mutated; they must be treated as read-only. Where the edit
 * did not change the headers it is the original record's header list. Each element's {@link HeaderView#value()}
 * returns a fresh independent view per call.</p>
 *
 * <p>The timestamp is the original record's timestamp: per-record edits cannot change it. Batch-wide timestamp
 * transforms are {@link BatchEdit}'s axis and are applied when the batch is encoded, not when a record is
 * resolved.</p>
 *
 * @param key the resolved key, or null if there is none; wrapped as a canonical read-only view sharing content
 * @param value the resolved value, or null if there is none; wrapped as a canonical read-only view sharing content
 * @param headers the resolved headers (never null; not copied — treat as read-only)
 * @param timestamp the resolved timestamp; always the original record's timestamp
 */
@SuppressFBWarnings("EI_EXPOSE_REP") // deliberate zero-copy sharing of the headers list; content is read-only by contract, like RecordView
public record ResolvedRecord(@Nullable ByteBuffer key, @Nullable ByteBuffer value, List<HeaderView> headers, long timestamp) {

    // Buffers are wrapped, not copied: wrapping and slicing share content and cost a couple of small wrappers per record.

    /**
     * Creates a resolved record. The key and value, if any, are wrapped as canonical read-only views sharing
     * their content — no bytes are copied; the caller's buffers' positions and limits are irrelevant to the
     * stored views. The headers array is stored by reference and is not copied; see the class contract for the
     * read-only rule.
     * @param key the resolved key, or null if there is none
     * @param value the resolved value, or null if there is none
     * @param headers the resolved headers (never null; not copied — treat as read-only)
     * @param timestamp the resolved timestamp
     * @throws NullPointerException if {@code headers} is null or contains a null element
     */
    @SuppressFBWarnings("EI_EXPOSE_REP2") // the headers list IS the exposed rep; retention is governed by the class contract
    public ResolvedRecord {
        Objects.requireNonNull(headers, "headers must not be null");
        for (HeaderView header : headers) {
            Objects.requireNonNull(header, "headers must not contain null elements");
        }
        key = BufferViews.canonicalOrNull(key);
        value = BufferViews.canonicalOrNull(value);
    }

    /**
     * {@return a fresh, independent read-only view of the resolved key, or null if there is none}
     *
     * <p>Position 0, limit = remaining; position and limit belong to the caller. The view shares content with
     * the edit's slices — it is valid only for the duration of the record's transform; do not retain it, do not
     * write through it, do not hand it to another thread.</p>
     */
    @Override
    public @Nullable ByteBuffer key() {
        return BufferViews.freshOrNull(key);
    }

    /**
     * {@return a fresh, independent read-only view of the resolved value, or null if there is none}
     *
     * <p>Position 0, limit = remaining; position and limit belong to the caller. The view shares content with
     * the edit's slices — it is valid only for the duration of the record's transform; do not retain it, do not
     * write through it, do not hand it to another thread.</p>
     */
    @Override
    public @Nullable ByteBuffer value() {
        return BufferViews.freshOrNull(value);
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
