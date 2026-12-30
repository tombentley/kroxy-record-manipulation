/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.internal.BufferViews;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A read-only view of one record header — the one header type used across the engine and both plugin
 * contracts.
 *
 * <p>The name is the header's name (Kafka's {@code key}; never null). A null value means the header carries no
 * payload — a null-valued header in the record. The value is an independent read-only view returned fresh by
 * each {@link #value()} call: position and limit belong to the caller, and repositioning one returned view never
 * affects another. The view shares memory with the record block where the header came off the wire: like every
 * buffer obtained from the record, it is valid only until the enclosing record's processing completes — do not
 * retain it, do not write through it, do not hand it to another thread. A header built for an edit wraps the editor's
 * bytes the same way instead of sharing wire memory; the validity and read-only rules are unchanged. See the
 * package documentation ({@code io.github.tombentley.kroxylicious.manipulation.core.record}) for the buffer-view
 * contract in full.</p>
 *
 * @param name the header's name (never null)
 * @param value the header's value bytes; wrapped as a canonical read-only view sharing content (null for a
 *         null-valued header)
 * @throws NullPointerException if {@code name} is null
 */
public record HeaderView(String name, @Nullable ByteBuffer value) {

    /**
     * Creates a header view. The value, if any, is wrapped as a canonical read-only view sharing content —
     * no bytes are copied; the caller's buffer's position and limit are irrelevant to the stored view.
     * @param name the header's name (never null)
     * @param value the header's value bytes (null for a null-valued header)
     * @throws NullPointerException if {@code name} is null
     */
    public HeaderView {
        Objects.requireNonNull(name, "name must not be null");
        value = BufferViews.canonicalOrNull(value);
    }

    /**
     * {@return a fresh, independent read-only view of the header's value bytes, or null for a null-valued
     * header}
     *
     * <p>Each call returns a new view positioned at 0; position and limit belong to the caller. The view shares
     * memory with the record block (or the editor's bytes) — it is valid only for the duration of the record's
     * transform; do not retain it, do not write through it, do not hand it to another thread. Repositioning the
     * returned view does not affect any other view of the same bytes, including the views returned by earlier or
     * later calls. Content-modifying calls throw {@link java.nio.ReadOnlyBufferException}.</p>
     */
    @Override
    public @Nullable ByteBuffer value() {
        return BufferViews.freshOrNull(value);
    }
}
