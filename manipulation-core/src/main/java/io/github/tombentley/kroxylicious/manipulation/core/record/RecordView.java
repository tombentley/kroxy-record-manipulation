/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.util.List;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * An immutable, read-only view of a single record. Key and value are returned as (read-only) {@link ByteBuffer}s
 * that, where possible, slice directly into the source buffer without copying.
 *
 * <p>The buffers are independent read-only views onto the batch's (possibly decompressed) record block: each
 * accessor call returns a fresh view positioned at 0, position and limit belong to the caller, and repositioning
 * one returned view never affects another. Content-modifying calls throw
 * {@link java.nio.ReadOnlyBufferException}. The views are valid only while the backing batch memory is alive,
 * and must not be retained or handed to another thread beyond the transform of the record. See the package
 * documentation ({@code io.github.tombentley.kroxylicious.manipulation.core.record}) for the buffer-view contract in
 * full.</p>
 */
public interface RecordView {

    /**
     * {@return the record's absolute offset in the log}
     */
    long offset();

    /**
     * {@return the record's timestamp}
     */
    long timestamp();

    /**
     * {@return the record's producer-assigned sequence number, or -1 if there is none}
     */
    int sequence();

    /**
     * {@return true if the record has a (non-null) key}
     */
    boolean hasKey();

    /**
     * {@return the record's key, or null if there is none}
     *
     * <p>A fresh, independent read-only view positioned at 0; position and limit belong to the caller. See the
     * package documentation for the buffer-view contract.</p>
     */
    @Nullable
    ByteBuffer key();

    /**
     * {@return true if the record has a (non-null) value}
     */
    boolean hasValue();

    /**
     * {@return the record's value, or null if there is none (a tombstone)}
     *
     * <p>A fresh, independent read-only view positioned at 0; position and limit belong to the caller. See the
     * package documentation for the buffer-view contract.</p>
     */
    @Nullable
    ByteBuffer value();

    /**
     * {@return the record's headers (never null; may be empty). The list is unmodifiable and shares memory with
     * the record block; valid only for the duration of the record's transform. Each element's
     * {@link HeaderView#value()} returns a fresh independent view per call}
     */
    List<HeaderView> headers();

    /**
     * {@return the record's full on-wire size in bytes (length varint + body), as it appears in the
     * decompressed record block}
     *
     * <p>For legacy (magic &lt; 2) records this does not describe the on-wire encoding reliably; do not use
     * it for slicing or size accounting of legacy batches.</p>
     */
    int sizeInBytes();
}
