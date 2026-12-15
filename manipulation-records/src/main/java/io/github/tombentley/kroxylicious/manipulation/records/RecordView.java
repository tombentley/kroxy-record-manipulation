/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.nio.ByteBuffer;
import java.util.List;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * An immutable, read-only view of a single record. Key and value are returned as (read-only) {@link ByteBuffer}s
 * that, where possible, slice directly into the source buffer without copying.
 *
 * <p>The buffers are views into the batch's (possibly decompressed) record block: they are valid only while
 * the backing batch memory is alive, and must not be mutated or retained beyond the transform of the record.</p>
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
     */
    @Nullable
    ByteBuffer key();

    /**
     * {@return true if the record has a (non-null) value}
     */
    boolean hasValue();

    /**
     * {@return the record's value, or null if there is none (a tombstone)}
     */
    @Nullable
    ByteBuffer value();

    /**
     * {@return the record's headers (never null; may be empty). The list and its elements are read-only views
     * sharing memory with the record block; valid only for the duration of the record's transform}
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
