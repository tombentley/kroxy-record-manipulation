/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

/**
 * The decode-time caps applied while materializing record views. {@link #DEFAULTS} applies the shipped defaults
 * (64 MiB of decompressed record bytes per batch; 10,000 records per batch).
 */
record DecodeLimits(long maxDecompressedBytes, int maxRecords) {

    /** The default cap on decompressed record bytes per batch (64 MiB). */
    static final long DEFAULT_MAX_DECOMPRESSED_BYTES = 64L * 1024 * 1024;
    /** The default cap on records per batch. */
    static final int DEFAULT_MAX_RECORDS = 10_000;
    /**
     * The ceiling on headers per record, checked before the record is materialized. An empty header is ~2 bytes
     * on the wire but ~100+ bytes of objects in memory; this bound stops a small record pinning gigabytes.
     */
    static final int DEFAULT_MAX_HEADERS_PER_RECORD = 10_000;
    /**
     * The per-header charge against the decompressed-bytes budget, accounting for the object-graph overhead of a
     * decoded header (the {@code Header} array slot, the header object, its key string and value buffer) beyond
     * the bytes the header occupies on the wire.
     */
    static final long HEADER_OBJECT_CHARGE_BYTES = 128;
    /** The shipped defaults. */
    static final DecodeLimits DEFAULTS = new DecodeLimits(DEFAULT_MAX_DECOMPRESSED_BYTES, DEFAULT_MAX_RECORDS);

    DecodeLimits {
        if (maxDecompressedBytes < 1) {
            throw new IllegalArgumentException("maxDecompressedBytes must be at least 1, was " + maxDecompressedBytes);
        }
        if (maxRecords < 1) {
            throw new IllegalArgumentException("maxRecords must be at least 1, was " + maxRecords);
        }
    }
}
