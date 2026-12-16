/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.config;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Proxy User-facing resource-control configuration for the manipulation filter: a hard, observable bound on the
 * memory attributable to record processing, enforced through the proxy's deferred-stage machinery (paused socket
 * reads), never by dropping records.
 *
 * <pre>{@code
 * resourceControl:
 *   inflightBudgetBytes: 128Mi            # optional, this is the default
 *   decompressedBatchLimitBytes: 64Mi     # optional, this is the default
 *   maxRecordsPerBatch: 10000             # optional, this is the default
 *   compressionRatio: 4.0                 # optional, this is the default
 *   outputToInputSizeRatio: 2.0           # optional, this is the default
 * }</pre>
 *
 * <p>Sizes are compact binary sizes ({@code 512Ki}, {@code 128Mi}, {@code 1Gi}, {@code 1Ti}, {@code 512B}) —
 * whole numbers, powers of 1024.</p>
 *
 * @param inflightBudgetBytes the process-wide budget, in bytes, for memory attributable to record processing; a
 *                            produce request or fetch response that matches a manipulation may only start being
 *                            processed once its estimated reservation fits in the budget — otherwise reading
 *                            from the client (or broker) pauses until capacity is released. Defaults to
 *                            {@link #DEFAULT_INFLIGHT_BUDGET_BYTES}
 * @param decompressedBatchLimitBytes the hard cap on the decompressed record bytes materialized from one batch;
 *                                    a batch that exceeds it fails the transform before the offending bytes are
 *                                    materialized. Defaults to {@link #DEFAULT_DECOMPRESSED_BATCH_LIMIT_BYTES}
 * @param maxRecordsPerBatch the hard cap on how many records a batch may declare or contain; a batch over the cap
 *                           fails the transform. Defaults to {@link #DEFAULT_MAX_RECORDS_PER_BATCH}
 * @param compressionRatio the reservation factor for compressed batches: a message reserves
 *                         {@code compressedSize × compressionRatio} per compressed batch. Snappy, LZ4 and ZSTD on
 *                         JSON-ish payloads typically expand 3–5×. Must be at least 1 (a smaller reading would
 *                         under-reserve). Defaults to {@link #DEFAULT_COMPRESSION_RATIO}
 * @param outputToInputSizeRatio the reservation factor applied to the decode-side estimate (after
 *                               {@code compressionRatio}): a message's reservation is
 *                               {@code saturating(Σ per-batch estimate) × outputToInputSizeRatio}, covering the
 *                               encoded output (recompression growth, framing copies). Note the factor multiplies
 *                               the decode-side estimate, not the raw wire bytes. Must be at least 1.
 *                               Defaults to {@link #DEFAULT_OUTPUT_TO_INPUT_SIZE_RATIO}
 */
public record ResourceControl(
                              @Nullable @JsonDeserialize(using = ByteSizes.Deserializer.class) Long inflightBudgetBytes,
                              @Nullable @JsonDeserialize(using = ByteSizes.Deserializer.class) Long decompressedBatchLimitBytes,
                              @Nullable Integer maxRecordsPerBatch,
                              @Nullable Double compressionRatio,
                              @Nullable Double outputToInputSizeRatio) {

    /** The default for {@code inflightBudgetBytes}: 128 MiB. */
    public static final long DEFAULT_INFLIGHT_BUDGET_BYTES = 128L * 1024 * 1024;
    /** The default for {@code decompressedBatchLimitBytes}: 64 MiB. */
    public static final long DEFAULT_DECOMPRESSED_BATCH_LIMIT_BYTES = 64L * 1024 * 1024;
    /** The default for {@code maxRecordsPerBatch}. */
    public static final int DEFAULT_MAX_RECORDS_PER_BATCH = 10_000;
    /** The default for {@code compressionRatio}. */
    public static final double DEFAULT_COMPRESSION_RATIO = 4.0;
    /** The default for {@code outputToInputSizeRatio}. */
    public static final double DEFAULT_OUTPUT_TO_INPUT_SIZE_RATIO = 2.0;

    /**
     * The defaults, resolved (all members non-null, equal to the documented defaults).
     */
    public static final ResourceControl DEFAULTS = new ResourceControl(null, null, null, null, null);

    /**
     * Applies the documented defaults and validates the values.
     * @throws IllegalArgumentException if a budget or limit is less than 1, or a ratio is less than 1
     *         (or not a finite number)
     */
    public ResourceControl {
        inflightBudgetBytes = inflightBudgetBytes != null ? inflightBudgetBytes : DEFAULT_INFLIGHT_BUDGET_BYTES;
        decompressedBatchLimitBytes = decompressedBatchLimitBytes != null ? decompressedBatchLimitBytes : DEFAULT_DECOMPRESSED_BATCH_LIMIT_BYTES;
        maxRecordsPerBatch = maxRecordsPerBatch != null ? maxRecordsPerBatch : DEFAULT_MAX_RECORDS_PER_BATCH;
        compressionRatio = compressionRatio != null ? compressionRatio : DEFAULT_COMPRESSION_RATIO;
        outputToInputSizeRatio = outputToInputSizeRatio != null ? outputToInputSizeRatio : DEFAULT_OUTPUT_TO_INPUT_SIZE_RATIO;

        if (inflightBudgetBytes < 1) {
            throw new IllegalArgumentException("resourceControl.inflightBudgetBytes must be at least 1 byte (was " + inflightBudgetBytes + ")");
        }
        if (decompressedBatchLimitBytes < 1) {
            throw new IllegalArgumentException("resourceControl.decompressedBatchLimitBytes must be at least 1 byte (was " + decompressedBatchLimitBytes + ")");
        }
        if (maxRecordsPerBatch < 1) {
            throw new IllegalArgumentException("resourceControl.maxRecordsPerBatch must be at least 1 (was " + maxRecordsPerBatch + ")");
        }
        // NaN fails every ordered comparison; the negation form rejects it along with values below 1
        if (!(compressionRatio >= 1.0) || Double.isInfinite(compressionRatio)) {
            throw new IllegalArgumentException("resourceControl.compressionRatio must be at least 1 and finite (was " + compressionRatio + ")");
        }
        if (!(outputToInputSizeRatio >= 1.0) || Double.isInfinite(outputToInputSizeRatio)) {
            throw new IllegalArgumentException("resourceControl.outputToInputSizeRatio must be at least 1 and finite (was " + outputToInputSizeRatio + ")");
        }
    }
}
