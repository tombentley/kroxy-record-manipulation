/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

/**
 * Thrown when a batch exceeds a configured decode-time limit: the declared or observed record count exceeds
 * {@link TransformOptions#maxRecordsPerBatch()}, or the decompressed bytes of the records in a batch exceed
 * {@link TransformOptions#maxDecompressedBatchBytes()} while decoding.
 *
 * <p>This is a fail-closed condition: the transform that tripped the limit is aborted before the offending bytes
 * are materialized beyond the limit, and no partial output is produced.</p>
 */
public final class DecompressionLimitException extends RuntimeException {

    /**
     * Creates the exception.
     * @param message what limit was exceeded, and by which batch
     */
    public DecompressionLimitException(String message) {
        super(message);
    }

    /**
     * Creates the exception.
     * @param message what limit was exceeded, and by which batch
     * @param cause the underlying failure that surfaced while decoding the batch
     */
    public DecompressionLimitException(String message, Throwable cause) {
        super(message, cause);
    }
}
