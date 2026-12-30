/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import io.kroxylicious.kafka.common.InvalidRecordException;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.AbstractLegacyRecordBatch;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.DefaultRecord;
import io.kroxylicious.kafka.common.record.internal.DefaultRecordBatch;
import io.kroxylicious.kafka.common.record.internal.LegacyRecord;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.common.utils.BufferSupplier;
import io.kroxylicious.kafka.common.utils.ByteUtils;
import io.kroxylicious.kafka.common.utils.Utils;

import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * Decodes a batch's records under a hard allocation cap: every allocation proportional to record data is
 * preceded by a check against the remaining byte budget, so a decompression bomb fails with
 * {@link DecompressionLimitException} <em>before</em> the bytes that would exhaust the heap are materialized.
 *
 * <p>For v2 batches the record framing is decoded here directly: each record's declared size is read first,
 * checked against the remaining budget, and only then is a buffer allocated for it — no allocation larger
 * than the remaining budget ever happens, no matter what the (untrusted) batch claims. Header counts are
 * pre-scanned before materialization and charged against the budget (a tiny header costs ~2 bytes on the wire
 * but ~an order of magnitude more as objects), with a hard ceiling on headers per record; after decoding, the
 * pre-scan is cross-checked against the decoded header count. Legacy (magic &lt; V2) batches are handled by a
 * pre-flight pass that decompresses and counts the nested message set without materializing it, after which
 * decoding is capped as usual (header counts post-checked).</p>
 */
final class RecordStreamDecoder {

    private RecordStreamDecoder() {
        // utility class
    }

    /**
     * Decodes the batch's records, bounded by {@code limits}.
     * @param batch the batch to decode (in {@code RECORDS_OFFSET..end} order)
     * @param limits the decode-time caps
     * @param batchOrdinal the batch's ordinal within the partition iteration (for diagnostics)
     * @return the record views, in batch order
     * @throws DecompressionLimitException if the batch exceeds a limit during decode
     * @throws InvalidRecordException if the batch is malformed (framing error, premature EOF, trailing records)
     */
    static List<RecordView> decode(RecordBatch batch, DecodeLimits limits, int batchOrdinal) {
        if (batch instanceof DefaultRecordBatch v2) {
            return decodeV2(v2, limits, batchOrdinal);
        }
        preFlightLegacy(batch, limits, batchOrdinal);
        return decodeStreamingLegacy(batch, limits, batchOrdinal);
    }

    /**
     * Decodes a v2 batch record by record with a pre-checked budget: the declared size of each record is validated
     * before any buffer proportional to the record is allocated.
     */
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // a decode failure is rethrown after the finally block has run; the in-flight failure must survive a close failure
    private static List<RecordView> decodeV2(DefaultRecordBatch batch, DecodeLimits limits, int batchOrdinal) {
        long remaining = limits.maxDecompressedBytes();
        // v2 batches always know their record count; it was validated against the cap at view construction
        Integer declaredBox = batch.countOrNull();
        int numRecords = declaredBox != null ? declaredBox : 0;
        List<RecordView> views = new ArrayList<>(Math.min(numRecords, 1024));

        long baseOffset = batch.baseOffset();
        long baseTimestamp = batch.baseTimestamp();
        int baseSequence = batch.baseSequence();
        Long logAppendTime = batch.timestampType() == TimestampType.LOG_APPEND_TIME ? batch.maxTimestamp() : null;

        InputStream in = batch.recordInputStream(BufferSupplier.NO_CACHING);
        RuntimeException failure = null;
        try {
            int recordsRead = 0;
            while (recordsRead < numRecords) {
                final int sizeOfBodyInBytes;
                try {
                    sizeOfBodyInBytes = ByteUtils.readVarint(in);
                }
                catch (IllegalArgumentException | IOException e) {
                    // truncated stream before the declared record count was reached
                    throw new InvalidRecordException("Incorrect declared batch size, premature EOF reached", e);
                }
                if (sizeOfBodyInBytes < 0) {
                    throw new InvalidRecordException("Invalid record size: negative record length " + sizeOfBodyInBytes);
                }
                if (sizeOfBodyInBytes > remaining) {
                    // the allocation that would materialize this record is refused here, before it happens
                    throw new DecompressionLimitException("batch (base offset " + baseOffset + ", ordinal " + batchOrdinal
                            + ") declares a record of " + sizeOfBodyInBytes + " bytes, which exceeds the remaining"
                            + " decompressed-bytes limit of " + remaining + " (cap " + limits.maxDecompressedBytes() + ")");
                }
                // upstream's readFrom wants the frame to include the size varint; rebuild it from the known prefix
                int prefix = ByteUtils.sizeOfVarint(sizeOfBodyInBytes);
                ByteBuffer body = ByteBuffer.allocate(prefix + sizeOfBodyInBytes);
                ByteUtils.writeVarint(sizeOfBodyInBytes, body);
                final long bytesRead;
                try {
                    bytesRead = Utils.readFully(in, body);
                }
                catch (IOException e) {
                    throw new UncheckedIOException("while decompressing a record batch at base offset " + baseOffset, e);
                }
                if (bytesRead != sizeOfBodyInBytes) {
                    throw new InvalidRecordException("Invalid record size: expected " + sizeOfBodyInBytes
                            + " bytes in record payload, but the record payload reached EOF.");
                }
                body.flip();
                int numHeaders = scanHeaderCount(body, baseOffset, batchOrdinal);
                if (numHeaders > DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD) {
                    throw new DecompressionLimitException("record (base offset " + baseOffset + ", ordinal " + batchOrdinal
                            + ") declares " + numHeaders + " headers, exceeding the limit of "
                            + DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD + " headers per record");
                }
                remaining -= (long) numHeaders * DecodeLimits.HEADER_OBJECT_CHARGE_BYTES;
                if (remaining < 0) {
                    // the header object-graph overhead of this record exceeds the remaining budget — refuse before materializing
                    throw new DecompressionLimitException("record (base offset " + baseOffset + ", ordinal " + batchOrdinal
                            + ") declares " + numHeaders + " headers, whose object overhead exceeds the remaining"
                            + " decompressed-bytes limit (cap " + limits.maxDecompressedBytes() + ")");
                }
                Record record = DefaultRecord.readFrom(body, baseOffset, baseTimestamp, baseSequence, logAppendTime);
                if (record.headers().length != numHeaders) {
                    // the pre-scan desynced from the decoder — under-counting would silently erode the budget, so fail the batch
                    throw new InvalidRecordException("record (base offset " + baseOffset + ", ordinal " + batchOrdinal
                            + ") declares " + numHeaders + " headers but decodes as " + record.headers().length);
                }
                views.add(new RecordViewImpl(record));
                remaining -= sizeOfBodyInBytes;
                recordsRead++;
            }
            final int trailing;
            try {
                trailing = in.read();
            }
            catch (IOException e) {
                throw new UncheckedIOException("while decompressing a record batch at base offset " + baseOffset, e);
            }
            if (trailing != -1) {
                throw new InvalidRecordException("Incorrect declared batch size, records still remaining in file");
            }
            return views;
        }
        catch (RuntimeException e) {
            failure = e;
            throw e;
        }
        finally {
            try {
                in.close();
            }
            catch (IOException e) {
                if (failure == null) {
                    throw new UncheckedIOException("while closing the record stream of a record batch at base offset " + baseOffset, e);
                }
                // else: an exception is already in flight; it propagates unchanged
            }
        }
    }

    /**
     * Pre-flights a legacy (compressed) batch: decompresses the nested message set and counts the bytes without
     * materializing it. A legacy batch whose nested set exceeds the cap fails before any allocation proportional
     * to its contents takes place.
     */
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // a pre-flight failure is rethrown after the finally block has run; the in-flight failure must survive a close failure
    private static void preFlightLegacy(RecordBatch batch, DecodeLimits limits, int batchOrdinal) {
        if (!(batch instanceof AbstractLegacyRecordBatch legacy)) {
            return;
        }
        CompressionType type = legacy.compressionType();
        if (type == CompressionType.NONE) {
            // the records live in the batch's own buffer; nothing is decompressed
            return;
        }
        LegacyRecord outer = legacy.outerRecord();
        ByteBuffer wrapperValue = outer.value();
        if (wrapperValue == null) {
            return;
        }
        byte magic = outer.magic();
        InputStream in = Compression.of(type).build().wrapForInput(wrapperValue, magic, BufferSupplier.NO_CACHING);
        RuntimeException failure = null;
        try {
            byte[] scratch = new byte[8192];
            long total = 0;
            for (;;) {
                final int n;
                try {
                    n = in.read(scratch);
                }
                catch (IOException e) {
                    throw new UncheckedIOException("while decompressing a legacy record batch at base offset " + batch.baseOffset(), e);
                }
                if (n < 0) {
                    return;
                }
                total += n;
                if (total > limits.maxDecompressedBytes()) {
                    throw new DecompressionLimitException("legacy batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") decompresses to more than " + limits.maxDecompressedBytes() + " bytes");
                }
            }
        }
        catch (RuntimeException e) {
            failure = e;
            throw e;
        }
        finally {
            try {
                in.close();
            }
            catch (IOException e) {
                if (failure == null) {
                    throw new UncheckedIOException("while closing the record stream of a legacy record batch at base offset " + batch.baseOffset(), e);
                }
                // else: an exception is already in flight; it propagates unchanged
            }
        }
    }

    /**
     * Reads a v2 record body to find the header count, without allocating anything and without decoding
     * the headers themselves. The cost is a handful of varint reads and two buffer seeks — O(1) in the number of
     * headers. A body that cannot be scanned is malformed; the failure is raised as {@link InvalidRecordException},
     * matching what the decoder proper would have thrown.
     */
    private static int scanHeaderCount(ByteBuffer body, long baseOffset, int batchOrdinal) {
        ByteBuffer dup = body.duplicate();
        try {
            ByteUtils.readVarint(dup); // sizeOfBodyInBytes prefix; consumed before the record framing
            dup.get(); // attributes
            ByteUtils.readVarlong(dup); // timestamp delta
            ByteUtils.readVarint(dup); // offset delta
            skipBytes(dup, ByteUtils.readVarint(dup)); // key (-1 = absent)
            skipBytes(dup, ByteUtils.readVarint(dup)); // value (-1 = absent)
            int numHeaders = ByteUtils.readVarint(dup);
            if (numHeaders < 0) {
                throw new InvalidRecordException("Invalid record: negative header count " + numHeaders);
            }
            return numHeaders;
        }
        catch (InvalidRecordException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw new InvalidRecordException(
                    "malformed record body at base offset " + baseOffset + ", ordinal " + batchOrdinal + ": " + e, e);
        }
    }

    private static void skipBytes(ByteBuffer buffer, int length) {
        if (length == -1) {
            // -1 marks an absent key or value
            return;
        }
        if (length < -1) {
            throw new InvalidRecordException("Invalid record: negative key/value length " + length);
        }
        if (length > buffer.remaining()) {
            throw new InvalidRecordException(
                    "Invalid record: declared key/value length " + length + " exceeds the remaining " + buffer.remaining() + " bytes");
        }
        buffer.position(buffer.position() + length);
    }

    /**
     * Decodes via the streaming iterator, checking the running byte and record counters as records are read
     * (the pre-flight has already bounded the bytes; the record counter bounds the record count, which the
     * byte cap cannot).
     */
    private static List<RecordView> decodeStreamingLegacy(RecordBatch batch, DecodeLimits limits, int batchOrdinal) {
        List<RecordView> views = new ArrayList<>();
        long bytes = 0;
        int count = 0;
        // The streaming iterator parses one record at a time; the counters here cap both dimensions of the
        // batch. Legacy deep iterators honour the same caps.
        try (var iterator = batch.streamingIterator(BufferSupplier.NO_CACHING)) {
            while (iterator.hasNext()) {
                count++;
                if (count > limits.maxRecords()) {
                    throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") decodes more than " + limits.maxRecords() + " records");
                }
                Record record = iterator.next();
                int numHeaders = record.headers().length;
                if (numHeaders > DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD) {
                    throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") declares a record with " + numHeaders + " headers, exceeding the limit of "
                            + DecodeLimits.DEFAULT_MAX_HEADERS_PER_RECORD + " headers per record");
                }
                bytes += record.sizeInBytes() + (long) numHeaders * DecodeLimits.HEADER_OBJECT_CHARGE_BYTES;
                if (bytes > limits.maxDecompressedBytes()) {
                    throw new DecompressionLimitException("batch (base offset " + batch.baseOffset() + ", ordinal " + batchOrdinal
                            + ") decodes more than " + limits.maxDecompressedBytes() + " bytes of record data");
                }
                views.add(new RecordViewImpl(record));
            }
        }
        return views;
    }
}
