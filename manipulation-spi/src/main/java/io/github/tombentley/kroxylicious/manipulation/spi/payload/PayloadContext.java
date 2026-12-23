/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.util.List;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The seam a payload-scope transform uses to decode a record member's payload and to re-encode one, handed to
 * every invocation of {@link PayloadTransform#apply}.
 *
 * <p>The implementation handed to a transform inside a managed pipeline may observe these calls — for example,
 * to count transcodes — and behaves exactly as specified here. {@link #simple()} provides the same behaviour
 * without observation, for tests and embeddings outside a pipeline.</p>
 *
 * <p>A managed pipeline also hands a transform the <em>record context</em> of the member it is working on —
 * {@link #topic()}, {@link #partition()}, {@link #subject()} and {@link #headers()}. Out-of-band (tests, or
 * through {@link #simple()}) those are absent: null, null, null and the empty list. Of these, only
 * {@link #subject()} references a type outside this contract: {@code io.kroxylicious.identity.Subject}, the
 * stable kroxylicious identity model, supplied by the proxy at run time.</p>
 */
public interface PayloadContext {

    /**
     * Reads the payload with the given codec. Behaves exactly as {@link Payload#as(PayloadCodec)}: the carried
     * tree is returned as-is iff the tags match and the tree type fits; otherwise the payload is re-encoded
     * with its carrying codec (at most one encode) and parsed with this one.
     *
     * <p>A {@link Payload.Empty} member is parsed as a zero-remaining buffer — the codec may accept or reject it
     * as it sees fit. A {@link Payload.Null} member throws {@code IllegalStateException} and the codec is not
     * invoked: a codec has nothing to chew on; case-split on {@code Payload.Null} first and pass the case
     * through.</p>
     *
     * <p>Reading takes ownership of the returned tree: {@code read} may return the very tree the payload carries.
     * A step that modifies the tree must return {@link #write(PayloadCodec, Object)} with the modified tree, and
     * the argument {@code payload} is then <em>spent</em> — it must not be returned, read again, or passed on.
     * Return {@code payload} only if the tree was not modified. To keep {@code payload} usable — try-or-keep,
     * branching, a fallback when an edit may throw — snapshot it first with
     * {@code Payload.ofBytes(payload.bytes())}, or edit a copy.</p>
     * @param payload the member's payload (never null)
     * @param codec the codec to read with (never null)
     * @param <T> the tree type
     * @return the tree, never null
     * @throws NullPointerException if {@code payload} or {@code codec} is null
     * @throws IllegalStateException if {@code payload} is a {@link Payload.Null} (the codec is not invoked)
     * @throws RuntimeException if the payload cannot be parsed with this codec; the exception type is unspecified
     */
    <T> T read(Payload payload, PayloadCodec<T> codec);

    /**
     * Creates a tree-carried payload. Nothing is encoded at this call; encoding happens at most once, when
     * {@link Payload#bytes()} is first called. The tree is not copied and is treated as owned by the returned
     * payload: do not retain a reference to it, and do not mutate it after this call returns, or the payload's
     * bytes and all later reads of it become undefined. Passing a modified tree obtained from
     * {@link #read(Payload, PayloadCodec)} here is the correct hand-back; doing so spends the input payload
     * the tree was read from — it must not be returned, read again, or passed on.
     * @param codec the codec that produced (and can re-encode) the tree (never null)
     * @param tree the tree (never null)
     * @param <T> the tree type
     * @return the payload
     * @throws NullPointerException if {@code codec} or {@code tree} is null
     */
    <T> Payload write(PayloadCodec<T> codec, T tree);

    /**
     * The topic of the partition the record being processed belongs to, or {@code null} when this context is
     * consulted out-of-band — in tests, or through {@link #simple()} — where there is no enclosing record.
     *
     * <p>Inside a managed pipeline the value is the name of the topic the partition belongs to (already resolved
     * for id-referenced topics); it is read-only and valid for the duration of the record's processing.</p>
     *
     * @return the topic name, or null out-of-band
     */
    @Nullable
    default String topic() {
        return null;
    }

    /**
     * The 0-based index of the partition the record being processed belongs to, or {@code null} when this
     * context is consulted out-of-band — in tests, or through {@link #simple()} — where there is no enclosing
     * record.
     *
     * <p>Inside a managed pipeline the value is the partition's index within the topic, exactly as carried by
     * the message. Boxed so that "absent out-of-band" is distinguishable from partition {@code 0}.</p>
     *
     * @return the partition index, or null out-of-band
     */
    @Nullable
    default Integer partition() {
        return null;
    }

    /**
     * The subject of the client on whose behalf the record is being processed, or {@code null} when this context
     * is consulted out-of-band — in tests, or through {@link #simple()} — where there is no enclosing record.
     *
     * <p>Which client this is depends on the direction of the flow the step runs in: INTO_CLUSTER, the subject of
     * the producer the proxy is speaking for; OUT_OF_CLUSTER, the subject of the consumer. Anonymous clients see
     * an anonymous subject (empty principals), never null. The value is read-only.</p>
     *
     * @return the client subject, or null out-of-band
     */
    @Nullable
    default Subject subject() {
        return null;
    }

    /**
     * Appends a header at the end of the record's header list, in call order: when this record's header list is
     * finally folded, this header is placed after every header already present and after anything appended
     * earlier by this invocation (and by earlier steps). A {@code null} value is legal and produces a
     * null-valued header — the same shape a null-valued occurrence represents on the wire. The value array is
     * copied at the call site; mutating it afterwards does not affect the recorded header.
     *
     * <p>Inside a managed pipeline the addition is applied to the member edit this invocation completes with:
     * the operations accumulated by this invocation are folded into the emission when — and only when — the
     * stage completes with {@code Result.Value}, and the header ops are bound to it as one edit. On
     * {@code Result.Problems}, on a thrown exception, and on {@code Result.Clear} the accumulated operations are
     * discarded, the same all-or-nothing rule the member's bytes follow. {@link #headers()} is <em>not</em>
     * updated by this call — it remains the as-of-this-step view; the op methods are the order-aware surface.
     * Operations are applied in call order, and {@link #removeLastHeader(String)} observes appends recorded
     * earlier in the same invocation.</p>
     *
     * <p>Out-of-band — tests, or through {@link #simple()} — this method throws
     * {@code UnsupportedOperationException} rather than silently dropping the addition. Implementations outside a
     * managed pipeline either accumulate the operations (and fail loudly otherwise) or reject them outright;
     * silently discarding a member's header additions is never acceptable.</p>
     *
     * @param key the header name (Kafka's "key"); must be non-null and non-empty
     * @param value the header value, or null for a null-valued header; copied at the call site
     * @throws IllegalArgumentException if {@code key} is null or empty
     * @throws UnsupportedOperationException if this context does not support editing the record's headers
     *         (always, out-of-band; only managed-pipeline contexts accumulate operations)
     */
    default void appendHeader(String key, @Nullable byte[] value) {
        requireKey(key);
        throw new UnsupportedOperationException(
                "this payload context does not support header editing (header editing is only available inside a managed pipeline)");
    }

    /**
     * Removes the <em>last</em> occurrence (by list order) of the given header name from the record's header
     * list, and reports whether there was one to remove. Returns {@code true} when an occurrence was removed,
     * {@code false} when none exists — a no-op, not a failure; what {@code false} means for a step's own rigour
     * is the step's decision, not the bridge's. The removed occurrence may have been appended earlier in this
     * same invocation (and by earlier steps): the operations are applied in call order, so an append followed by
     * a removal of the same name cancels out.
     *
     * <p>Inside a managed pipeline the removal is applied to the member edit this invocation completes with:
     * the operations accumulated by this invocation are folded into the emission when — and only when — the
     * stage completes with {@code Result.Value}, and the header ops are bound to it as one edit. On
     * {@code Result.Problems}, on a thrown exception, and on {@code Result.Clear} the accumulated operations are
     * discarded, the same all-or-nothing rule the member's bytes follow. {@link #headers()} is <em>not</em>
     * updated by this call — it remains the as-of-this-step view; the op methods are the order-aware surface.</p>
     *
     * <p>Out-of-band — tests, or through {@link #simple()} — this method throws
     * {@code UnsupportedOperationException} rather than silently dropping the removal. Implementations outside a
     * managed pipeline either accumulate the operations (and fail loudly otherwise) or reject them outright;
     * silently discarding a member's header operations is never acceptable.</p>
     *
     * @param key the header name (Kafka's "key"); must be non-null and non-empty
     * @return {@code true} when the last occurrence of {@code key} was removed, {@code false} when no occurrence exists
     * @throws IllegalArgumentException if {@code key} is null or empty
     * @throws UnsupportedOperationException if this context does not support editing the record's headers
     *         (always, out-of-band; only managed-pipeline contexts accumulate operations)
     */
    default boolean removeLastHeader(String key) {
        requireKey(key);
        throw new UnsupportedOperationException(
                "this payload context does not support header editing (header editing is only available inside a managed pipeline)");
    }

    /**
     * The record's headers, as accumulated as of this step — the same view {@code StepInput.resolved()} presents at
     * record scope: edits from steps before this one are visible, edits from steps after it are not. A
     * null-valued header appears with a null {@link HeaderView#value()}. The list and the views' buffers are
     * valid only until the enclosing record's processing completes.
     *
     * <p>This view is stable for the duration of this invocation: it is a snapshot taken as the step started,
     * and it is <em>not</em> updated by {@link #appendHeader(String, byte[])} or
     * {@link #removeLastHeader(String)}, those operations apply to the member edit this invocation completes
     * with, not to this view. The asymmetry is deliberate: {@code headers()} is the stable read surface; the op
     * methods are the order-aware surface.</p>
     *
     * @return the accumulated headers (never null; empty out-of-band, in tests or through {@link #simple()})
     */
    default List<HeaderView> headers() {
        return List.of();
    }

    private static void requireKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("header key must be non-null and non-empty");
        }
    }

    /**
     * Returns a minimal payload context: {@link #read} behaves as {@link Payload#as(PayloadCodec)} and
     * {@link #write} creates tree-carried payloads. No metrics, no other observation. Intended for tests and
     * for embedding the payload seam outside a managed pipeline. The record context accessors
     * ({@link #topic()}, {@link #partition()}, {@link #subject()}, {@link #headers()}) are absent here: they
     * return null / null / null / the empty list — and the header editing methods
     * ({@link #appendHeader(String, byte[])}, {@link #removeLastHeader(String)}) throw
     * {@code UnsupportedOperationException} rather than silently discarding a member's header operations.
     * @return a stateless context
     */
    static PayloadContext simple() {
        return SimplePayloadContext.INSTANCE;
    }
}
