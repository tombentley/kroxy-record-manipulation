/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;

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
    /**
     * Creates a tree-carried payload that also carries the member's original bytes. Nothing is encoded at this
     * call; encoding happens at most once, when {@link Payload#bytes()} is first called — and for a payload
     * created through this method, no encoding ever happens for an unedited member: the original buffer is
     * served verbatim, framing included. Intended for the step that strips framing at the head of a pipeline:
     * the original bytes are by construction the bytes that must reappear on the wire when nothing edited them,
     * so retaining them keeps unedited records byte-identical and avoids a re-encode entirely.
     *
     * <p>The semantics of {@code codec} and {@code tree} are exactly those of {@link #write(PayloadCodec, Object)};
     * the additional argument is a buffer of the member's full bytes as they arrived (the framing included). The
     * buffer's remaining content is what is retained; it is not copied and must not be modified afterwards, it is
     * shared with the returned payload.</p>
     *
     * <p>The default implementation delegates to {@link #write(PayloadCodec, Object)} and drops the original
     * buffer — behaviour stays correct (the payload re-encodes on first {@link Payload#bytes()}), only the
     * retention is lost. Implementations that manage payloads for a pipeline should override this to retain the
     * buffer.</p>
     *
     * @param codec the codec that produced (and can re-encode) the tree (never null)
     * @param tree the tree (never null)
     * @param originalMember the member's full original bytes, framing included (never null)
     * @param <T> the tree type
     * @return the payload
     * @throws NullPointerException if {@code codec}, {@code tree} or {@code originalMember} is null
     */
    default <T> Payload writeFramed(PayloadCodec<T> codec, T tree, ByteBuffer originalMember) {
        Objects.requireNonNull(codec, "codec must not be null");
        Objects.requireNonNull(tree, "tree must not be null");
        Objects.requireNonNull(originalMember, "originalMember must not be null");
        return write(codec, tree);
    }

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
     * The record's headers, as accumulated as of this step — the same view {@code StepInput.resolved()} presents at
     * record scope: edits from steps before this one are visible, edits from steps after it are not. A
     * null-valued header appears with a null {@link HeaderView#value()}. The list and the views' buffers are
     * valid only until the enclosing record's processing completes.
     *
     * @return the accumulated headers (never null; empty out-of-band, in tests or through {@link #simple()})
     */
    default List<HeaderView> headers() {
        return List.of();
    }

    /**
     * Returns a minimal payload context: {@link #read} behaves as {@link Payload#as(PayloadCodec)} and
     * {@link #write} creates tree-carried payloads. No metrics, no other observation. Intended for tests and
     * for embedding the payload seam outside a managed pipeline. The record context accessors
     * ({@link #topic()}, {@link #partition()}, {@link #subject()}, {@link #headers()}) are absent here: they
     * return null / null / null / the empty list.
     * @return a stateless context
     */
    static PayloadContext simple() {
        return SimplePayloadContext.INSTANCE;
    }
}
