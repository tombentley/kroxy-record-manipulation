/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.payload;

/**
 * The seam a payload-scope transform uses to decode a record member's payload and to re-encode one, handed to
 * every invocation of {@link PayloadTransform#apply}.
 *
 * <p>The implementation handed to a transform inside a managed pipeline may observe these calls — for example,
 * to count transcodes — and behaves exactly as specified here. {@link #simple()} provides the same behaviour
 * without observation, for tests and embeddings outside a pipeline.</p>
 */
public interface PayloadContext {

    /**
     * Reads the payload with the given codec. Behaves exactly as {@link Payload#as(PayloadCodec)}: the carried
     * tree is returned as-is iff the tags match and the tree type fits; otherwise the payload is re-encoded
     * with its carrying codec (at most one encode) and parsed with this one.
     * @param payload the member's payload (never null)
     * @param codec the codec to read with (never null)
     * @param <T> the tree type
     * @return the tree, never null
     * @throws NullPointerException if {@code payload} or {@code codec} is null
     * @throws RuntimeException if the payload cannot be parsed with this codec; the exception type is unspecified
     */
    <T> T read(Payload payload, PayloadCodec<T> codec);

    /**
     * Creates a tree-carried payload. Nothing is encoded at this call; encoding happens at most once, when
     * {@link Payload#bytes()} is first called. The tree is not copied and is treated as owned by the returned
     * payload: do not retain a reference to it, and do not mutate it after this call returns, or the payload's
     * bytes and all later reads of it become undefined.
     * @param codec the codec that produced (and can re-encode) the tree (never null)
     * @param tree the tree (never null)
     * @param <T> the tree type
     * @return the payload
     * @throws NullPointerException if {@code codec} or {@code tree} is null
     */
    <T> Payload write(PayloadCodec<T> codec, T tree);

    /**
     * Returns a minimal payload context: {@link #read} behaves as {@link Payload#as(PayloadCodec)} and
     * {@link #write} creates tree-carried payloads. No metrics, no other observation. Intended for tests and
     * for embedding the payload seam outside a managed pipeline.
     * @return a stateless context
     */
    static PayloadContext simple() {
        return SimplePayloadContext.INSTANCE;
    }
}
