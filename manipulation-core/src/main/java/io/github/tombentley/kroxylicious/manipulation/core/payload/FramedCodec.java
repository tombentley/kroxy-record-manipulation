/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

/**
 * Marks a codec that re-emits framing around the bytes it writes and knows how to describe it. Framing-aware
 * shells implement this in addition to {@link PayloadCodec}; the payload created through
 * {@link PayloadContext#write(PayloadCodec, Object)} (and through
 * {@link PayloadContext#writeFramed(PayloadCodec, Object, java.nio.ByteBuffer)}) then reports the codec's
 * {@link #framing()} through {@link Payload#framing()}, without any payload-level state being threaded
 * through the pipeline.
 *
 * <p>A codec that does not frame its output (a plain format codec) simply does not implement this type;
 * payloads carrying its trees report {@code framing() == null}.</p>
 */
public interface FramedCodec {

    /**
     * Describes the framing this codec writes around an encoded tree. The returned instance is fixed for the
     * codec's lifetime; implementations build it once, at creation.
     * @return the framing descriptor (never null)
     */
    Framing framing();
}
