/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.nio.ByteBuffer;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * One record member's payload flowing through a payload-scope transform. A payload is one of three cases,
 * distinguished by <em>presence</em> and disjoint by construction:
 *
 * <ul>
 *   <li>{@link Null} — the member is absent: a tombstone, a keyless record, a null-valued header occurrence.
 *   Carries no data; {@link #bytes()} and {@link #as(PayloadCodec)} on it throw {@code IllegalStateException}.</li>
 *   <li>{@link Empty} — the member exists but carries no bytes. Distinct from {@code Null} (a tombstone is not a
 *   zero-byte value) and from {@link Present} (which carries at least one byte).</li>
 *   <li>{@link Present} — the usual case: non-empty content. Either read-only bytes sharing memory with their
 *   source, or a parsed tree tagged with the codec that produced it. A payload is a handle, not a copy — the
 *   bytes it wraps share memory with the record block, and a carried tree is the very object the producing
 *   stage wrote.</li>
 * </ul>
 *
 * <p>The split mirrors the record members: a header occurrence with a null value is {@code Null}; a zero-byte
 * occurrence is {@code Empty}. Validity is deliberately not a case here — it stays in {@link Result}.</p>
 *
 * <p>Payloads are identity-compared ({@code ==}) only. A transform whose result is reference-identical to its
 * argument is signalling "no change"; equality of content is deliberately not defined.</p>
 *
 * <p>Payload <em>content</em> is not immutable, and trees have one owner at a time: a tree read from this
 * payload may be the very tree this payload carries, and modifying it spends the payload. Reading takes
 * ownership of the tree; a modified tree must be handed back with {@code context.write(codec, tree)}, after
 * which this payload must not be returned, read again, or passed on; an unmodified one may be. Those rules are
 * stated with the read/write contract in {@link PayloadContext}. A stage that wants a stable, reusable input
 * must snapshot it first ({@code Payload.ofBytes(bytes())}), or edit a copy.</p>
 *
 * <p>Nothing a payload hands out — buffers from {@link #bytes()}, trees from {@link #as(PayloadCodec)} — may
 * be retained past the point where the record's processing completes, or handed to another thread. For
 * payloads created from wire bytes, buffers from {@link #bytes()} share memory with the source record
 * block.</p>
 */
public sealed interface Payload permits Payload.Null, Payload.Empty, Payload.Present {

    /**
     * The absent case — a tombstone, a keyless record, a null-valued header occurrence. Carries no data.
     * Singleton: {@link Null#INSTANCE}. {@link #bytes()} and {@link #as(PayloadCodec)} throw
     * {@code IllegalStateException} — a codec has nothing to chew on; case-split on {@code Payload.Null} first
     * and pass the case through.
     */
    final class Null implements Payload {

        /**
         * The singleton absent payload.
         */
        public static final Null INSTANCE = new Null();

        private Null() {
        }

        @Override
        public ByteBuffer bytes() {
            throw new IllegalStateException(
                    "an absent member carries no bytes; case-split on Payload.Null first, or return it unchanged");
        }

        @Override
        public <T> T as(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec must not be null");
            throw new IllegalStateException(
                    "an absent member carries nothing to read with codec " + codec.getClass().getSimpleName()
                            + "; case-split on Payload.Null first, or return it unchanged");
        }

        @Override
        public String toString() {
            return "Payload.Null";
        }
    }

    /**
     * The zero-byte case — a member that exists but carries no bytes. Distinct from {@link Null} (a tombstone is
     * not a zero-byte member) and from {@link Present} (which carries at least one byte). Singleton:
     * {@link Empty#INSTANCE}. {@link #bytes()} hands out a fresh zero-remaining read-only buffer; {@link #as(PayloadCodec)}
     * parses that zero-remaining buffer with the codec, which is then free to accept or reject it.
     */
    final class Empty implements Payload {

        /**
         * The singleton zero-byte payload.
         */
        public static final Empty INSTANCE = new Empty();

        private Empty() {
        }

        @Override
        public ByteBuffer bytes() {
            return ByteBuffer.allocate(0).asReadOnlyBuffer();
        }

        @Override
        public <T> T as(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec must not be null");
            return codec.read(bytes());
        }

        @Override
        public String toString() {
            return "Payload.Empty";
        }
    }

    /**
     * The usual case — a member with non-empty content. Either bytes (read-only views sharing memory with their
     * source, never copied) or, inside a managed pipeline, a parsed tree tagged with the codec that produced it
     * (encoded at most once, on first {@link #bytes()} call). A zero-remaining buffer is rejected: cases are
     * disjoint by construction. Trees handed out by this class's read path are not shared between threads.
     */
    final class Present implements Payload {

        private sealed interface Backing permits BytesBacking, TreeBacking {
        }

        /** Read-only, position 0, limit == size; shares content, never copied. */
        private record BytesBacking(ByteBuffer content) implements Backing {}

        /** Tree-carried: encoded memoized on first {@link #bytes()} call. */
        private static final class TreeBacking implements Backing {
            private final PayloadCodec<Object> writer;
            private final CodecTag tag;
            private final Object tree;
            @Nullable
            private ByteBuffer encoded; // null until first bytes() call; position 0, limit == size, read-only

            private TreeBacking(PayloadCodec<Object> writer, CodecTag tag, Object tree) {
                this.writer = writer;
                this.tag = tag;
                this.tree = tree;
            }
        }

        private final Backing backing;

        Present(Backing backing) {
            this.backing = backing;
        }

        /**
         * Creates a tree-carried payload. Package-private: tree payloads are created by
         * {@link PayloadContext#write(PayloadCodec, Object)}, which is the surface a plugin uses.
         */
        @SuppressWarnings("unchecked")
        static <T> Present tree(PayloadCodec<T> codec, T tree) {
            Objects.requireNonNull(codec, "codec must not be null");
            Objects.requireNonNull(tree, "tree must not be null");
            // The tag is snapshotted now; a codec returning a different tag per call would otherwise tag the
            // payload with whatever it felt like at encode time.
            CodecTag tag = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
            PayloadCodec<Object> raw = (PayloadCodec<Object>) codec;
            return new Present(new TreeBacking(raw, tag, tree));
        }

        /**
         * Creates a bytes-backed payload. The buffer's remaining content — from its current position — is the
         * payload; the bytes are not copied and must not be modified afterwards. At least one byte is required;
         * a zero-remaining buffer is rejected (that case is {@link Empty}).
         * @param bytes the payload bytes (never null)
         * @throws IllegalArgumentException if {@code bytes} has no remaining content
         */
        Present(ByteBuffer bytes) {
            Objects.requireNonNull(bytes, "bytes must not be null");
            ByteBuffer content = bytes.slice().asReadOnlyBuffer();
            if (content.remaining() == 0) {
                throw new IllegalArgumentException("a Present payload carries at least one byte; a zero-remaining buffer is an Empty payload");
            }
            this.backing = new BytesBacking(content);
        }

        @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null; fail with a legible message, not an NPE deep in this method
        @Override
        public ByteBuffer bytes() {
            if (backing instanceof BytesBacking bytesBacking) {
                return bytesBacking.content().duplicate();
            }
            TreeBacking treeBacking = (TreeBacking) backing;
            ByteBuffer memo = treeBacking.encoded;
            if (memo == null) {
                ByteBuffer out = treeBacking.writer.write(treeBacking.tree);
                if (out == null) {
                    throw new IllegalStateException(
                            "codec " + treeBacking.tag.codec().getName() + " returned null from write()");
                }
                // slice() normalizes position to 0 and limit to size regardless of what the codec left behind.
                memo = out.slice().asReadOnlyBuffer();
                treeBacking.encoded = memo;
            }
            return memo.duplicate();
        }

        @Override
        public <T> T as(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec must not be null");
            if (backing instanceof TreeBacking treeBacking) {
                CodecTag target = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
                if (treeBacking.tag.codec() == target.codec()
                        && Objects.equals(treeBacking.tag.schemaKey(), target.schemaKey())
                        && codec.treeType().isInstance(treeBacking.tree)) {
                    return codec.treeType().cast(treeBacking.tree);
                }
            }
            // Not tag-compatible (or bytes-backed): one honest encode of the carried tree (if any), then one parse.
            return codec.read(bytes());
        }

        @Override
        public String toString() {
            // Debugging aid; prints no content, only sizes/codec indicator.
            if (backing instanceof BytesBacking bytesBacking) {
                return "Payload.Present[bytes, size=" + bytesBacking.content().remaining() + "]";
            }
            return "Payload.Present[tree, codec=" + ((TreeBacking) backing).tag.codec().getSimpleName() + "]";
        }
    }

    /**
     * The payload's bytes, encoding first if this payload carries a tree. The encode happens at most once, on
     * first call; later calls reuse it. Decoding stages therefore never trigger an encode they didn't need,
     * and a pipeline that never calls this method never pays for one.
     *
     * <p>The returned buffer is a fresh read-only view with position 0 and limit equal to the payload's size,
     * sharing content with the source (the record block, or the memoized encode). Indices may be moved freely;
     * content may not be modified. Do not retain past the record's processing.</p>
     *
     * @return the payload bytes; never {@code null}; empty for {@link Empty}
     * @throws IllegalStateException if this payload is a {@link Null}, or if it carries a tree and its codec
     *         returned null from {@link PayloadCodec#write(Object)}
     */
    ByteBuffer bytes();

    /**
     * Reads this payload with the given codec, reusing the carried tree when it is known to be compatible.
     *
     * <p>The carried tree is reused iff the codec's {@link CodecTag tag} has the same codec class (compared
     * with {@code ==}) and schema key as the tag the tree was written with, and {@code codec.treeType()} is a
     * class the tree is an instance of. Otherwise — a different codec class, a different schema, a different
     * tree type — the payload is re-encoded with the carrying codec (at most one encode) and parsed with this
     * one. That fallback is always correct, only sometimes slower.</p>
     *
     * <p>An {@link Empty} member is parsed as a zero-remaining buffer — the codec may accept or reject it as it
     * sees fit. A {@link Null} member throws {@code IllegalStateException} and the codec is not invoked: a codec
     * has nothing to chew on.</p>
     *
     * <p>Inside a managed pipeline, prefer {@link PayloadContext#read(Payload, PayloadCodec)} over calling this
     * directly, so the framework can observe transcoding.</p>
     *
     * @param codec the codec to read with (never null)
     * @param <T> the tree type
     * @return the tree (never null)
     * @throws NullPointerException if {@code codec} is null
     * @throws IllegalStateException if this payload is a {@link Null}
     * @throws RuntimeException if the payload cannot be parsed by this codec; the exception type is unspecified
     */
    <T> T as(PayloadCodec<T> codec);

    /**
     * Creates a payload from the given bytes, normalising by remaining content: zero remaining ⇒ {@link Empty},
     * otherwise ⇒ {@link Present} (defensive read-only duplicate; the bytes are not copied). Call sites that do
     * not care about presence keep compiling with unchanged meaning.
     * @param bytes the payload bytes (never null)
     * @return the payload: {@link Empty#INSTANCE}, or a bytes-backed {@link Present}
     * @throws NullPointerException if {@code bytes} is null
     */
    static Payload ofBytes(ByteBuffer bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        if (!bytes.hasRemaining()) {
            return Empty.INSTANCE;
        }
        return new Present(bytes);
    }

}
