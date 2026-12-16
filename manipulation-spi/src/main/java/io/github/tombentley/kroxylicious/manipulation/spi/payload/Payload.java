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
 * One record member's payload flowing through a payload-scope transform: either the raw bytes of the member, or a
 * parsed tree tagged with the codec that produced it. A payload is a handle, not a copy — the bytes it wraps
 * are read-only views sharing memory with their source, and a carried tree is the very object the producing
 * stage wrote.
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
public final class Payload {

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

    private Payload(Backing backing) {
        this.backing = backing;
    }

    /**
     * Creates a payload backed by the given bytes. The buffer's remaining content — from its current position —
     * is the payload; the bytes are not copied and must not be modified afterwards.
     * @param bytes the payload bytes (never null)
     * @return the payload
     * @throws NullPointerException if {@code bytes} is null
     */
    public static Payload ofBytes(ByteBuffer bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        return new Payload(new BytesBacking(bytes.slice().asReadOnlyBuffer()));
    }

    /**
     * Creates a tree-carried payload. Package-private: tree payloads are created by
     * {@link PayloadContext#write(PayloadCodec, Object)}, which is the surface a plugin uses.
     */
    static <T> Payload tree(PayloadCodec<T> codec, T tree) {
        Objects.requireNonNull(codec, "codec must not be null");
        Objects.requireNonNull(tree, "tree must not be null");
        // The tag is snapshotted now; a codec returning a different tag per call would otherwise tag the
        // payload with whatever it felt like at encode time.
        CodecTag tag = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
        @SuppressWarnings("unchecked")
        PayloadCodec<Object> raw = (PayloadCodec<Object>) codec;
        return new Payload(new TreeBacking(raw, tag, tree));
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
     * @return the payload bytes
     * @throws IllegalStateException if the payload carries a tree and its codec returned null from
     *         {@link PayloadCodec#write(Object)}
     */
    @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null; fail with a legible message, not an NPE deep in this method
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

    /**
     * Reads this payload with the given codec, reusing the carried tree when it is known to be compatible.
     *
     * <p>The carried tree is reused iff the codec's {@link CodecTag tag} has the same codec class (compared
     * with {@code ==}) and schema key as the tag the tree was written with, and {@code codec.treeType()} is a
     * class the tree is an instance of. Otherwise — a different codec class, a different schema, a different
     * tree type — the payload is re-encoded with the carrying codec (at most one encode) and parsed with this
     * one. That fallback is always correct, only sometimes slower.</p>
     *
     * <p>Inside a managed pipeline, prefer {@link PayloadContext#read(Payload, PayloadCodec)} over calling this
     * directly, so the framework can observe transcoding.</p>
     *
     * @param codec the codec to read with (never null)
     * @param <T> the tree type
     * @return the tree, never null
     * @throws NullPointerException if {@code codec} is null
     * @throws RuntimeException if the payload cannot be parsed by this codec; the exception type is unspecified
     */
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
            return "Payload[bytes, size=" + bytesBacking.content().remaining() + "]";
        }
        return "Payload[tree, codec=" + ((TreeBacking) backing).tag.codec().getSimpleName() + "]";
    }
}
