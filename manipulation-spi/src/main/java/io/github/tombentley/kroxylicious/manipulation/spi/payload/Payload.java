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
 *
 * <p>A payload produced by a <em>deframing step</em> also carries the framing's metadata: the schema identity
 * the framing attested ({@link #schemaKey()}), and — when the identity travels out-of-band, in a record
 * header — a {@link Framing} descriptor ({@link #framing()}). The framing itself is stripped before any step
 * behind the head sees the member: the member's bytes are the raw payload (plus, for in-band framing, the
 * framing prefix, which the framing-aware carried codec re-emits unchanged at the boundary). Steps that want
 * the unframed bytes specifically (the schema-conformance artifact parse) use {@link #unframedBytes()}; steps
 * that want the member as it appears on the wire use {@link #framedBytes()} or {@link #bytes()} — for an
 * unedited deframed member the original buffer comes straight back.</p>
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

        /** Tree-carried: encoded memoized on first {@link #bytes()} call; an optional original member buffer is served instead. */
        private static final class TreeBacking implements Backing {
            private final PayloadCodec<Object> writer;
            private final CodecTag tag;
            private final Object tree;
            /** Full member bytes as deframed (framing included), or null; served verbatim by {@link #bytes()} and sliced by {@link #unframedBytes()}. Never mutated. */
            @Nullable
            private final ByteBuffer original;
            @Nullable
            private ByteBuffer encoded; // null until first bytes() call when there is no original; position 0, limit == size, read-only

            private TreeBacking(PayloadCodec<Object> writer, CodecTag tag, Object tree) {
                this(writer, tag, tree, null);
            }

            private TreeBacking(PayloadCodec<Object> writer, CodecTag tag, Object tree,
                                @Nullable ByteBuffer original) {
                this.writer = writer;
                this.tag = tag;
                this.tree = tree;
                this.original = original;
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
         * Creates a tree-carried payload that also carries the member's original bytes. Package-private: tree
         * payloads with a retained original are created by
         * {@link PayloadContext#writeFramed(PayloadCodec, Object, ByteBuffer)}, which is the surface a
         * deframing step uses. The buffer's remaining content is the full member, framing included; the bytes
         * are not copied and must not be modified afterwards.
         */
        @SuppressWarnings("unchecked")
        static <T> Present tree(PayloadCodec<T> codec, T tree, ByteBuffer originalMember) {
            Objects.requireNonNull(codec, "codec must not be null");
            Objects.requireNonNull(tree, "tree must not be null");
            Objects.requireNonNull(originalMember, "originalMember must not be null");
            CodecTag tag = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
            PayloadCodec<Object> raw = (PayloadCodec<Object>) codec;
            return new Present(new TreeBacking(raw, tag, tree, originalMember.slice().asReadOnlyBuffer()));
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
            if (treeBacking.original != null) {
                // the member as it arrived, framing included — no re-encode is ever paid for an unedited member
                return treeBacking.original.duplicate();
            }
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
        public ByteBuffer unframedBytes() {
            if (!(backing instanceof TreeBacking treeBacking)) {
                // bytes-backed (or Empty): the payload was never framed — the unframed bytes are the bytes
                return bytes();
            }
            int prefix = treeBacking.writer instanceof FramedCodec framed
                    ? framed.framing().prefixLength()
                    : 0;
            if (prefix == 0) {
                return bytes();
            }
            // Framed by an in-band framing: the member is prefix + payload; slice the prefix away. Works on the
            // retained original buffer (pre-edit) and on the memoized shell re-encode (post-edit) alike.
            ByteBuffer full = bytes();
            ByteBuffer slice = full.duplicate();
            slice.position(prefix);
            return slice.slice().asReadOnlyBuffer();
        }

        @Override
        public @Nullable Object schemaKey() {
            if (backing instanceof TreeBacking treeBacking) {
                return treeBacking.tag.schemaKey();
            }
            return null;
        }

        @Override
        public @Nullable Framing framing() {
            if (backing instanceof TreeBacking treeBacking && treeBacking.writer instanceof FramedCodec framed) {
                return framed.framing();
            }
            return null;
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
     * The payload's bytes. For a payload carrying a tree that a deframing step produced (via
     * {@link PayloadContext#writeFramed(PayloadCodec, Object, ByteBuffer)}), these are the member bytes as the
     * member arrived — framing included — served without re-encoding. Otherwise: the encode happens at most
     * once, on first call; later calls reuse it (payloads created from wire bytes share memory with the source;
     * such buffers are returned directly). Decoding stages therefore never trigger an encode they didn't need,
     * and a pipeline that never calls this method never pays for one.
     *
     * <p>The returned buffer is a fresh read-only view with position 0 and limit equal to the payload's size,
     * sharing content with the source (the record block, the retained original buffer, or the memoized encode).
     * Indices may be moved freely; content may not be modified. Do not retain past the record's processing.</p>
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
     * The member bytes as they appear on the wire — the framing included. For a payload an absent or zero-byte
     * member this behaves exactly as {@link #bytes()}: for every payload kind in this SPI, this default is
     * {@link #bytes()}. It is named separately so framing-aware code can say which it means; it is not a
     * different buffer kind and never will be.
     *
     * @return the member bytes, framing included; never {@code null}; empty for {@link Empty}
     * @throws IllegalStateException if this payload is a {@link Null}
     */
    default ByteBuffer framedBytes() {
        return bytes();
    }

    /**
     * The member's bytes without any framing — the bytes a format parser for the underlying encoding should
     * see. For an unframed payload (or a zero-byte member) this is {@link #bytes()}; for a payload a deframing
     * step produced from an in-band framing, the bytes after the framing prefix; for an out-of-band (header)
     * framing, the member bytes themselves (out-of-band framing adds nothing to the member).
     *
     * <p>Works for payloads whose trees were edited after deframing, not only for ones carrying the original
     * member verbatim: any re-encode reproduces the framing prefix, which is then sliced away.</p>
     *
     * @return the unframed payload bytes; never {@code null}; empty for {@link Empty}
     * @throws IllegalStateException if this payload is a {@link Null}
     */
    default ByteBuffer unframedBytes() {
        return bytes();
    }

    /**
     * The schema identity the framing attested, or {@code null} when there is none: {@link Null} and {@link Empty}
     * members, bytes-backed payloads, payloads created from unframed data, and payloads produced by codecs that
     * carry no schema identity. A deframed payload reports what its framing carried — a registry content id
     * (a {@code Long}) for registry-backed families, the family's own identity token for anything else.
     * Comparison is by {@code Objects.equals}; identity is whatever the framing family's codec documents.
     *
     * @return the schema identity, or null when the member carries none
     */
    default @Nullable Object schemaKey() {
        return null;
    }

    /**
     * The framing descriptor for an out-of-band (header-carried, identity outside the member bytes) framing
     * this payload was produced from, or {@code null} otherwise — in-band framing included: an in-band framing
     * re-emits through the payload's bytes and carries no header work for the boundary to do. The descriptor is
     * derived from the framing-aware codec that produced (or re-created) this payload's tree, so it survives
     * edits made after deframing. Plugins should not act on it; it exists for the record-scope bridge's
     * write-back.
     *
     * @return the framing descriptor, or null when the member's framing is in-band, absent, or not out-of-band
     */
    default @Nullable Framing framing() {
        return null;
    }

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
