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
 * One record member's payload flowing through a payload-scope transform. A payload is one of these cases,
 * distinguished by <em>presence</em> and <em>shape</em>, and disjoint by construction:
 *
 * <ul>
 *   <li>{@link Null} — the member is absent: a tombstone, a keyless record, a null-valued header occurrence.
 *   Carries no data; {@link #bytes()} and {@link #as(PayloadCodec)} on it throw {@code IllegalStateException}.</li>
 *   <li>{@link Empty} — the member exists but carries no bytes. Distinct from {@code Null} (a tombstone is not a
 *   zero-byte value) and from the byte-carrying cases (which carry at least one byte).</li>
 *   <li>{@link Bytes} — the member carries bytes and nothing else: unframed, schemaless content, or a member no
 *   pipeline step has attached a schema to.</li>
 *   <li>{@link SchemaTagged} — member bytes an identity has been resolved for, still pre-parse: the framing
 *   stripped at the head of the pipeline (or a schema attached by configuration), the identity, and optionally
 *   the resolved schema itself, riding the payload. The bytes are the currency of the {@code Read} steps.</li>
 *   <li>{@link Tree} — a parsed tree, tagged with the codec that produced it, re-encodable at most once, on first
 *   {@link #bytes()} call. The currency of the operating steps.</li>
 *   <li>{@link Present} — the pre-split case: non-empty content, either bytes or a tree. Retained while built-in
 *   steps and plugins migrate to the {@link Bytes}/{@link SchemaTagged}/{@link Tree} cases; new code should not
 *   produce it.</li>
 * </ul>
 *
 * <p>The split mirrors the data flow: resolve (id → schema), read (bytes → tree), operate (tree → tree), write
 * (tree → bytes). {@link SchemaTagged} is the resolve-to-read boundary, {@link Tree} the read-to-write boundary.
 * Presence is orthogonal to shape: {@link Null} and {@link Empty} are unchanged and carry nothing. Validity is
 * deliberately not a case here — it stays in {@link Result}.</p>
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
 * the framing attested ({@link #schemaId()}, and — when the identity travels out-of-band, in a record header —
 * a {@link Framing} descriptor via {@link #framing()}). The framing itself is stripped before any step behind
 * the head sees the member: the member's bytes are the raw payload (plus, for in-band framing, the framing
 * prefix, which the framing-aware carried codec re-emits unchanged at the boundary). Steps that want
 * the unframed bytes specifically (the schema-conformance artifact parse) use {@link #unframedBytes()}; steps
 * that want the member as it appears on the wire use {@link #framedBytes()} or {@link #bytes()} — for an
 * unedited deframed member the original buffer comes straight back.</p>
 *
 * <p>The identity a resolving step attaches — the id, the raw schema type, and the resolved schema — is carried
 * as one unit ({@link #schemaId()}, {@link #rawSchemaType()}, {@link #resolvedSchema()}): a step that replaces
 * one part replaces all of them, never half. The resolved schema is opaque to this contract — the built-ins
 * carry a schema entry whose own {@code schemaId()} equals this payload's identity; third-party resolution
 * steps carry their own representation of it. Nothing here enforces that a payload's identity is present: an
 * absent identity (all three accessors null) is a well-formed payload — a member no resolving step has seen.</p>
 */
public sealed interface Payload permits Payload.Null, Payload.Empty, Payload.Bytes, Payload.SchemaTagged, Payload.Tree, Payload.Present {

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
     * The bytes case — a member that carries bytes and nothing else: unframed, schemaless content, or a member
     * no pipeline step has attached a schema to. Pipelines with no registry anywhere on the classpath emit and
     * consume this case. The bytes are read-only views sharing memory with their source, never copied; a
     * zero-remaining buffer is rejected (that case is {@link Empty}).
     */
    final class Bytes implements Payload {

        /** Read-only, position 0, limit == size; shares content, never copied. */
        private record Content(ByteBuffer value) {}

        private final Content content;

        /**
         * Creates a bytes-backed payload. The buffer's remaining content — from its current position — is the
         * payload; the bytes are not copied and must not be modified afterwards. At least one byte is required;
         * a zero-remaining buffer is rejected (that case is {@link Empty}).
         * @param bytes the payload bytes (never null)
         * @throws NullPointerException if {@code bytes} is null
         * @throws IllegalArgumentException if {@code bytes} has no remaining content
         */
        public Bytes(ByteBuffer bytes) {
            Objects.requireNonNull(bytes, "bytes must not be null");
            ByteBuffer content = bytes.slice().asReadOnlyBuffer();
            if (content.remaining() == 0) {
                throw new IllegalArgumentException(
                        "a Bytes payload carries at least one byte; a zero-remaining buffer is an Empty payload");
            }
            this.content = new Content(content);
        }

        @Override
        public ByteBuffer bytes() {
            return content.value().duplicate();
        }

        @Override
        public <T> T as(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec must not be null");
            return codec.read(bytes());
        }

        @Override
        public String toString() {
            // Debugging aid; prints no content, only the size.
            return "Payload.Bytes[size=" + content.value().remaining() + "]";
        }
    }

    /**
     * The pre-parse case — member bytes a resolving step has attached an identity to. The framing (in-band
     * prefix or out-of-band descriptor) may already have been stripped at the head of the pipeline; what this
     * payload carries is:
     *
     * <ul>
     *   <li>{@link #payloadBytes()} — the member without any framing: the bytes a format parser should see</li>
     *   <li>{@link #memberBytes()} — the member as it arrived, framing included; the retained, verbatim
     *   source the boundary re-emits when nothing edited the member</li>
     *   <li>the identity triple — {@link #schemaId()}, {@link #rawSchemaType()}, {@link #resolvedSchema()} —
     *   carried and replaced as one unit</li>
     *   <li>{@link #framing()} — the framing descriptor when the identity travels out-of-band (a record header);
     *   {@code null} otherwise, in-band framing included (that re-emits through the member's bytes)</li>
     * </ul>
     *
     * <p>Instances are created by a resolving step (or by tests and embeddings) through {@link #of}. The
     * payload bytes may be zero-remaining (a frame carrying no payload is a syntactically valid member; the
     * reader steps reject it). The member bytes may not be: a zero-remaining member is {@link Empty}.</p>
     */
    final class SchemaTagged implements Payload {

        /** Read-only, position 0; shares content, never copied. */
        private record Content(ByteBuffer value) {}

        private final IdentityState identity;
        /** The unframed view: the member minus any in-band framing prefix; for an unframed member, the member itself. May be zero-remaining. */
        private final Content payloadBytes;
        /** The member as it arrived, framing included; position 0, limit == size; shares content, never copied. */
        private final Content memberBytes;
        @Nullable
        private final Framing framing;

        private SchemaTagged(@Nullable SchemaId schemaId, @Nullable String rawSchemaType,
                             @Nullable Object resolvedSchema, ByteBuffer payloadBytes, ByteBuffer memberBytes,
                             @Nullable Framing framing) {
            this.identity = new IdentityState(schemaId, rawSchemaType, resolvedSchema);
            this.payloadBytes = new Content(payloadBytes.slice().asReadOnlyBuffer());
            ByteBuffer member = memberBytes.slice().asReadOnlyBuffer();
            if (member.remaining() == 0) {
                throw new IllegalArgumentException(
                        "a SchemaTagged payload's member bytes carry at least one byte; a zero-remaining member is an Empty payload");
            }
            this.memberBytes = new Content(member);
            this.framing = framing;
        }

        /**
         * Creates a pre-parse payload. The buffers' remaining content is what is carried; the bytes are not
         * copied and must not be modified afterwards.
         * @param schemaId the schema identity the resolving step attested, or null (the SPI does not require an
         *        identity — a payload with no identity is well-formed)
         * @param rawSchemaType the open raw schema type token ({@code AVRO}, {@code JSON}, …), verbatim, or null
         * @param resolvedSchema the resolved schema, opaque to this contract (the built-ins carry a schema entry
         *        whose own {@code schemaId()} equals {@code schemaId}), or null
         * @param payloadBytes the member without framing — the bytes a format parser should see; may be
         *        zero-remaining (never null)
         * @param memberBytes the member as it arrived, framing included (never null); at least one byte required
         * @param framing the framing descriptor when the identity travels out-of-band (a record header); null
         *        otherwise (in-band framing included)
         * @return the payload (never null)
         * @throws NullPointerException if {@code payloadBytes} or {@code memberBytes} is null
         * @throws IllegalArgumentException if {@code memberBytes} has no remaining content, or {@code rawSchemaType}
         *         is blank when carried
         */
        public static SchemaTagged of(@Nullable SchemaId schemaId, @Nullable String rawSchemaType,
                                      @Nullable Object resolvedSchema, ByteBuffer payloadBytes,
                                      ByteBuffer memberBytes, @Nullable Framing framing) {
            Objects.requireNonNull(payloadBytes, "payloadBytes must not be null");
            Objects.requireNonNull(memberBytes, "memberBytes must not be null");
            return new SchemaTagged(schemaId, rawSchemaType, resolvedSchema, payloadBytes, memberBytes, framing);
        }

        /**
         * The member without framing — the bytes a format parser should see. For an in-band framing this is the
         * member minus its prefix; for an out-of-band framing or an unframed member, the member itself. The
         * returned buffer is a fresh read-only view with position 0.
         * @return the unframed bytes (never null; may be zero-remaining)
         */
        public ByteBuffer payloadBytes() {
            return payloadBytes.value().duplicate();
        }

        /**
         * The member as it arrived, framing included. The returned buffer is a fresh read-only view with
         * position 0; the boundary serves it verbatim when nothing edited the member. The framing is part of
         * these bytes for an in-band family; for an out-of-band (header) framing, the member's bytes carry no
         * framing at all and the identity travels via {@link #framing()}.
         * @return the member bytes (never null; at least one byte)
         */
        public ByteBuffer memberBytes() {
            return memberBytes.value().duplicate();
        }

        @Override
        public ByteBuffer bytes() {
            return memberBytes();
        }

        @Override
        public ByteBuffer framedBytes() {
            return memberBytes();
        }

        @Override
        public ByteBuffer unframedBytes() {
            return payloadBytes();
        }

        @Override
        public @Nullable SchemaId schemaId() {
            return identity.schemaId;
        }

        @Override
        public @Nullable String rawSchemaType() {
            return identity.rawSchemaType;
        }

        @Override
        public @Nullable Object resolvedSchema() {
            return identity.resolvedSchema;
        }

        @Override
        public @Nullable Framing framing() {
            return framing;
        }

        @Override
        public <T> T as(PayloadCodec<T> codec) {
            Objects.requireNonNull(codec, "codec must not be null");
            // pre-parse: there is no tree to reuse; the payload bytes are what the codec sees
            return codec.read(payloadBytes());
        }

        @Override
        public String toString() {
            // Debugging aid; prints no content, only sizes.
            return "Payload.SchemaTagged[payload=" + payloadBytes.value().remaining() + ", member=" + memberBytes.value().remaining() + "]";
        }
    }

    /**
     * The tree case — a parsed tree, tagged with the codec that produced it, re-encodable at most once, on first
     * {@link #bytes()} call. The operating steps read the tree through {@link #as(PayloadCodec)}, edit it, and hand
     * it back with {@code context.write(codec, tree)}; the boundary encodes it back to bytes.
     *
     * <p>A tree may also carry the schema identity the resolving step attested — the same triple as
     * {@link SchemaTagged}, riding the payload end-to-end: {@link #schemaId()}, {@link #rawSchemaType()},
     * {@link #resolvedSchema()}. When present it is authoritative — a step that re-encodes from the carried entry
     * is not going back to the registry to ask. A tree created without one carries no identity; that is a
     * well-formed state.</p>
     *
     * <p>A tree may retain the member's original bytes (the frame-stripping head does). While retained,
     * {@link #bytes()} serves the original verbatim — framing included — and never re-encodes; {@link #unframedBytes()}
     * slices the framing prefix away, before and after any edit. Creating a tree with a retained original is the
     * surface a deframing step uses.</p>
     */
    final class Tree implements Payload {

        /** Codec-carried: encoded memoized on first {@link #bytes()} call; an optional original member buffer is served instead. */
        private static final class TreeBacking {
            private final PayloadCodec<Object> writer;
            private final CodecTag tag;
            private final Object tree;
            /** Full member bytes as they arrived (framing included), or null; served verbatim by {@link #bytes()} and sliced by {@link #unframedBytes()}. Never mutated. */
            @Nullable
            private final ByteBuffer original;
            @Nullable
            private ByteBuffer encoded; // null until first bytes() call when there is no original; position 0, limit == size, read-only

            private TreeBacking(PayloadCodec<Object> writer, CodecTag tag, Object tree, @Nullable ByteBuffer original) {
                this.writer = writer;
                this.tag = tag;
                this.tree = tree;
                this.original = original;
            }
        }

        private final TreeBacking backing;
        private final IdentityState identity;

        private Tree(PayloadCodec<Object> writer, CodecTag tag, Object tree, @Nullable ByteBuffer original,
                     @Nullable SchemaId schemaId, @Nullable String rawSchemaType,
                     @Nullable Object resolvedSchema) {
            this.backing = new TreeBacking(writer, tag, tree, original);
            this.identity = new IdentityState(schemaId, rawSchemaType, resolvedSchema);
        }

        /**
         * Creates a tree-carried payload with no retained original.
         * @param codec the codec that produced (and can re-encode) the tree (never null)
         * @param tree the tree (never null)
         * @param <T> the tree type
         * @return the payload
         * @throws NullPointerException if {@code codec} or {@code tree} is null
         */
        public static <T> Tree of(PayloadCodec<T> codec, T tree) {
            return of(codec, tree, null, null, null, null);
        }

        /**
         * Creates a tree-carried payload, optionally retaining the member's original bytes and carrying an
         * identity triple.
         * @param codec the codec that produced (and can re-encode) the tree (never null)
         * @param tree the tree (never null)
         * @param originalMember the member's full original bytes, framing included, or null to re-encode at the
         *        first {@link #bytes()} call. The buffer's remaining content is retained; it is not copied and
         *        must not be modified afterwards, it is shared with the returned payload
         * @param schemaId the schema identity the resolving step attested, or null (never required)
         * @param rawSchemaType the open raw schema type token, verbatim, or null
         * @param resolvedSchema the resolved schema, opaque to this contract, or null
         * @param <T> the tree type
         * @return the payload
         * @throws NullPointerException if {@code codec} or {@code tree} is null
         * @throws IllegalArgumentException if {@code rawSchemaType} is blank when carried
         */
        @SuppressWarnings("unchecked")
        public static <T> Tree of(PayloadCodec<T> codec, T tree, @Nullable ByteBuffer originalMember,
                                  @Nullable SchemaId schemaId, @Nullable String rawSchemaType,
                                  @Nullable Object resolvedSchema) {
            Objects.requireNonNull(codec, "codec must not be null");
            Objects.requireNonNull(tree, "tree must not be null");
            // The tag is snapshotted now; a codec returning a different tag per call would otherwise tag the
            // payload with whatever it felt like at encode time.
            CodecTag tag = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
            ByteBuffer original = originalMember == null ? null : originalMember.slice().asReadOnlyBuffer();
            PayloadCodec<Object> raw = (PayloadCodec<Object>) codec;
            return new Tree(raw, tag, tree, original, schemaId, rawSchemaType, resolvedSchema);
        }

        @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // plugins can and do return null; fail with a legible message, not an NPE deep in this method
        @Override
        public ByteBuffer bytes() {
            TreeBacking treeBacking = backing;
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
            TreeBacking treeBacking = backing;
            CodecTag target = Objects.requireNonNull(codec.tag(), "codec tag must not be null");
            if (treeBacking.tag.codec() == target.codec()
                    && Objects.equals(treeBacking.tag.schemaKey(), target.schemaKey())
                    && codec.treeType().isInstance(treeBacking.tree)) {
                return codec.treeType().cast(treeBacking.tree);
            }
            // Not tag-compatible: one honest encode of the carried tree, then one parse. A framing-aware codec
            // is handed the framing-carrying bytes (it strips its own prefix); a bare codec is handed the
            // unframed payload bytes — the bytes a format parser should see.
            return codec instanceof FramedCodec ? codec.read(bytes()) : codec.read(unframedBytes());
        }

        @Override
        public ByteBuffer unframedBytes() {
            TreeBacking treeBacking = backing;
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
        public @Nullable SchemaId schemaId() {
            return identity.schemaId;
        }

        @Override
        public @Nullable String rawSchemaType() {
            return identity.rawSchemaType;
        }

        @Override
        public @Nullable Object resolvedSchema() {
            return identity.resolvedSchema;
        }

        @Override
        public @Nullable Framing framing() {
            TreeBacking treeBacking = backing;
            if (treeBacking.writer instanceof FramedCodec framed) {
                return framed.framing();
            }
            return null;
        }

        /**
         * The codec tag's key, verbatim.
         * @deprecated This predates typed identities. Use {@link #schemaId()}; the key is reported as it was
         *             tagged — a {@link SchemaId} where the codec mints one, verbatim whatever the codec
         *             tagged otherwise.
         */
        @Deprecated
        @Override
        public @Nullable Object schemaKey() {
            return backing.tag.schemaKey();
        }

        @Override
        public String toString() {
            // Debugging aid; prints no content, only the codec indicator.
            return "Payload.Tree[codec=" + backing.tag.codec().getSimpleName() + "]";
        }
    }

    /**
     * The usual case — a member with non-empty content. Either bytes (read-only views sharing memory with their
     * source, never copied) or, inside a managed pipeline, a parsed tree tagged with the codec that produced it
     * (encoded at most once, on first {@link #bytes()} call). A zero-remaining buffer is rejected: cases are
     * disjoint by construction. Trees handed out by this class's read path are not shared between threads.
     *
     * <p>Transitional: new code should produce the {@link Bytes}, {@link SchemaTagged} and {@link Tree} cases
     * instead of this one. It remains until built-in steps and plugins have migrated; the bytes-backed and
     * tree-backed shapes move to {@code Bytes} and {@code Tree} respectively.</p>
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
        public @Nullable SchemaId schemaId() {
            if (backing instanceof TreeBacking treeBacking) {
                // transitional: the typed identity surfaces only once the carried tag attests it; anything else
                // (an untyped legacy key) is reported as no identity rather than guessed at
                return treeBacking.tag.schemaKey() instanceof SchemaId id ? id : null;
            }
            return null;
        }

        /**
         * The codec tag's key, verbatim.
         * @deprecated This predates typed identities. Use {@link #schemaId()}; the key is reported as a
         *             {@link SchemaId} once the carrying codec attests one.
         */
        @Deprecated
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
     * The schema identity a resolving step attached to this member, typed and namespaced by the kind of id —
     * see {@link SchemaId}. Compared by the implementations' value equality.
     *
     * <p>Null when there is no identity: {@link Null} and {@link Empty} members, unframed bytes, and any
     * payload built without one. The built-ins always attach an identity for members they resolve, together
     * with the resolved schema itself. The identity triple — {@code schemaId()}, {@link #rawSchemaType()},
     * {@link #resolvedSchema()} — is carried and replaced as one unit; a step re-attaching an identity
     * replaces all three, never half.</p>
     *
     * @return the schema identity, or null when the member carries none
     */
    default @Nullable SchemaId schemaId() {
        return null;
    }

    /**
     * The raw schema type token the resolved schema declares, verbatim (e.g. {@code AVRO}, {@code JSON}) —
     * an open, case-insensitive token dispatched against loaded compilers, never an enum and never translated
     * between cases. Null when the payload carries no resolved schema.
     * @return the raw schema type, or null when the member carries none
     */
    default @Nullable String rawSchemaType() {
        return null;
    }

    /**
     * The resolved schema a resolving step attached, opaque to this contract. The built-ins attach a schema
     * entry — the same entry the identity in {@link #schemaId()} attests, carried and replaced together with
     * it — whose own {@code schemaId()} equals this payload's identity; third-party resolution steps carry
     * their own representation. Nothing in this contract reads it; consumers that understand the carried
     * artifact's type may.
     *
     * <p>Null when the payload carries no resolved schema — an id-only payload. Id-only payloads are not a
     * state the built-ins produce; steps that require the resolved schema fail closed naming the missing one.</p>
     *
     * @return the resolved schema, or null when the member carries none
     */
    default @Nullable Object resolvedSchema() {
        return null;
    }

    /**
     * The schema identity the framing attested, or {@code null} when there is none.
     *
     * @deprecated Use {@link #schemaId()}, which types the identity as a {@link SchemaId}. This default
     *             delegates to {@code schemaId()}; the transitional {@link Present} case and {@link Tree}
     *             override this method to report their codec tag's key verbatim while built-in steps and
     *             plugins migrate.
     * @return the schema identity, or null when the member carries none
     */
    @Deprecated
    default @Nullable Object schemaKey() {
        return schemaId();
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
     * otherwise ⇒ a bytes-backed {@link Bytes} (zero-copy read-only view; the bytes are not copied). Call sites that
     * do not care about presence keep compiling with unchanged meaning.
     * @param bytes the payload bytes (never null)
     * @return the payload: {@link Empty#INSTANCE}, or a bytes-backed {@link Bytes}
     * @throws NullPointerException if {@code bytes} is null
     */
    static Payload ofBytes(ByteBuffer bytes) {
        Objects.requireNonNull(bytes, "bytes must not be null");
        if (!bytes.hasRemaining()) {
            return Empty.INSTANCE;
        }
        return new Bytes(bytes);
    }

}
