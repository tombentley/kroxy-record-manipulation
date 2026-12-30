/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.record;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

import io.github.tombentley.kroxylicious.manipulation.core.internal.MemberEdits;

/**
 * <p>An immutable, composable description of the changes to make to a record. The editable record members are the record's key,
 * value and headers; each defaults to "keep the original".</p>
 *
 * <p>A fetch (consume) path record may also be {@link #drop() dropped}. Dropping is safe on the consume path — it mirrors
 * what the broker's log cleaner does to compacted topics — but hazardous on produce, so it exists only here
 * and not on {@link BatchEdit}.</p>
 *
 * <p>Record timestamps cannot be changed individually, but some bulk transformations are supported, see {@link BatchEdit}.</p>
 * <p>Offset, sequence and producer batch header fields cannot be changed; survivors of a drop keep their original offsets.</p>
 */
public final class RecordEdit {

    private static final RecordEdit KEEP = new RecordEdit(MemberEdits.KEEP, false);
    private static final RecordEdit DROP = new RecordEdit(MemberEdits.KEEP, true);

    private final MemberEdits members;
    private final boolean drop;

    private RecordEdit(MemberEdits members, boolean drop) {
        this.members = members;
        this.drop = drop;
    }

    /**
     * {@return the identity edit: the record is kept unchanged (enabling a verbatim byte copy on write)}
     */
    public static RecordEdit keep() {
        return KEEP;
    }

    /**
     * Shorthand for {@code builder().value(newValue).build()}.
     * @param newValue the new (non-null) value
     * @return the edit
     */
    public static RecordEdit value(ByteBuffer newValue) {
        return builder().value(newValue).build();
    }

    /**
     * Drop the record from the output. Safe on the consume path (mirrors log compaction); survivors keep
     * their original offsets.
     *
     * <p>The engine applies the drop wherever it is returned — it does not know whether this is a produce or
     * a fetch flow. Rejecting produce-side drops and enforcing any per-direction policy is the caller's
     * responsibility (the filter layer validates direction), not the engine's.</p>
     * @return the edit
     */
    public static RecordEdit drop() {
        return DROP;
    }

    /**
     * Creates a new builder.
     * @return a new {@link Builder}
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * {@return true if this edit leaves the record unchanged}
     */
    public boolean isKeep() {
        return !drop && members.isKeep();
    }

    /**
     * {@return true if this edit drops the record}
     */
    public boolean isDrop() {
        return drop;
    }

    /**
     * Composes this edit with {@code after}: the result applies this edit's changes first, then {@code after}'s,
     * over the same original record.
     *
     * <p>Scalar members (key, value) are last-writer-wins: if {@code after} sets the key or value (or clears
     * it), that wins; otherwise this edit's edit — if any — stands. Header patches compose in call order; a
     * wholesale replacement in {@code after} supersedes all earlier header state. A drop in either operand
     * makes the composed edit drop the record.</p>
     *
     * @param after the edit to compose after this one (never null)
     * @return the composed edit
     * @throws NullPointerException if {@code after} is null
     */
    public RecordEdit andThen(RecordEdit after) {
        Objects.requireNonNull(after, "after");
        boolean drop = this.drop || after.drop;
        MemberEdits composed = members.andThen(after.members);
        if (!drop && composed.isKeep()) {
            return keep();
        }
        return new RecordEdit(composed, drop);
    }

    /**
     * Resolves this edit over the given original record: the key, value, headers and timestamp that would be
     * written for a kept record.
     *
     * <p>The key and value buffers in the result are read-only views sharing the slices produced by the edit;
     * content-modifying calls throw {@link java.nio.ReadOnlyBufferException}. They must not be retained beyond
     * the record's transform. The headers array may be the original record's array; treat it as read-only.</p>
     *
     * <p>The timestamp is always the original record's timestamp: this edit kind cannot change per-record
     * timestamps. Batch-wide timestamp transforms are {@link BatchEdit}'s axis and are applied when the batch
     * is encoded, not when a record is resolved.</p>
     *
     * @param original the record being edited (never null)
     * @return the resolved record
     * @throws NullPointerException if {@code original} is null
     * @throws IllegalStateException if this edit drops the record — a dropped record is not written, so there
     *         is nothing to resolve
     */
    public ResolvedRecord resolve(RecordView original) {
        Objects.requireNonNull(original, "original");
        if (drop) {
            throw new IllegalStateException("a drop edit has no resolved form — the record is not written");
        }
        return new ResolvedRecord(members.resolveKey(original), members.resolveValue(original),
                members.resolveHeaders(original), original.timestamp());
    }

    /**
     * {@return true if this edit changes the record's key}
     */
    public boolean editsKey() {
        return members.editsKey();
    }

    /**
     * {@return true if this edit changes the record's value}
     */
    public boolean editsValue() {
        return members.editsValue();
    }

    /**
     * {@return true if this edit changes the record's headers}
     */
    public boolean editsHeaders() {
        return members.editsHeaders();
    }

    /**
     * {@return the member-edit state}
     *
     * <p>Internal: not part of the plugin-facing contract and never covered by the SPI-compatibility policy.
     * The wire encoder in {@code manipulation-filter} reads it; plugins must not reference the returned type.</p>
     */
    public MemberEdits members() {
        return members;
    }

    /**
     * A builder for a {@link RecordEdit}. Unset members default to keeping the original.
     */
    public static final class Builder {

        private final MemberEdits.Builder members = new MemberEdits.Builder();

        private Builder() {
        }

        /**
         * Replace the record's key. Use {@link #clearKey()} to set a null key.
         * @param newKey the new (non-null) key
         * @return this builder
         */
        public Builder key(ByteBuffer newKey) {
            members.key(newKey);
            return this;
        }

        /**
         * Set the record's key to null.
         * @return this builder
         */
        public Builder clearKey() {
            members.clearKey();
            return this;
        }

        /**
         * Replace the record's value. Use {@link #clearValue()} to set a null value (tombstone).
         * @param newValue the new (non-null) value
         * @return this builder
         */
        public Builder value(ByteBuffer newValue) {
            members.value(newValue);
            return this;
        }

        /**
         * Set the record's value to null (a tombstone).
         * @return this builder
         */
        public Builder clearValue() {
            members.clearValue();
            return this;
        }

        /**
         * Apply the given header edits over the record's original headers.
         * @param headerEdits the header edits
         * @return this builder
         */
        public Builder headers(HeaderEdits headerEdits) {
            members.headers(headerEdits);
            return this;
        }

        /**
         * Convenience for building {@link HeaderEdits} inline.
         * @param headerEdits a consumer that configures a {@link HeaderEdits.Builder}
         * @return this builder
         */
        public Builder headers(Consumer<HeaderEdits.Builder> headerEdits) {
            HeaderEdits.Builder b = HeaderEdits.builder();
            headerEdits.accept(b);
            members.headers(b.build());
            return this;
        }

        /**
         * Replace the record's headers wholesale.
         * @param headers the replacement headers (must not contain {@code null} elements)
         * @return this builder
         */
        public Builder setHeaders(List<HeaderView> headers) {
            members.headers(HeaderEdits.replaceWith(headers));
            return this;
        }

        /**
         * Remove all of the record's headers.
         * @return this builder
         */
        public Builder clearHeaders() {
            members.headers(HeaderEdits.clear());
            return this;
        }

        /**
         * Builds the composed edit.
         * @return the composed {@link RecordEdit}
         */
        public RecordEdit build() {
            MemberEdits built = members.build();
            return built.isKeep() ? keep() : new RecordEdit(built, false);
        }
    }
}
