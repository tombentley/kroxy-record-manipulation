/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.internal;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderEdits;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Description of the changes to the record's members (key / value / headers), with each member defaulting to "keep the original".
 *
 * <p>Internal to the project: public only so the edit model and the wire encoder (in {@code manipulation-filter})
 * can share it across modules without duplicating the edit state machine. Never part of the plugin-facing
 * contract and never covered by the SPI-compatibility policy; plugins must not reference it (the plugin build
 * enforces this). The public edit types ({@code RecordEdit}, {@code BatchEdit}) present it as their own
 * symmetric surface.</p>
 */
public final class MemberEdits {

    public static final MemberEdits KEEP = new MemberEdits(false, null, false, null, HeaderEdits.keep());

    private final boolean keyEdited;
    private final @Nullable ByteBuffer key;
    private final boolean valueEdited;
    private final @Nullable ByteBuffer value;
    private final HeaderEdits headers;

    private MemberEdits(boolean keyEdited, @Nullable ByteBuffer key,
                        boolean valueEdited, @Nullable ByteBuffer value,
                        HeaderEdits headers) {
        this.keyEdited = keyEdited;
        this.key = key;
        this.valueEdited = valueEdited;
        this.value = value;
        this.headers = headers;
    }

    public boolean isKeep() {
        return !keyEdited && !valueEdited && headers.isKeep();
    }

    public boolean editsKey() {
        return keyEdited;
    }

    public boolean editsValue() {
        return valueEdited;
    }

    public boolean editsHeaders() {
        return !headers.isKeep();
    }

    /**
     * Composes this member edit with {@code after}, applying this edit's changes first. Scalar members are
     * last-writer-wins (an edit in {@code after} wins, including a clear); header edits compose in call order.
     */
    public MemberEdits andThen(MemberEdits after) {
        if (isKeep()) {
            return after;
        }
        if (after.isKeep()) {
            return this;
        }
        Builder builder = new Builder();
        if (after.keyEdited) {
            builder.keyEdited = true;
            builder.key = after.key;
        }
        else if (keyEdited) {
            builder.keyEdited = true;
            builder.key = key;
        }
        if (after.valueEdited) {
            builder.valueEdited = true;
            builder.value = after.value;
        }
        else if (valueEdited) {
            builder.valueEdited = true;
            builder.value = value;
        }
        builder.headers = headers.andThen(after.headers);
        return builder.build();
    }

    /**
     * Resolves the key to write for the given record.
     * @param record the record being transformed
     * @return the edited key if the key was edited, else the record's original key
     */
    public @Nullable ByteBuffer resolveKey(RecordView record) {
        return keyEdited ? key : record.key();
    }

    /**
     * Resolves the value to write for the given record.
     * @param record the record being transformed
     * @return the edited value if the value was edited, else the record's original value
     */
    public @Nullable ByteBuffer resolveValue(RecordView record) {
        return valueEdited ? value : record.value();
    }

    /**
     * Resolves the headers to write for the given record.
     * @param record the record being transformed
     * @return the headers computed by applying the header edits over the record's original headers
     */
    public List<HeaderView> resolveHeaders(RecordView record) {
        return headers.apply(record.headers());
    }

    public static final class Builder {

        private boolean keyEdited;
        private @Nullable ByteBuffer key;
        private boolean valueEdited;
        private @Nullable ByteBuffer value;
        private HeaderEdits headers = HeaderEdits.keep();

        /**
         * Creates a builder with every member defaulting to "keep the original".
         */
        public Builder() {
        }

        public Builder key(ByteBuffer newKey) {
            this.keyEdited = true;
            this.key = Objects.requireNonNull(newKey, "use clearKey() to set a null key");
            return this;
        }

        public Builder clearKey() {
            this.keyEdited = true;
            this.key = null;
            return this;
        }

        public Builder value(ByteBuffer newValue) {
            this.valueEdited = true;
            this.value = Objects.requireNonNull(newValue, "use clearValue() to set a null value (tombstone)");
            return this;
        }

        public Builder clearValue() {
            this.valueEdited = true;
            this.value = null;
            return this;
        }

        public Builder headers(HeaderEdits headerEdits) {
            this.headers = Objects.requireNonNull(headerEdits);
            return this;
        }

        public MemberEdits build() {
            if (!keyEdited && !valueEdited && headers.isKeep()) {
                return KEEP;
            }
            return new MemberEdits(keyEdited, key, valueEdited, value, headers);
        }
    }
}
