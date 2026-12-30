/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.path.core.Match;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The Avro binding's {@link Match} implementation.
 *
 * <p>Binding-pinned types: {@link #value()} is the value at the position in the Avro generic tree, by
 * reference — a {@code GenericRecord}, {@code List}, {@code Map}, {@code CharSequence} (Avro's readers use
 * {@code Utf8}), {@code ByteBuffer}, {@code GenericFixed}, {@code EnumSymbol}, {@code BigDecimal} where a
 * decimal logical type's conversion applies, a boxed primitive, or {@code null} for the null value (Avro
 * has no null wrapper node). {@link #position()} is the {@link Schema} of the slot the position occupies —
 * for a union-typed slot, the union schema itself, never the branch the current value belongs to.</p>
 */
final class AvroMatch implements Match {

    @Nullable
    private final Object value;
    private final String locator;
    private final Schema position;
    private final AvroSlot slot;

    AvroMatch(@Nullable Object value, String locator, Schema position, AvroSlot slot) {
        this.value = value;
        this.locator = locator;
        this.position = position;
        this.slot = slot;
    }

    @Override
    public String locator() {
        return locator;
    }

    @Nullable
    @Override
    public Object value() {
        return value;
    }

    @Override
    @SuppressFBWarnings("EI_EXPOSE_REP") // deliberate: the position is the slot's Schema, shared by reference — effectively immutable once compiled and safe to share, exactly like the registry
                                         // artifacts that carry it
    public Object position() {
        return position;
    }

    /**
     * Splices {@code newValue} into the tree in place: a record field at its position, an array element at
     * its index, a map value at its key; a root replacement is carried by the walk and returned from
     * {@code AvroPathBinding.forEachMatch}. Any value, {@code null} included (Avro's null value is the Java
     * {@code null}), is accepted — conforming to the position's schema is the caller's job: nothing is
     * validated here, and the re-encode downstream of the walk fails closed on a non-conforming tree.
     */
    @Override
    public void replace(@Nullable Object newValue) {
        slot.replace(newValue);
    }
}
