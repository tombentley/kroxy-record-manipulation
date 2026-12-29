/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

/**
 * Format-agnostic helpers over the model: signature dispatch, map-key canonicalisation and the conversion
 * to the values the CEL activation accepts.
 */
public final class CheckValues {

    private CheckValues() {
    }

    /**
     * The signature of a converted position's value — the key the per-signature compiled program is stored
     * under and dispatched on. Delegates to {@link PositionSignature#of(CheckValue)}.
     *
     * @param value the converted position value (never null)
     * @return its signature; never {@link PositionSignature#UNTYPED}
     */
    public static PositionSignature signatureOf(CheckValue value) {
        return PositionSignature.of(value);
    }

    /**
     * Canonicalises a scalar map key to its string form — the same rule the Protobuf binding uses for
     * locators: integers render as canonical decimal (signed, no leading zeros), booleans as
     * {@code true}/{@code false}, strings pass through unchanged. Everything else is rejected: a map key of
     * any other shape cannot be rendered unambiguously and is the caller's conversion failure to report.
     *
     * @param key the key, already converted to the model (never null)
     * @return the canonical string form of the key
     * @throws IllegalArgumentException if {@code key} is not {@link CheckValue.Int},
     *         {@link CheckValue.Uint}, {@link CheckValue.Bool} or {@link CheckValue.String}
     */
    public static String canonicalMapKey(CheckValue key) {
        return switch (key) {
            case CheckValue.Int i -> Long.toString(i.value());
            case CheckValue.Uint u -> u.value().toString();
            case CheckValue.Bool b -> Boolean.toString(b.value());
            case CheckValue.String s -> s.value();
            default -> throw new IllegalArgumentException(
                    "map keys must be Int, Uint, Bool or String, not " + key.getClass().getSimpleName());
        };
    }
}
