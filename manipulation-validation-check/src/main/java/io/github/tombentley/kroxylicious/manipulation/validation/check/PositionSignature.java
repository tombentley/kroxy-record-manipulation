/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

/**
 * The compile-time signature of a position, as seen by the check engine. One signature per distinct
 * position type a check may be compiled against; a match's runtime position signature selects the compiled
 * program that evaluates it.
 *
 * <p>{@link #UNTYPED} is the absence of a signature: the JSON binding's mode, where no position typing
 * exists — the predicate compiles against an untyped ({@code dyn}) environment and every position dispatches
 * to the single compiled program. It never results from {@link #of(CheckValue)}. Every other constant maps
 * to exactly one CEL simple type at compile time; {@link #DECIMAL} compiles as {@code double} and
 * {@link #DATE} as {@code timestamp} (midnight UTC) — the CEL language has neither a decimal nor a date
 * type. See the module README for the approximation rules.</p>
 */
public enum PositionSignature {

    NULL,
    BOOL,
    INT,
    UINT,
    DOUBLE,
    DECIMAL,
    STRING,
    BYTES,
    TIMESTAMP,
    DATE,
    MAP,
    LIST,
    UNTYPED;

    /**
     * The signature of a converted position's value.
     *
     * @param value the value (never null)
     * @return its signature; never {@link #UNTYPED}
     */
    public static PositionSignature of(CheckValue value) {
        return switch (value) {
            case CheckValue.Null ignored -> NULL;
            case CheckValue.Bool ignored -> BOOL;
            case CheckValue.Int ignored -> INT;
            case CheckValue.Uint ignored -> UINT;
            case CheckValue.Double ignored -> DOUBLE;
            case CheckValue.Decimal ignored -> DECIMAL;
            case CheckValue.String ignored -> STRING;
            case CheckValue.Bytes ignored -> BYTES;
            case CheckValue.Timestamp ignored -> TIMESTAMP;
            case CheckValue.Date ignored -> DATE;
            case CheckValue.List ignored -> LIST;
            case CheckValue.Map ignored -> MAP;
        };
    }
}
