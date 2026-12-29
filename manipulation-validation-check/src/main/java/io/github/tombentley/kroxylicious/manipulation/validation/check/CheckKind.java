/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;

/**
 * The closed {@code kind:} vocabulary of a check: the CEL simple type names ({@code bool, int, uint, double,
 * string, bytes, timestamp, null, map, list}) plus the {@code any} spelling of the catch-all. Closed means
 * closed: the first ten are the CEL specification's names, not ours — this vocabulary cannot grow without a
 * spec revision. {@code duration} is deliberately absent (no {@code CheckValue} kind; Protobuf Durations
 * convert to {@code {seconds, nanos}} maps).
 *
 * <p>{@code decimal} positions bind as {@code double} and {@code Date} positions as {@code timestamp}
 * (midnight UTC) — the documented CEL approximation — so {@link #DOUBLE} admits {@link PositionSignature#DECIMAL}
 * candidates and {@link #TIMESTAMP} admits {@link PositionSignature#DATE} candidates. {@code map}/{@code list} are
 * unparameterised. {@link #ANY} admits every concrete candidate signature and is the spelling of "I know this
 * position is unconstrained": specific sub-checks win, an {@code any} sub-check catches the rest (see
 * ADR 0026).</p>
 */
public enum CheckKind {

    BOOL,
    INT,
    UINT,
    DOUBLE,
    STRING,
    BYTES,
    TIMESTAMP,
    NULL,
    MAP,
    LIST,
    ANY;

    private static final Set<PositionSignature> BOOL_SIGS = sigs(PositionSignature.BOOL);
    private static final Set<PositionSignature> INT_SIGS = sigs(PositionSignature.INT);
    private static final Set<PositionSignature> UINT_SIGS = sigs(PositionSignature.UINT);
    private static final Set<PositionSignature> DOUBLE_SIGS = sigs(PositionSignature.DOUBLE, PositionSignature.DECIMAL);
    private static final Set<PositionSignature> STRING_SIGS = sigs(PositionSignature.STRING);
    private static final Set<PositionSignature> BYTES_SIGS = sigs(PositionSignature.BYTES);
    private static final Set<PositionSignature> TIMESTAMP_SIGS = sigs(PositionSignature.TIMESTAMP, PositionSignature.DATE);
    private static final Set<PositionSignature> NULL_SIGS = sigs(PositionSignature.NULL);
    private static final Set<PositionSignature> MAP_SIGS = sigs(PositionSignature.MAP);
    private static final Set<PositionSignature> LIST_SIGS = sigs(PositionSignature.LIST);
    private static final Set<PositionSignature> CONCRETE = Collections.unmodifiableSet(EnumSet.of(
            PositionSignature.NULL, PositionSignature.BOOL, PositionSignature.INT, PositionSignature.UINT,
            PositionSignature.DOUBLE, PositionSignature.DECIMAL, PositionSignature.STRING, PositionSignature.BYTES,
            PositionSignature.TIMESTAMP, PositionSignature.DATE, PositionSignature.MAP, PositionSignature.LIST));

    private static Set<PositionSignature> sigs(PositionSignature first, PositionSignature... rest) {
        return Collections.unmodifiableSet(EnumSet.of(first, rest));
    }

    /**
     * The complete set of position signatures this kind admits. {@link #ANY} admits every concrete candidate
     * signature ({@code UNTYPED} is a compile-environment fact of the untyped compilation, not a position
     * signature).
     * @return the admitted signatures; unmodifiable
     */
    public Set<PositionSignature> admittedSignatures() {
        return switch (this) {
            case BOOL -> BOOL_SIGS;
            case INT -> INT_SIGS;
            case UINT -> UINT_SIGS;
            case DOUBLE -> DOUBLE_SIGS;
            case STRING -> STRING_SIGS;
            case BYTES -> BYTES_SIGS;
            case TIMESTAMP -> TIMESTAMP_SIGS;
            case NULL -> NULL_SIGS;
            case MAP -> MAP_SIGS;
            case LIST -> LIST_SIGS;
            case ANY -> CONCRETE;
        };
    }

    /**
     * Whether this kind admits a position of the given signature.
     * @param signature the position signature (never null)
     * @return true when a position with that signature is in this kind's domain
     */
    public boolean admits(PositionSignature signature) {
        return admittedSignatures().contains(signature);
    }

    /**
     * The CEL simple-name spelling of this kind — exactly the token a configuration file carries.
     * {@link #ANY} spells {@code any}.
     * @return the lowercase token (never null)
     */
    public String token() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * Parses one configured kind token. The token is trimmed and lower-cased before matching; anything outside
     * the closed CEL-name set (including {@code duration}) is rejected with the complete list of legal tokens.
     * @param token the configured token (never null)
     * @return the kind (never null)
     * @throws IllegalArgumentException if {@code token} is not one of {@code bool, int, uint, double, string,
     *         bytes, timestamp, null, map, list, any}
     */
    public static CheckKind parse(String token) {
        if (token == null) {
            throw new NullPointerException("kind token must not be null");
        }
        String normalised = token.trim().toLowerCase(Locale.ROOT);
        for (CheckKind kind : values()) {
            if (kind.token().equals(normalised)) {
                return kind;
            }
        }
        throw new IllegalArgumentException(
                "kind '" + token + "' is not in the closed CEL-name set: bool, int, uint, double, string, bytes, "
                        + "timestamp, null, map, list, any");
    }
}
