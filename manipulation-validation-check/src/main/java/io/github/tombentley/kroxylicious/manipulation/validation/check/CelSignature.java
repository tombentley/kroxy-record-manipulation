/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;

/**
 * The CEL types the compile environment declares for {@code value} and {@code this}.
 * {@link PositionSignature#DECIMAL} compiles as {@code double} and {@link PositionSignature#DATE} as
 * {@code timestamp} — CEL has neither a decimal nor a date type. {@link PositionSignature#MAP} and
 * {@link PositionSignature#LIST} compile as {@code map<string, dyn>} and {@code list(dyn)};
 * {@link PositionSignature#UNTYPED} as {@code dyn}.
 */
final class CelSignature {

    private CelSignature() {
    }

    static CelType valueType(PositionSignature signature) {
        return switch (signature) {
            case NULL -> SimpleType.NULL_TYPE;
            case BOOL -> SimpleType.BOOL;
            case INT -> SimpleType.INT;
            case UINT -> SimpleType.UINT;
            case DOUBLE, DECIMAL -> SimpleType.DOUBLE;
            case STRING -> SimpleType.STRING;
            case BYTES -> SimpleType.BYTES;
            case TIMESTAMP, DATE -> SimpleType.TIMESTAMP;
            case MAP -> MapType.create(SimpleType.STRING, SimpleType.DYN);
            case LIST -> ListType.create(SimpleType.DYN);
            case UNTYPED -> SimpleType.DYN;
        };
    }

    /**
     * The type of the {@code this} binding: the whole document as a nested map when the root is a map,
     * a list when it is a list, and {@code dyn} otherwise — {@code dyn} whenever the root signature carries no
     * shape (UNTYPED) — the typed map/list shapes are checked against the converted model at eval time.
     */
    static CelType documentType(PositionSignature root) {
        return switch (root) {
            case MAP -> MapType.create(SimpleType.STRING, SimpleType.DYN);
            case LIST -> ListType.create(SimpleType.DYN);
            default -> SimpleType.DYN;
        };
    }
}
