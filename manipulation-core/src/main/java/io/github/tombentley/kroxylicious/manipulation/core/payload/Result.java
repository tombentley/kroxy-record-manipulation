/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * The outcome of one payload-scope stage: one of the three cases below. This type is sealed; the permitted
 * subtypes are fixed, so exhaustive pattern matching without a default arm is safe.
 *
 * <p>Presence is the payload's own structure ({@link Payload.Null}, {@link Payload.Empty}, and the byte-carrying
 * cases); validity and disposition are this type's currency, and never enter the {@code Payload} hierarchy.</p>
 *
 * <ul>
 *   <li>{@link Value} — success: the member's post-stage payload. A {@code Value} whose root is the stage's
 *       argument returned reference-identical means "no change"; for a {@link Payload.Null} argument that is the
 *       passthrough default, and the record goes on unchanged.</li>
 *   <li>{@link Problems} — the member failed, as data: a non-empty, bounded list of {@link ValidationProblem}s.
 *       The list is defensive-copied at construction and capped at {@link ParseOptions#MAX_PROBLEMS} — the
 *       absolute ceiling; a caller handing in more gets the first {@code MAX_PROBLEMS} in encounter order
 *       (artifacts sort by (locator, code) before constructing, so the cap is deterministic there).
 *       Not an exception, but the bridging machinery maps it to a permanent, stage-attributed failure exactly as
 *       it maps a thrown {@link io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException}.
 *       A stage signals permanent vs temporary failure by throwing; {@code Problems} is the channel for
 *       parse-and-check artifacts.</li>
 *   <li>{@link Clear} — "ensure the targeted member is absent": key → the member ends absent ({@code RecordEdit.clearKey()}),
 *       value → a tombstone ({@code RecordEdit.clearValue()}), header target → every occurrence with the targeted
 *       name is removed, valued and null-valued. Not an error, not attributed, no metric label of its own; it
 *       short-circuits the rest of a {@code Chain}. Never produced by parsers.</li>
 * </ul>
 *
 * @param <T> the payload type in play; always {@link Payload} in this SPI
 */
public sealed interface Result<T> permits Result.Value, Result.Problems, Result.Clear {

    /**
     * Returns a {@link Value} carrying the given root.
     * @param root the payload (never null)
     * @param <T> the payload type
     * @return the value result
     */
    static <T> Value<T> value(T root) {
        return new Value<>(root);
    }

    /**
     * Returns a {@link Problems} carrying the given problems.
     * @param problems the problems found (never null, never empty; capped at {@link ParseOptions#MAX_PROBLEMS})
     * @param <T> the payload type
     * @return the problems result
     */
    static <T> Problems<T> problems(List<ValidationProblem> problems) {
        return new Problems<>(problems);
    }

    /**
     * Returns the shared {@link Clear} instance: "ensure the targeted member is absent".
     * @param <T> the payload type
     * @return the clear result
     */
    static <T> Clear<T> clear() {
        @SuppressWarnings("unchecked")
        Clear<T> clear = (Clear<T>) Clear.INSTANCE;
        return clear;
    }

    /**
     * The success case: the member's post-stage payload. {@code root} is never null. {@code toString} prints
     * no content, only the root's type (or the root itself for {@link Payload} roots, whose own {@code toString}
     * prints no content), so payload-derived bytes never reach logs through this type.
     * @param root the payload (never null)
     * @param <T> the payload type
     */
    record Value<T>(T root) implements Result<T> {

        /**
         * Rejects a null root.
         * @param root the payload (never null)
         */
        public Value {
            Objects.requireNonNull(root, "root must not be null");
        }

        @Override
        public String toString() {
            return root instanceof Payload ? "Result.Value[" + root + "]"
                    : "Result.Value[" + root.getClass().getSimpleName() + "]";
        }
    }

    /**
     * The failure-as-data case: one or more problems with the member's payload. The list is defensive-copied at
     * construction and capped at {@link ParseOptions#MAX_PROBLEMS} (the absolute ceiling), keeping the first in
     * encounter order — artifacts sort by (locator, code) before constructing, so the cap is deterministic. It is
     * never empty — a result with no problems is a {@link Value}. The bridging machinery maps this to a permanent,
     * stage-attributed failure; a {@code Problems} outcome is never temporary, never a client retry signal, and
     * never a no-op.
     * @param problems the problems found (never null, never empty; defensively copied; capped at {@link ParseOptions#MAX_PROBLEMS})
     * @param <T> the payload type
     */
    record Problems<T>(List<ValidationProblem> problems) implements Result<T> {

        /**
         * Rejects nulls and the empty list; defensive-copies the list and caps it at {@link ParseOptions#MAX_PROBLEMS}.
         * @param problems the problems found (never null, never empty)
         */
        public Problems {
            Objects.requireNonNull(problems, "problems must not be null");
            List<ValidationProblem> copy = List.copyOf(problems);
            if (copy.isEmpty()) {
                throw new IllegalArgumentException("problems must not be empty; a result with no problems is a Result.Value");
            }
            if (copy.size() > ParseOptions.MAX_PROBLEMS) {
                copy = List.copyOf(copy.subList(0, ParseOptions.MAX_PROBLEMS));
            }
            problems = copy;
        }

        @Override
        public String toString() {
            return problems.stream().map(ValidationProblem::toString)
                    .collect(Collectors.joining("; ", "Result.Problems[", "]"));
        }
    }

    /**
     * The "ensure the targeted member is absent" case. Not an error: it carries no data, is not attributed to a
     * stage, fails nothing, and has no metric label of its own. A {@code Chain} short-circuits the remaining steps
     * when a child produces it; the bridging machinery maps it kind-aware — {@code RecordEdit.clearKey()} /
     * {@code RecordEdit.clearValue()} for the key/value members, {@code HeaderEdits.removeAll(name)} (valued and
     * null-valued occurrences) for a header target.
     *
     * <p>Never produced by parsers. Construct via {@link #clear()}; the type is a singleton.</p>
     * @param <T> the payload type
     */
    final class Clear<T> implements Result<T> {

        static final Clear<?> INSTANCE = new Clear<>();

        private Clear() {
        }

        @Override
        public String toString() {
            return "Result.Clear";
        }
    }
}
