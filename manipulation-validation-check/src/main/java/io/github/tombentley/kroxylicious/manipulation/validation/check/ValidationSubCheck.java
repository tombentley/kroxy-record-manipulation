/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

/**
 * One sub-check of a {@link ValidationEntry}: the position kinds it applies to, the boolean predicate, and the
 * static operator-facing message a failure reports. An entry carries a non-empty list of sub-checks sharing the
 * path, the code and the multiplicity; each matched position is routed to exactly one of them (ADR 0026).
 *
 * <p>{@code kinds} is a non-empty set drawn from the closed CEL-name vocabulary ({@link CheckKind}) — a scalar
 * {@code kind: string} and a list {@code kind: [int, uint]} both bind here. It is required; there is no
 * default. A set containing {@link CheckKind#ANY} collapses to the catch-all ({@link CheckKind#ANY}): the configuration
 * spelling {@code kind: any}, the way one declares "I know this position is unconstrained". Specific
 * sub-checks win over an {@code any} sub-check; the catch-all takes whatever no specific sub-check claims.</p>
 *
 * <p>{@code check} is the check source in the engine's language (CEL in this release), capped at
 * {@value #MAX_CHECK_SOURCE_BYTES} UTF-8 bytes — the expression budget that, together with RE2-backed regex
 * and structural termination, bounds per-position work. {@code message} is the static operator-facing failure
 * text, verbatim in every problem this sub-check produces — it never contains payload content and the engine
 * cannot influence it.</p>
 */
public record ValidationSubCheck(Set<CheckKind> kinds, String check, String message) {

    /**
     * The maximum size of the check source of one sub-check, in UTF-8 bytes.
     */
    public static final int MAX_CHECK_SOURCE_BYTES = 4096;

    /**
     * Validates the sub-check.
     * @param kinds the admitted position kinds (never null, not empty; a set containing {@link CheckKind#ANY}
     *              collapses to {@code ANY})
     * @param check the check source (never null, not blank, at most {@value #MAX_CHECK_SOURCE_BYTES} UTF-8 bytes)
     * @param message the static failure message (never null, not blank)
     * @throws NullPointerException if {@code kinds}, {@code check} or {@code message} is null
     * @throws IllegalArgumentException if a bound is violated or a string is blank
     */
    public ValidationSubCheck {
        Objects.requireNonNull(kinds, "kinds must not be null");
        Objects.requireNonNull(check, "check must not be null");
        Objects.requireNonNull(message, "message must not be null");
        if (kinds.isEmpty()) {
            throw new IllegalArgumentException("kinds must not be empty — kind is required, no default; "
                    + "spell 'any' for an unconstrained position");
        }
        EnumSet<CheckKind> normalised = EnumSet.noneOf(CheckKind.class);
        for (CheckKind kind : kinds) {
            if (kind == null) {
                throw new NullPointerException("kinds must not contain null");
            }
            normalised.add(kind);
        }
        // Set semantics: ANY absorbs the specificity — the set is the catch-all.
        kinds = normalised.contains(CheckKind.ANY)
                ? Collections.unmodifiableSet(EnumSet.of(CheckKind.ANY))
                : Collections.unmodifiableSet(normalised);
        if (check.isBlank()) {
            throw new IllegalArgumentException("check must not be blank");
        }
        if (message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }
        byte[] checkBytes = check.getBytes(StandardCharsets.UTF_8);
        if (checkBytes.length > MAX_CHECK_SOURCE_BYTES) {
            throw new IllegalArgumentException(
                    "check exceeds the " + MAX_CHECK_SOURCE_BYTES + "-byte source cap: " + checkBytes.length + " bytes");
        }
    }

    /**
     * The complete set of position signatures this sub-check admits — the union over its kinds.
     * @return the admitted signatures; unmodifiable (never null)
     */
    public Set<PositionSignature> admittedSignatures() {
        EnumSet<PositionSignature> admitted = EnumSet.noneOf(PositionSignature.class);
        for (CheckKind kind : kinds) {
            admitted.addAll(kind.admittedSignatures());
        }
        return Collections.unmodifiableSet(admitted);
    }

    /**
     * Whether this sub-check admits a position of the given signature.
     * @param signature the position signature (never null)
     * @return true when a position with that signature is in this sub-check's domain
     */
    public boolean admits(PositionSignature signature) {
        for (CheckKind kind : kinds) {
            if (kind.admits(signature)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether this is the catch-all ({@code kind: any}) sub-check — the fallback that takes whatever no
     * specific sub-check claims.
     * @return true when kinds contains {@link CheckKind#ANY}
     */
    public boolean isCatchAll() {
        return kinds.contains(CheckKind.ANY);
    }

    /**
     * Parses a configured kind list into a sub-check. A scalar {@code kind:} is a one-element list at the
     * configuration layer; this method takes the already-collected tokens. The tokens are parsed by
     * {@link CheckKind#parse(String)} — anything outside the closed CEL-name set is rejected there.
     * @param kindTokens the configured kind tokens (never null, not empty)
     * @param check the check source (never null)
     * @param message the static failure message (never null)
     * @return the sub-check (never null)
     * @throws IllegalArgumentException on an unknown kind or an empty token list, or a bound violation
     */
    public static ValidationSubCheck of(Collection<String> kindTokens, String check, String message) {
        if (kindTokens == null) {
            throw new NullPointerException("kindTokens must not be null");
        }
        EnumSet<CheckKind> kinds = EnumSet.noneOf(CheckKind.class);
        for (String token : kindTokens) {
            kinds.add(CheckKind.parse(token));
        }
        if (kinds.isEmpty()) {
            throw new IllegalArgumentException("kind must not be empty — it is required, no default; "
                    + "spell 'any' for an unconstrained position");
        }
        return new ValidationSubCheck(kinds, check, message);
    }
}
