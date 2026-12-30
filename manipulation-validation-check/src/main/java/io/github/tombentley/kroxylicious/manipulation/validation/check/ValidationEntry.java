/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * One configured domain-validation entry: a selector, a non-empty list of sub-checks sharing the path, the code
 * and the match multiplicity — ADR 0026's nested form of {@code {path, code?, minMatches, maxMatches?,
 * checks: [{kind, check, message}]}}.
 *
 * <p>The selector is held as a compiled {@link PathProgram} — grammar errors are startup configuration
 * failures, never record-time failures. Construction is the only validation of the multiplicity and of the
 * sub-check structure: {@code minMatches} is required (no default); {@code maxMatches} is optional
 * ({@code null} = unbounded); both are non-negative and {@code maxMatches} may not be less than
 * {@code minMatches}. {@code maxMatches: 0} is legal and asserts absence.</p>
 *
 * <p>Properties of the sub-checks enforced here (ADR 0026):</p>
 * <ul>
 *   <li>at least one sub-check; the first sub-check's static message is the cardinality-failure message
 *       (the entry-level message convention);</li>
 *   <li>specific (non-{@link CheckKind#ANY}) sub-checks are pairwise disjoint: no position signature is
 *       admitted by two of them — an admitted candidate resolves to exactly one sub-check;</li>
 *   <li>at most one catch-all ({@code kind: any}) sub-check; it catches the candidates no specific sub-check
 *       admits, and it is admitted at artifact build by whatever remains (unreachable catch-all is a
 *       configuration failure there, not here).</li>
 * </ul>
 *
 * <p>{@code code} is a machine token for logs and {@code recordErrors}, never a metrics label; it defaults to
 * {@value #DEFAULT_CODE}.</p>
 */
public record ValidationEntry(PathProgram program,
                              List<ValidationSubCheck> checks,
                              String code,
                              long minMatches,
                              @Nullable Long maxMatches) {

    /**
     * The code an entry carries when none is configured.
     */
    public static final String DEFAULT_CODE = "domain-validation";

    /**
     * The maximum length of {@code code}, in UTF-16 units (mirrors the sink bound).
     */
    public static final int MAX_CODE_LENGTH = 64;

    /**
     * Validates the entry.
     * @param program the compiled selector (never null)
     * @param checks the sub-checks (never null, not empty; each element non-null; specific sub-checks pairwise
     *               disjoint; at most one {@code kind: any})
     * @param code the machine token; {@code null} selects {@value #DEFAULT_CODE} (not blank, at most
     *             {@value #MAX_CODE_LENGTH} UTF-16 units)
     * @param minMatches the required minimum match count ({@code >= 0})
     * @param maxMatches the optional maximum match count ({@code null} = unbounded; otherwise {@code >= minMatches})
     * @throws NullPointerException if {@code program} or {@code checks} is null, or a sub-check element is null
     * @throws IllegalArgumentException if a bound is violated or the sub-check structure is invalid
     */
    public ValidationEntry {
        Objects.requireNonNull(program, "program must not be null");
        Objects.requireNonNull(checks, "checks must not be null");
        if (checks.isEmpty()) {
            throw new IllegalArgumentException("checks must not be empty — an entry needs at least one sub-check");
        }
        List<ValidationSubCheck> defensive = List.copyOf(checks);
        for (ValidationSubCheck subCheck : defensive) {
            if (subCheck == null) {
                throw new NullPointerException("checks must not contain null");
            }
        }
        validateSubChecks(defensive);
        checks = defensive;
        code = code == null ? DEFAULT_CODE : code;
        if (code.isBlank()) {
            throw new IllegalArgumentException("code must not be blank");
        }
        if (code.length() > MAX_CODE_LENGTH) {
            throw new IllegalArgumentException("code exceeds " + MAX_CODE_LENGTH + " UTF-16 units: " + code.length());
        }
        if (minMatches < 0) {
            throw new IllegalArgumentException("minMatches must not be negative: " + minMatches);
        }
        if (maxMatches != null && maxMatches < minMatches) {
            throw new IllegalArgumentException(
                    "maxMatches (" + maxMatches + ") must not be less than minMatches (" + minMatches + ")");
        }
    }

    private static void validateSubChecks(List<ValidationSubCheck> checks) {
        int catchAlls = 0;
        List<IndexedAdmission> seen = new ArrayList<>();
        for (int i = 0; i < checks.size(); i++) {
            ValidationSubCheck subCheck = checks.get(i);
            if (subCheck.isCatchAll()) {
                catchAlls++;
                if (catchAlls > 1) {
                    throw new IllegalArgumentException("at most one 'kind: any' sub-check per entry; found a "
                            + "second one at index " + i);
                }
                continue; // the catch-all yields to every specific sub-check; disjointness does not apply
            }
            var admitted = subCheck.admittedSignatures();
            for (IndexedAdmission prior : seen) {
                var overlap = EnumSet.copyOf(admitted);
                overlap.retainAll(prior.admitted());
                if (!overlap.isEmpty()) {
                    throw new IllegalArgumentException(
                            "sub-checks at indexes " + prior.index() + " and " + i + " both admit position signatures "
                                    + overlap + " — within one entry, specific sub-check kind sets must be pairwise disjoint");
                }
            }
            seen.add(new IndexedAdmission(i, admitted));
        }
    }

    private record IndexedAdmission(int index, java.util.Set<PositionSignature> admitted) {}

    /**
     * The selector text this entry was compiled from — for error messages and diagnostics; never used to
     * evaluate anything.
     * @return the configured path text (never null)
     */
    public String path() {
        return program.source();
    }

    /**
     * Whether the entry carries a {@code kind: any} catch-all sub-check — the spelling of an unconstrained
     * position. Bindings log a warning per artifact build of an entry for which this is true.
     * @return true when some sub-check is the catch-all
     */
    public boolean hasAnyCatchAll() {
        for (ValidationSubCheck subCheck : checks) {
            if (subCheck.isCatchAll()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The routing: which sub-check a position with the given signature resolves to, or {@code null} when no
     * sub-check admits it (in the untyped JSON shape that is the documented skip; in the typed shape the
     * artifact build has already rejected such a configuration). A specific admitted sub-check always wins;
     * the catch-all takes the rest.
     * @param signature the position signature to route (never null)
     * @return the routed sub-check, or null when nothing admits the signature (never null for typed
     *         compilations of accepted artifacts)
     */
    public @Nullable ValidationSubCheck route(PositionSignature signature) {
        Objects.requireNonNull(signature, "signature must not be null");
        ValidationSubCheck catchAll = null;
        for (ValidationSubCheck subCheck : checks) {
            if (subCheck.isCatchAll()) {
                catchAll = subCheck; // at most one — enforced at construction
                continue;
            }
            if (subCheck.admits(signature)) {
                return subCheck; // disjointness — at most one specific sub-check admits
            }
        }
        return catchAll;
    }

    /**
     * Whether the entry's cardinality requirement is violated by {@code matchCount} matches.
     * @param matchCount the number of positions this entry selected in the member under check ({@code >= 0})
     * @return true when the count is below {@code minMatches} or above {@code maxMatches}
     */
    public boolean cardinalityFailed(long matchCount) {
        return matchCount < minMatches || (maxMatches != null && matchCount > maxMatches);
    }

    /**
     * Whether the check itself is due for this entry under {@code matchCount} matches — false exactly when
     * the minimum-cardinality rule fired (there is nothing to check, and no double report).
     * @param matchCount the number of positions this entry selected in the member under check ({@code >= 0})
     * @return true when {@code matchCount >= minMatches}
     */
    public boolean checkDue(long matchCount) {
        return matchCount >= minMatches;
    }
}
