/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The per-artifact compilation of one {@link ValidationEntry}: the check programs, keyed for dispatch, plus the
 * entry itself. Built once per registry artifact (per {@code (schemaId, flavor)}) at artifact-build time —
 * never per record.
 *
 * <p>Two shapes:</p>
 * <ul>
 *   <li>{@link #untyped(ValidationEntry)} — no position typing (the JSON binding); one program per sub-check,
 *       compiled against an untyped ({@code dyn}) environment; at evaluation the value's node class routes to
 *       the admitting sub-check (specific wins over the {@code any} catch-all; a node class no sub-check
 *       admits is skipped silently — the JSON ruling).</li>
 *   <li>{@link #typed(ValidationEntry, Set, PositionSignature)} — the typed path; the candidate set the schema
 *       in play enumerates must be <em>covered</em> by the entry's sub-check kinds (ADR 0026): every candidate
 *       resolves to exactly one sub-check (a specific admitted sub-check wins; the {@code any} catch-all takes
 *       the rest). Each candidate is compiled against the sub-check it routes to.</li>
 * </ul>
 *
 * <p><strong>Exhaustiveness.</strong> In the typed shape, every candidate signature admitted by the entry is
 * compiled — a candidate no sub-check admits, and a sub-check no candidate routes to, are both configuration
 * failures, reported together in one complete pass ({@link CheckCompileException}). Zero candidates is a
 * {@link ZeroCandidatePositionsException} — the artifact is poisoned, naming the entry. Strict, including on
 * schema drift; the only opt-out is the {@code kind: any} catch-all, and {@link #usesAnyCatchAll()} lets the
 * binding log its warning.</p>
 *
 * <p>At evaluation time, a position whose signature routes to nothing evaluates to {@link CheckOutcome#PASS}
 * — in the JSON shape that is the documented skip; in the typed shape it is unreachable (an accepted artifact
 * routed every candidate) and defensive only. The catch-all's message is the problem message for every position
 * it swallows; absence of a position is never a match ({@code minMatches}/{@code maxMatches} govern).</p>
 *
 * <p>Instances are immutable and thread-safe.</p>
 */
public final class CompiledValidation {

    private final ValidationEntry entry;
    private final boolean untyped;
    private final Map<ValidationSubCheck, CelCheck> bySubCheck; // untyped mode only; empty when typed
    private final Map<PositionSignature, CelCheck> bySignature; // typed mode only; empty when untyped

    private CompiledValidation(ValidationEntry entry,
                               boolean untyped,
                               Map<ValidationSubCheck, CelCheck> bySubCheck,
                               Map<PositionSignature, CelCheck> bySignature) {
        this.entry = entry;
        this.untyped = untyped;
        this.bySubCheck = bySubCheck;
        this.bySignature = bySignature;
    }

    /**
     * Compiles the entry without position typing (untyped {@code dyn} environment, {@code value} and
     * {@code this}). One program per sub-check; evaluation routes by node class.
     *
     * @param entry the entry to compile (never null)
     * @return the compiled validation (never null)
     * @throws CheckCompileException if any sub-check does not compile — one complete report across all sub-checks
     */
    public static CompiledValidation untyped(ValidationEntry entry) {
        if (entry == null) {
            throw new NullPointerException("entry must not be null");
        }
        Map<ValidationSubCheck, CelCheck> programs = new HashMap<>();
        List<String> issues = new ArrayList<>();
        for (int i = 0; i < entry.checks().size(); i++) {
            ValidationSubCheck subCheck = entry.checks().get(i);
            try {
                programs.put(subCheck,
                        CelCheck.compile(subCheck.check(), PositionSignature.UNTYPED, PositionSignature.UNTYPED));
            }
            catch (CheckCompileException e) {
                for (String issue : e.issues()) {
                    issues.add("sub-check at index " + i + " (" + kindsToken(subCheck) + "): " + issue);
                }
            }
        }
        if (!issues.isEmpty()) {
            throw new CheckCompileException(issues);
        }
        return new CompiledValidation(entry, true, Collections.unmodifiableMap(programs), Map.of());
    }

    /**
     * Compiles the entry once per candidate position signature the schema in play enumerates, routing each
     * candidate to exactly one sub-check.
     *
     * @param entry the entry to compile (never null)
     * @param candidates the candidate position signatures (never null; empty is a poisoned artifact — see below)
     * @param root the signature of the root document, binding {@code this} (never null)
     * @return the compiled validation (never null)
     * @throws ZeroCandidatePositionsException if {@code candidates} is empty — the path can never match, so the
     *         artifact is poisoned whatever the multiplicity
     * @throws CheckCompileException if any candidate is admitted by no sub-check, any sub-check is routed by no
     *         candidate, or any admitted sub-check fails to type-check — one complete report of every failure
     *         class found
     */
    public static CompiledValidation typed(ValidationEntry entry,
                                           Set<PositionSignature> candidates,
                                           PositionSignature root) {
        if (entry == null) {
            throw new NullPointerException("entry must not be null");
        }
        if (candidates == null) {
            throw new NullPointerException("candidates must not be null");
        }
        if (candidates.isEmpty()) {
            throw new ZeroCandidatePositionsException(entry.path(), entry.code());
        }
        Map<PositionSignature, CelCheck> compiled = new EnumMap<>(PositionSignature.class);
        Map<ValidationSubCheck, Integer> indexBySubCheck = new java.util.IdentityHashMap<>();
        for (int i = 0; i < entry.checks().size(); i++) {
            indexBySubCheck.put(entry.checks().get(i), i);
        }
        int[] routedTo = new int[entry.checks().size()];
        List<String> issues = new ArrayList<>();
        for (PositionSignature signature : candidates) {
            ValidationSubCheck subCheck = entry.route(signature);
            if (subCheck == null) {
                issues.add("candidate signature " + signature + " is admitted by no sub-check (entry '"
                        + entry.path() + "', code '" + entry.code() + "') — cover every candidate, or use a "
                        + "'kind: any' catch-all");
                continue;
            }
            int index = indexBySubCheck.get(subCheck);
            routedTo[index]++;
            try {
                compiled.put(signature, CelCheck.compile(subCheck.check(), signature, root));
            }
            catch (CheckCompileException e) {
                for (String issue : e.issues()) {
                    issues.add("sub-check at index " + index + " (" + kindsToken(subCheck) + "): " + issue);
                }
            }
        }
        for (int i = 0; i < entry.checks().size(); i++) {
            if (routedTo[i] == 0) {
                ValidationSubCheck subCheck = entry.checks().get(i);
                issues.add("sub-check at index " + i + " (" + kindsToken(subCheck) + ") is admitted by no candidate "
                        + "under the schema (entry '" + entry.path() + "', code '" + entry.code() + "') — a check "
                        + "that can never fire is a configuration failure");
            }
        }
        if (!issues.isEmpty()) {
            throw new CheckCompileException(issues);
        }
        return new CompiledValidation(entry, false, Map.of(), Map.copyOf(compiled));
    }

    private static String kindsToken(ValidationSubCheck subCheck) {
        StringBuilder out = new StringBuilder("kind: [");
        boolean first = true;
        for (CheckKind kind : subCheck.kinds()) {
            if (!first) {
                out.append(", ");
            }
            out.append(kind.token());
            first = false;
        }
        return out.append(']').toString();
    }

    /**
     * The entry this compilation belongs to.
     * @return the entry (never null)
     */
    public ValidationEntry entry() {
        return entry;
    }

    /**
     * Whether the entry's cardinality requirement is violated by {@code matchCount} matches.
     * @param matchCount matches selected in the member under check ({@code >= 0})
     * @return true when the count violates the entry's multiplicity
     */
    public boolean cardinalityFailed(long matchCount) {
        return entry.cardinalityFailed(matchCount);
    }

    /**
     * Whether the check is due for this entry — false exactly when the minimum-cardinality rule fired.
     * @param matchCount matches selected in the member under check ({@code >= 0})
     * @return true when the check should run for the matched positions
     */
    public boolean checkDue(long matchCount) {
        return entry.checkDue(matchCount);
    }

    /**
     * Whether the entry uses the {@code kind: any} catch-all — bindings log a warning per artifact build for
     * which this is true (the only opt-out from exhaustiveness; ADR 0026).
     * @return true when some sub-check is the catch-all
     */
    public boolean usesAnyCatchAll() {
        return entry.hasAnyCatchAll();
    }

    /**
     * The sub-check a value routes to, or {@code null} when no sub-check admits it — in the JSON shape that is
     * the documented skip; in the typed shape it is unreachable for accepted artifacts. Specific sub-checks win
     * over the catch-all.
     * @param value the converted position value (never null)
     * @return the routed sub-check, or null when nothing admits the value's class
     */
    public @Nullable ValidationSubCheck route(CheckValue value) {
        if (value == null) {
            throw new NullPointerException("value must not be null");
        }
        return entry.route(PositionSignature.of(value));
    }

    /**
     * Evaluates the compiled sub-check routed for one matched position.
     *
     * <p>A value no sub-check admits (the JSON node-class filter; unreachable in the typed shape) evaluates to
     * {@link CheckOutcome#PASS} — never checked, never a problem — while the caller still counts it toward the
     * entry's match set ({@code minMatches}/{@code maxMatches} apply across all branches).</p>
     *
     * @param context the matched position (never null)
     * @return the outcome (never null)
     */
    public CheckOutcome evaluate(CheckContext context) {
        if (context == null) {
            throw new NullPointerException("context must not be null");
        }
        PositionSignature signature = PositionSignature.of(context.value());
        ValidationSubCheck subCheck = entry.route(signature);
        if (subCheck == null) {
            // JSON node-class filter: skipped by the entry. No problem; the caller counts it for cardinality.
            return CheckOutcome.PASS;
        }
        CelCheck program = untyped ? bySubCheck.get(subCheck) : bySignature.get(signature);
        if (program == null) {
            // Unreachable in the typed shape (routing is decided at artifact build and the programs exist);
            // defensive only.
            return CheckOutcome.PASS;
        }
        return program.check(context);
    }
}
