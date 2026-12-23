/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The per-artifact compilation of one {@link ValidationEntry}: the check programs, keyed by the position
 * signature they were compiled against, plus the entry itself. Built once per registry artifact (per
 * {@code (schemaId, flavor)}) at artifact-build time — never per record.
 *
 * <p>Two shapes:</p>
 * <ul>
 *   <li>{@link #untyped(ValidationEntry)} — no position typing (the JSON binding); one program compiled
 *       against an untyped ({@code dyn}) environment; every position dispatches to it.</li>
 *   <li>{@link #typed(ValidationEntry, Set, PositionSignature)} — the typed path; the entry is compiled once
 *       per candidate position signature the schema in play enumerates. Zero candidates is a
 *       {@link ZeroCandidatePositionsException} — the artifact is poisoned, naming the entry.</li>
 * </ul>
 *
 * <p><strong>Per-branch rule.</strong> Compilation is per candidate signature, independently. A candidate the
 * predicate cannot type-check against is <em>uncheckable for this entry</em> and is silently excluded from
 * the compiled set — the union/oneof rule: for {@code ["null","string"]} with a string-typed predicate the
 * string branch is checked, the null branch is not, and artifact poisoning does not false-positive on it.
 * If <em>no</em> candidate compiles, the entry is a configuration failure: {@link CheckCompileException}
 * carries every issue from every candidate. The excluded candidates are visible via
 * {@link #droppedCandidates()} for the warning a binding may log; excluding a candidate is never an error
 * in itself.</p>
 *
 * <p>At evaluation time, a position whose signature is not in the compiled set is an uncheckable branch for
 * the entry: it evaluates to {@link CheckOutcome#PASS} — it is never checked, it is never a problem — while
 * its caller still counts it toward the entry's match set ({@code minMatches}/{@code maxMatches} apply
 * across all branches). Instances are immutable and thread-safe.</p>
 */
public final class CompiledValidation {

    private final ValidationEntry entry;
    @Nullable
    private final CelCheck untyped; // null when typed
    private final Map<PositionSignature, CelCheck> bySignature; // empty when untyped
    private final Set<PositionSignature> dropped; // candidates the predicate cannot type-check against

    private CompiledValidation(ValidationEntry entry,
                               @Nullable CelCheck untyped,
                               Map<PositionSignature, CelCheck> bySignature,
                               Set<PositionSignature> dropped) {
        this.entry = entry;
        this.untyped = untyped;
        this.bySignature = bySignature;
        this.dropped = dropped;
    }

    /**
     * Compiles the entry without position typing (untyped {@code dyn} environment, {@code value} and
     * {@code this}).
     *
     * @param entry the entry to compile (never null)
     * @return the compiled validation (never null)
     * @throws CheckCompileException if the check does not compile — a configuration failure naming the issues
     */
    public static CompiledValidation untyped(ValidationEntry entry) {
        if (entry == null) {
            throw new NullPointerException("entry must not be null");
        }
        return new CompiledValidation(entry,
                CelCheck.compile(entry.check(), PositionSignature.UNTYPED, PositionSignature.UNTYPED),
                Map.of(),
                Set.of());
    }

    /**
     * Compiles the entry once per candidate position signature the schema in play enumerates.
     *
     * @param entry the entry to compile (never null)
     * @param candidates the candidate position signatures (never null; empty is a poisoned artifact — see below)
     * @param root the signature of the root document, binding {@code this} (never null)
     * @return the compiled validation (never null)
     * @throws ZeroCandidatePositionsException if {@code candidates} is empty — the path can never match, so the
     *         artifact is poisoned whatever the multiplicity
     * @throws CheckCompileException if the check compiles against no candidate signature at all — carries
     *         every issue from every failing candidate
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
        // Per-branch rule: each candidate compiles independently; the predicate keeping at least one
        // signature is enough — the others are uncheckable branches for this entry, never an error.
        Map<PositionSignature, CelCheck> compiled = new EnumMap<>(PositionSignature.class);
        Set<PositionSignature> dropped = EnumSet.noneOf(PositionSignature.class);
        List<String> issues = new ArrayList<>();
        for (PositionSignature signature : candidates) {
            try {
                compiled.put(signature, CelCheck.compile(entry.check(), signature, root));
            }
            catch (CheckCompileException e) {
                issues.addAll(e.issues());
                dropped.add(signature);
            }
        }
        if (compiled.isEmpty()) {
            // Not one branch can hold the predicate — a configuration failure, with the complete report.
            throw new CheckCompileException(issues);
        }
        return new CompiledValidation(entry, null, Map.copyOf(compiled), Set.copyOf(dropped));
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
     * The candidate signatures excluded at artifact build because the predicate could not type-check against
     * them — positions there are uncheckable for this entry (the union/oneof rule). Bindings that want to
     * log a warning (e.g. an enum position whose only materialisation the predicate cannot bind to) read
     * this. The issues are never names of values; they are source locations and types.
     *
     * @return the dropped candidate signatures; unmodifiable (never null; empty for the untyped shape)
     */
    public Set<PositionSignature> droppedCandidates() {
        return Set.copyOf(dropped);
    }

    /**
     * Evaluates the compiled check against one matched position.
     *
     * <p>An untyped compilation evaluates every position. A typed compilation dispatches on the position's
     * signature; a position whose signature is not in the compiled set is an uncheckable branch for the
     * entry (dropped at artifact build) and evaluates to {@link CheckOutcome#PASS} — never checked, never a
     * problem — while the caller still counts it toward the entry's match set.</p>
     *
     * @param context the matched position (never null)
     * @return the outcome (never null)
     */
    public CheckOutcome evaluate(CheckContext context) {
        if (context == null) {
            throw new NullPointerException("context must not be null");
        }
        if (untyped != null) {
            return untyped.check(context);
        }
        CelCheck check = bySignature.get(PositionSignature.of(context.value()));
        if (check == null) {
            // Uncheckable branch for this entry (excluded at artifact build). No problem; the caller's
            // match-set count covers it for cardinality purposes.
            return CheckOutcome.PASS;
        }
        return check.check(context);
    }
}
