/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

/**
 * A {@link PayloadParser} that can also validate an <em>already-materialised tree</em> — the carried tree a
 * read step produced — without re-parsing it from bytes. The format modules' validating compilers produce
 * artifacts implementing this interface; a payload pipeline that parsed a member once at its head
 * ({@code SchemaResolution → ReadAvro/ReadJson → …}) validates the carried tree through it as many times as
 * needed at no additional parse cost.
 *
 * <p>The contract extends {@link PayloadParser} unchanged; this interface adds one method with the same
 * rules applied to a tree instead of bytes:</p>
 * <ul>
 *   <li><b>Non-conformance is data, never an exception.</b> A non-conforming tree yields
 *       {@link Result.Problems}. Implementations must not throw for a tree that fails the check, whatever the
 *       reason — a {@code RuntimeException} or {@code StackOverflowError} escaping {@code validate()} anyway
 *       is a bug, and callers map it to a permanent, step-attributed failure.</li>
 *   <li><b>At most {@code options.maxProblems()} problems</b> are returned, sorted by {@code (locator, code)}
 *       and truncated, so the reported set is deterministic for a given input and options. Problems carry a
 *       {@code code} token and a bounded, escaped {@code locator} — never validator message text, never
 *       payload content beyond the locator.</li>
 *   <li><b>Never {@link Result.Clear}.</b> Clearing a member is a pipeline decision made by a stage; a parser
 *       has nothing to say about member presence. Implementations must never return {@code Clear}.</li>
 *   <li><b>Never null</b> — every input is non-null: the tree and the options.</li>
 *   <li><b>Thread-safety.</b> Artifacts are built at fetch or configure time and shared across records and
 *       threads; implementations must be thread-safe and must not carry per-call mutable state.</li>
 * </ul>
 *
 * <p>Implementations that can check bytes but not a tree must keep implementing only {@link PayloadParser};
 * a consumer requiring tree validation fails closed, naming the artifact, when the carried artifact does not
 * implement this interface.</p>
 *
 * @param <T> the type of the tree the parser validates (the same tree its {@link #parse} produces)
 */
public interface PayloadValidatingParser<T> extends PayloadParser<T> {

    /**
     * Validates an already-materialised tree against the parser's rules.
     *
     * <p>Only {@code options.maxProblems()} is consulted — no format limits apply to an already-materialised
     * tree (nothing is allocated proportionally to untrusted declared sizes; the tree itself is the bound).</p>
     * @param tree the tree to check (never null)
     * @param options the options (never null)
     * @return the validation outcome — {@link Result.Value} carrying the tree itself (untouched), or
     *         {@link Result.Problems}; never {@code Result.Clear}; never null
     */
    Result<T> validate(T tree, ParseOptions options);
}
