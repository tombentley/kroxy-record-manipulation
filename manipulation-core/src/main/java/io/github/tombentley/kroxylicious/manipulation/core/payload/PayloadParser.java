/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;

/**
 * The head operation of a payload-scope pipeline: parse and check, in one object. Validation <em>is</em>
 * parsing — "parse, don't validate" applied to the pipeline head — and every stage behind this one is an
 * ordinary {@link PayloadTransform}. What a format compiler produces is a {@code PayloadParser} for its
 * flavor; there is no separate conformance class, and no validation divorced from parsing.
 *
 * <p>The contract:</p>
 * <ul>
 *   <li><b>Non-conformance is data, never an exception.</b> A non-conforming payload yields
 *       {@link Result.Problems}. Implementations must not throw for a payload that fails to parse or fails the
 *       check, whatever the reason — malformed bytes, a schema mismatch, a violation of a configured format
 *       limit. A {@code RuntimeException} or {@code StackOverflowError} escaping {@code parse()} anyway is a
 *       bug, and callers map it to a permanent, step-attributed failure; this type does not define that
 *       mapping, it only permits its treatment as permanent.</li>
 *   <li><b>At most {@code options.maxProblems()} problems</b> are returned, bounded by
 *       {@link ParseOptions#MAX_PROBLEMS}. A full list may mean more exist — {@code Problems} caps retention,
 *       not peak allocation inside the parser. Problems must be sorted by {@code (locator, code)} and
 *       truncated to {@code options.maxProblems()}, so the reported set is deterministic for a given input and
 *       options.</li>
 *   <li><b>Never {@link Result.Clear}.</b> Clearing a member is a pipeline decision made by a stage; a parser
 *       has nothing to say about member presence. Implementations must never return {@code Clear}.</li>
 *   <li><b>Never null</b> — every input is non-null: the buffer and the options. The buffer is not modified,
 *       and is not retained after the call; its remaining content is the payload parsed.</li>
 *   <li><b>Presence is out of scope.</b> A parser chews on bytes; presence is the {@link Payload} cases' job.
 *       A pipeline case-splits before invoking a parser (an absent member is not parsed at all), or decides
 *       zero bytes are not conformant by giving the parser an empty buffer — both are pipeline decisions, not
 *       this contract's.</li>
 *   <li><b>Message content.</b> Implementations should synthesize problem messages from the constraint that
 *       failed and a static description of it — never relay the underlying validator's or decoder's message
 *       text, which routinely embeds payload content (literal token values; property names; discriminator
 *       values). {@code code} is a token (e.g. the failing keyword), never a metrics label. The {@code locator}
 *       is the irreducible payload-derived component — an RFC 6901 path carries property names — bounded
 *       and escaped by {@link ValidationProblem}; nothing else payload-derived may appear.</li>
 *   <li><b>Thread-safety.</b> Artifacts are built at fetch or configure time and shared across records and
 *       threads; implementations must be thread-safe and must not carry per-call mutable state.</li>
 * </ul>
 *
 * <p>{@code code} values in the returned problems are tokens for logs and attribution — never metric labels —
 * and {@code locator} values are opaque to the engine (RFC 6901 for JSON, {@code /} for Avro).</p>
 *
 * @param <T> the type of the parsed artifact the parser produces (e.g. a Jackson {@code JsonNode}, a
 *            generic Avro datum tree). The parser's owning module names the concrete type
 */
public interface PayloadParser<T> {

    /**
     * Parses the buffer's remaining content, checking it against the parser's rules.
     * @param buffer the payload bytes (never null; not modified; not retained; its remaining content is parsed)
     * @param options how to parse (never null)
     * @return {@link Result.Value} carrying the parsed artifact, or {@link Result.Problems} with at most
     *         {@code options.maxProblems()} problems sorted by (locator, code); never {@link Result.Clear};
     *         never null
     */
    Result<T> parse(ByteBuffer buffer, ParseOptions options);
}
