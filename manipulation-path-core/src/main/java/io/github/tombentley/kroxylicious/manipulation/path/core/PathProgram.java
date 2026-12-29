/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.path.core;

import java.util.List;
import java.util.Objects;

/**
 * A compiled selector. Produced once, at plugin-configuration time, and shared for the lifetime of the
 * plugin instance — {@code PathProgram} is immutable and thread-safe, and compilation allocates nothing the
 * shared program retains beyond its segments and the accept-all {@link PositionPredicate}.
 *
 * <p>Two spellings are accepted, both naming positions:</p>
 * <ul>
 *   <li>a selector beginning with {@code $} — RFC 9535-flavoured, whitespace-insignificant:
 *       {@code $}, {@code $.card.number}, {@code $..cvv}, {@code $.a[*].b}, {@code $['a b']},
 *       {@code $.a[0]};</li>
 *   <li>an RFC 6901 pointer beginning with {@code /} — raw locator text, whitespace significant:
 *       {@code /card/number} names exactly the positions {@code card} then {@code number}. A canonical
 *       decimal token is an index; every other token is a name (escaped {@code ~0}/{@code ~1}).</li>
 * </ul>
 * <p>The empty string is rejected; {@code #} is rejected anywhere in the input — the {@code #number} family of
 * segments is reserved and no name spelling claims it in this version. Whitespace inside a quoted name or a
 * pointer token is significant and passes through unmodified.</p>
 *
 * <p>The program carries a never-null {@link PositionPredicate}; in this version it accepts every candidate
 * position and no configuration can change that. Bindings consult it before delivering a {@link Match}.</p>
 */
public final class PathProgram {

    private final String source;
    private final List<Segment> segments;
    private final PositionPredicate predicate;

    private PathProgram(String source, List<Segment> segments, PositionPredicate predicate) {
        this.source = source;
        this.segments = List.copyOf(segments);
        this.predicate = predicate;
    }

    /**
     * Compiles a selector or RFC 6901 pointer.
     *
     * @param source the configuration text to compile; must not be null
     * @return the compiled program; never null
     * @throws PathCompileException if the input is neither a valid selector nor a valid pointer
     */
    public static PathProgram compile(String source) {
        Objects.requireNonNull(source, "source");
        return PathCompiler.compile(source);
    }

    /**
     * Creates a program over already-validated segments. Package-private: the grammar is owned by
     * {@link PathCompiler}.
     */
    static PathProgram of(String source, List<Segment> segments) {
        return new PathProgram(source, segments, PositionPredicates.ACCEPT_ALL);
    }

    /**
     * The compiled segment sequence, in evaluation order. A program matching the root value alone has no
     * segments.
     *
     * @return the segments; unmodifiable, never null
     */
    public List<Segment> segments() {
        return segments;
    }

    /**
     * The predicate bindings consult before delivering a {@link Match}. Never null; accepts everything in this
     * version.
     *
     * @return the predicate carried by this program
     */
    public PositionPredicate predicate() {
        return predicate;
    }

    /**
     * The configuration text this program was compiled from.
     *
     * @return the original selector or pointer, unmodified
     */
    public String source() {
        return source;
    }

    /**
     * The canonical selector for this program — every program emits text that compiles to the same segments.
     * The root program emits {@code "$"}; indices emit as {@code [n]}; names whose shorthand spelling would be
     * ambiguous emit bracket-quoted with escaping.
     *
     * @return the canonical selector; never null
     */
    public String emit() {
        return PathCompiler.emit(segments);
    }

    @Override
    public String toString() {
        return emit();
    }
}
