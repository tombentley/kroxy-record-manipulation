/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.core.path.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.core.path.Segment;
import io.github.tombentley.kroxylicious.manipulation.core.path.Selector;

/**
 * The schema-enumeration mode of the Avro binding: decides, from the type graph of a compiled
 * {@link Schema} alone — no datum, no record bytes — whether a {@link PathProgram} could select at least one
 * position in <em>some</em> datum conforming to that schema.
 *
 * <p>A selector that enumerates zero candidate positions against a schema can never match any record under
 * that schema — the position it names does not exist. Callers compiling registry-served schemas use that
 * answer to fail loudly at artifact-build time instead of letting a dead selector silently forward records
 * untouched (a typo'd path, a field renamed or restructured by the producer). This class only computes the
 * answer; what a zero answer means — fail the artifact, fail the first record, fail at startup — is the
 * caller's policy, never this class's.</p>
 *
 * <p>The answer is <em>over-approximated, never under</em>: a program with candidates may still match
 * nothing in a given record (that is normal — a nullable position currently null, an empty array, an absent
 * map key), while a program with zero candidates can match nothing, ever. The rules, each erring toward
 * "candidate":</p>
 * <ul>
 *   <li>unions are explicit branch disjunctions — every branch is explored, no syntactically present branch
 *       is dropped, and a position existing in one branch is a candidate;</li>
 *   <li>an {@code Index} selector against an array is always a candidate — a conforming array may be any
 *       length, so every index is possible;</li>
 *   <li>a {@code Name} selector against a map is always a candidate — map keys are unbounded strings, so
 *       every name is a possible key;</li>
 *   <li>a {@code Wildcard} against a record is a candidate only if the record declares at least one field
 *       (a record with no fields has no positions to select), and always a candidate against arrays and
 *       maps, which may hold elements and entries;</li>
 *   <li>recursion terminates: the walk keeps a visited set of schemas (by identity — Avro resolves
 *       named-type references to one instance), so recursive and mutually recursive schemas enumerate
 *       finitely and positions reachable only through a cycle are found on the first visit;</li>
 *   <li>the program's {@code PositionPredicate} is ignored — a predicate can only reject positions at walk
 *       time, so ignoring it can only over-approximate.</li>
 * </ul>
 *
 * <p>Over-approximation is the accepted error direction: a truly dead selector is reported (zero
 * candidates), while a possibly-dead one (say, {@code $.a[999999]} against a short array, a map key no
 * producer ever writes, or a {@code ..} deep scan that reaches a map — any name is a possible key, so it
 * can never prove absence through one) is not flagged. Record-level absence is normal and is not what this
 * detects; this detects schema-level absence.</p>
 *
 * <p>The walk reads only the compiled schema; it never sees record bytes and never materialises a datum.
 * It is deterministic, stateless and thread-safe, and runs at artifact-build time, never per record.</p>
 */
public final class AvroSchemaEnumeration {

    private AvroSchemaEnumeration() {
    }

    /**
     * Whether any datum conforming to {@code schema} could have a position selected by {@code program}.
     *
     * <p>{@code true} is an over-approximation — see the class javadoc for the rules and the error
     * direction. {@code false} is exact: no conforming datum under this schema has any position the
     * program selects.</p>
     *
     * @param schema the compiled schema to enumerate against; must not be null
     * @param program the compiled program whose positions to enumerate; must not be null
     * @return {@code true} if the program could select at least one position in some conforming datum;
     *         {@code false} if it can select none, ever
     */
    public static boolean hasCandidates(Schema schema, PathProgram program) {
        return !candidateSchemas(schema, program).isEmpty();
    }

    /**
     * The schemas of the positions {@code program} could select in some datum conforming to {@code schema}:
     * the walk's terminal frontier with unions expanded to their branches. The result is the over-approximated
     * candidate set — every position a matching datum could carry a value of, and (for recursive schemas)
     * possibly a superset; never a subset. An empty result is exact: no conforming datum has any position the
     * program selects, ever.
     *
     * <p>Union branches are returned as separate entries — a union-typed slot whose branches all resolve to
     * distinct position types yields one schema per branch (unions cannot nest, so one expansion level
     * suffices). The returned set never contains a union. The iteration order is unspecified; callers needing
     * deterministic output should impose their own order.</p>
     *
     * @param schema the compiled schema to enumerate against; must not be null
     * @param program the compiled program whose positions to enumerate; must not be null
     * @return the candidate position schemas, never null (may be empty), unmodifiable
     */
    public static Set<Schema> candidateSchemas(Schema schema, PathProgram program) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(program, "program");

        Set<Schema> frontier = frontier(schema, program);
        Set<Schema> expanded = new java.util.LinkedHashSet<>();
        for (Schema element : frontier) {
            if (element.getType() == Schema.Type.UNION) {
                expanded.addAll(element.getTypes());
            }
            else {
                expanded.add(element);
            }
        }
        return Collections.unmodifiableSet(expanded);
    }

    /**
     * The shared walk: the raw frontier after the last segment, unions unflattened. Empty when the walk
     * dies out.
     */
    private static Set<Schema> frontier(Schema schema, PathProgram program) {
        Set<Schema> frontier = Collections.newSetFromMap(new IdentityHashMap<>());
        frontier.add(schema);
        for (Segment segment : program.segments()) {
            Set<Schema> next = Collections.newSetFromMap(new IdentityHashMap<>());
            // shared across the whole segment: expanding a schema is a pure function of the schema, so a
            // schema visited once yields every candidate its subtrees ever could
            Set<Schema> visited = Collections.newSetFromMap(new IdentityHashMap<>());
            for (Schema candidate : frontier) {
                if (segment.axis() == Segment.Axis.CHILD) {
                    applyAt(candidate, segment.selector(), next);
                }
                else {
                    expandDescendant(candidate, segment.selector(), next, visited);
                }
            }
            if (next.isEmpty()) {
                return Set.of();
            }
            frontier = next;
        }
        return frontier;
    }

    /**
     * Applies {@code selector} at {@code schema}'s level, adding the schemas of the candidate positions it
     * selects. A union is not a level of its own — the walk sees its branches.
     */
    private static void applyAt(Schema schema, Selector selector, Set<Schema> out) {
        for (Schema level : branches(schema)) {
            switch (selector) {
                case Selector.Name name -> {
                    switch (level.getType()) {
                        case RECORD -> {
                            Schema.Field field = level.getField(name.value());
                            if (field != null) {
                                out.add(field.schema());
                            }
                        }
                        case MAP -> out.add(level.getValueType()); // any key is a possible position
                        default -> {
                            // only records and maps have named positions
                        }
                    }
                }
                case Selector.Index index -> {
                    switch (level.getType()) {
                        case ARRAY -> out.add(level.getElementType()); // any length is possible
                        default -> {
                            // only arrays have indexed positions
                        }
                    }
                }
                case Selector.Wildcard wildcard -> {
                    switch (level.getType()) {
                        case RECORD -> {
                            for (Schema.Field field : level.getFields()) {
                                out.add(field.schema());
                            }
                        }
                        case ARRAY -> out.add(level.getElementType());
                        case MAP -> out.add(level.getValueType());
                        default -> {
                            // leaves and null have no child positions
                        }
                    }
                }
            }
        }
    }

    /**
     * Applies {@code selector} at every level of the type graph reachable from {@code schema}, depth-first
     * pre-order, stopping at schemas already visited during this segment's expansion.
     */
    private static void expandDescendant(Schema schema, Selector selector, Set<Schema> out, Set<Schema> visited) {
        for (Schema level : branches(schema)) {
            if (!visited.add(level)) {
                continue;
            }
            applyAt(level, selector, out);
            for (Schema child : childSchemas(level)) {
                expandDescendant(child, selector, out, visited);
            }
        }
    }

    /**
     * The levels a union hides: its branches, or the schema itself when it is not a union. Unions cannot
     * nest directly in Avro, so one flattening step suffices; {@link #expandDescendant} applies this at
     * every level it reaches.
     */
    private static List<Schema> branches(Schema schema) {
        return schema.getType() == Schema.Type.UNION ? schema.getTypes() : List.of(schema);
    }

    /**
     * The schemas whose levels sit one container step below {@code schema}: a record's field schemas, an
     * array's element schema, a map's value schema; nothing for leaves and null.
     */
    private static List<Schema> childSchemas(Schema schema) {
        return switch (schema.getType()) {
            case RECORD -> schema.getFields().stream().map(Schema.Field::schema).toList();
            case ARRAY -> List.of(schema.getElementType());
            case MAP -> List.of(schema.getValueType());
            default -> List.of();
        };
    }
}
