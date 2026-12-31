/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.BooleanNode;

import io.github.tombentley.kroxylicious.manipulation.spi.path.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.spi.path.Segment;
import io.github.tombentley.kroxylicious.manipulation.spi.path.Selector;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The schema-enumeration mode of the JSON binding: decides, from the raw schema <em>document</em> the compiled
 * artifact compiled (exposed as {@code JsonSchemaParser#schemaDocument()}) alone — no datum, no record bytes —
 * whether a {@link PathProgram} could select at least one position in <em>some</em> datum conforming to that
 * schema.
 *
 * <p>A selector that enumerates zero candidate positions against a schema can never match any record under that
 * schema — the position it names does not exist. Callers use that answer for a best-effort warning instead of
 * failing: JSON Schema is an open world, so a zero answer must be exact, and everything undecidable is
 * over-approximated to "candidate". This class only computes the answer; what a zero answer means — warn,
 * ignore — is the caller's policy, never this class's.</p>
 *
 * <p>The answer is <em>over-approximated, never under</em>: a program with candidates may still match
 * nothing in a given record (that is normal — an optional position currently absent, an empty array, an absent
 * map key), while a program with zero candidates can match nothing, ever. The rules, each erring toward
 * "candidate":</p>
 * <ul>
 *   <li>unions and applicators ({@code anyOf}/{@code oneOf}/{@code allOf}, and the instance-shaping
 *       {@code then}/{@code else}/{@code dependentSchemas} worlds) are explored as branch disjunctions — every
 *       branch is explored, and a position existing in one branch is a candidate;</li>
 *   <li>a {@code Name} selector against an object is a candidate when the name is in {@code properties},
 *       matches a {@code patternProperties} regex, or the object is open
 *       ({@code additionalProperties}/{@code unevaluatedProperties} absent or true); a closed object without
 *       the name is not a candidate; a pinned non-object branch is not a candidate; an unknown branch forces
 *       candidate;</li>
 *   <li>an {@code Index} selector against an array is always a candidate — a conforming array may be any
 *       length (length bounds such as {@code maxItems} are deliberately not read); against a pinned
 *       non-array, it is not; unknown forces candidate;</li>
 *   <li>a {@code Wildcard} selector is a candidate against any position that could hold an object or an array
 *       — a closed object or array with nothing to hold is not one; pinned exclusively elsewhere it is not;
 *       unknown forces candidate;</li>
 *   <li>pinning ({@code type}/{@code enum}/{@code const}, through {@code anyOf}/{@code oneOf}/{@code allOf}
 *       and local {@code $ref}s) is classified by {@link SchemaDocuments#pinnedTypes}, the one definition the
 *       best-effort analyses share;</li>
 *   <li>undecidable or unsupported constructs ({@code not}, non-textual or unresolvable or remote
 *       {@code $ref}s, {@code $dynamicRef}/{@code $recursiveRef}, uncompilable {@code patternProperties},
 *       unknown keywords, exhausted caps) over-approximate to candidate;</li>
 *   <li>recursion terminates: the walk keeps a visited set of subschemas for the descendant axis, a shared
 *       expansion budget ({@value #MAX_EXPANSIONS}), a depth cap ({@value #MAX_DEPTH}) and a local-{@code $ref}
 *       resolution cap ({@value SchemaDocuments#MAX_REF_DEPTH}); running out of budget anywhere discards to
 *       candidate, never to a zero answer;</li>
 *   <li>a boolean {@code true} subschema (anything allowed) is an undecidable candidate; a boolean
 *       {@code false} subschema holds nothing and is not one;</li>
 *   <li>the program's {@code PositionPredicate} is ignored — a predicate can only reject positions at walk
 *       time, so ignoring it can only over-approximate.</li>
 * </ul>
 *
 * <p>Over-approximation is the accepted error direction: a truly dead selector against a closed schema is
 * reported (zero candidates), while a possibly-dead one (an open object, a remote {@code $ref}, a
 * {@code ..} deep scan) is not flagged. Record-level absence is normal and is not what this
 * detects; this detects schema-level absence.</p>
 *
 * <p>The walk reads only the schema document; it never sees record bytes and never materialises a datum. It is
 * deterministic, stateless and thread-safe, and runs at the first member under an artifact, never per record.</p>
 */
public final class JsonSchemaEnumeration {

    /** Expansion budget for the whole analysis — a hostile schema document must not burn the calling thread's CPU. */
    static final int MAX_EXPANSIONS = 4096;

    /** Schema-tree descent depth cap. */
    static final int MAX_DEPTH = 40;

    /** The synthetic subschema meaning "a position could exist here with unconstrained content". */
    private static final JsonNode ANY = BooleanNode.TRUE;

    private JsonSchemaEnumeration() {
    }

    /**
     * Whether any datum conforming to {@code schemaDocument} could have a position selected by {@code program}.
     *
     * <p>{@code true} is an over-approximation — see the class javadoc for the rules and the error
     * direction. {@code false} is exact: no conforming datum under this schema document has any position the
     * program selects, ever. Never throws for schema shape; {@code false} is claimed only from decided
     * branches.</p>
     *
     * @param schemaDocument the schema document the compiled artifact compiled (never null)
     * @param program the compiled program whose positions to enumerate (never null)
     * @return {@code true} if the program could select at least one position in some conforming datum;
     *         {@code false} if it can select none, ever
     * @throws NullPointerException if {@code schemaDocument} or {@code program} is null
     */
    public static boolean hasCandidates(JsonNode schemaDocument, PathProgram program) {
        Objects.requireNonNull(schemaDocument, "schemaDocument");
        Objects.requireNonNull(program, "program");
        Walk walk = new Walk(schemaDocument);
        List<JsonNode> frontier = List.of(schemaDocument);
        for (Segment segment : program.segments()) {
            List<JsonNode> next = new ArrayList<>();
            // per-segment sharing: a schema subtree expanded once yields every candidate it ever could
            Set<JsonNode> visited = Collections.newSetFromMap(new IdentityHashMap<>());
            for (JsonNode node : frontier) {
                if (segment.axis() == Segment.Axis.CHILD) {
                    List<JsonNode> candidates = childCandidates(walk, node, segment.selector(), 0, 0);
                    if (candidates == null || walk.open) {
                        return true;
                    }
                    next.addAll(candidates);
                }
                else {
                    descendant(walk, node, segment.selector(), next, 0, 0, visited);
                    if (walk.open) {
                        return true;
                    }
                }
            }
            if (walk.open) {
                return true;
            }
            // a boolean false subschema is the zero-instance schema — positions described by it can never
            // exist in a conforming datum, so they are not candidates
            next.removeIf(node -> node.isBoolean() && !node.booleanValue());
            if (next.isEmpty()) {
                return false;
            }
            frontier = new ArrayList<>(new LinkedHashSet<>(next));
        }
        return true;
    }

    // ---------------------------------------------------------------------------------------------------
    // The walk. childCandidates returns the candidate subschemas at one level, or null when undecidable
    // (with walk.open set); an empty list is a decided "nothing exists here".
    // ---------------------------------------------------------------------------------------------------

    /** Mutable analysis state: the document root, the shared budget, and the sticky open flag. */
    private static final class Walk {
        private final JsonNode root;
        private int budget = MAX_EXPANSIONS;
        /** Some construct defeated analysis — a candidate exists somewhere, with unconstrained content. */
        private boolean open;

        private Walk(JsonNode root) {
            this.root = root;
        }
    }

    /** Marks the branch undecidable and returns the null sentinel. */
    private static @Nullable List<JsonNode> open(Walk walk) {
        walk.open = true;
        return null;
    }

    /**
     * The subschemas of the positions {@code selector} selects at this level — {@code null} when the branch is
     * undecidable (a candidate exists with unconstrained content; {@code walk.open} is set), an empty list when
     * decided (nothing exists), otherwise the over-approximated candidate subschemas.
     */
    private static @Nullable List<JsonNode> childCandidates(Walk walk, JsonNode node, Selector selector,
                                                            int depth, int refDepth) {
        if (walk.budget-- <= 0 || depth > MAX_DEPTH || refDepth > SchemaDocuments.MAX_REF_DEPTH) {
            return open(walk);
        }
        if (node.isBoolean()) {
            // anything allowed here — an undecidable candidate; false holds nothing at all
            return node.booleanValue() ? open(walk) : List.of();
        }
        JsonNode ref = SchemaDocuments.resolveRef(walk.root, node, refDepth);
        if (ref != null) {
            if (ref == node) {
                return open(walk); // unresolvable, remote or dangling — the target is unknown
            }
            return childCandidates(walk, ref, selector, depth, refDepth + 1);
        }
        if (node.has("$dynamicRef") || node.has("$recursiveRef")) {
            return open(walk); // an unknown target — undecidable
        }
        JsonNode combinator = combinator(node);
        if (combinator != null) {
            // branch disjunctions: anyOf/oneOf/allOf worlds, explored one by one
            List<JsonNode> out = new ArrayList<>();
            for (JsonNode branch : combinator) {
                List<JsonNode> sub = childCandidates(walk, branch, selector, depth, refDepth + 1);
                if (sub == null) {
                    return null; // walk.open already set
                }
                out.addAll(sub);
            }
            return applicate(walk, node, out, selector, depth, refDepth);
        }
        if (node.has("anyOf") || node.has("oneOf") || node.has("allOf")) {
            return open(walk); // a combinator present but not an array — malformed: undecidable
        }
        if (node.has("not")) {
            return open(walk); // undecidable
        }
        final List<JsonNode> own;
        if (selector instanceof Selector.Name name) {
            own = nameCandidates(walk, node, name.value());
        }
        else if (selector instanceof Selector.Index index) {
            own = indexCandidates(walk, node, index.index());
        }
        else {
            own = wildcardCandidates(walk, node);
        }
        if (own == null) {
            return null; // walk.open already set
        }
        return applicate(walk, node, own, selector, depth, refDepth);
    }

    /**
     * Unions in the instance-shaping applicator worlds ({@code then}/{@code else}/{@code dependentSchemas} — the
     * schema worlds a conforming instance could also be shaped by), each explored with the same selector. The
     * instance could take any of these shapes, so a position is a candidate if it exists in any of them.
     */
    private static @Nullable List<JsonNode> applicate(Walk walk, JsonNode node, List<JsonNode> own, Selector selector,
                                                      int depth, int refDepth) {
        List<JsonNode> applicators = applicators(node);
        if (applicators.isEmpty()) {
            return own;
        }
        List<JsonNode> merged = new ArrayList<>(own);
        for (JsonNode applicator : applicators) {
            List<JsonNode> sub = childCandidates(walk, applicator, selector, depth, refDepth + 1);
            if (sub == null) {
                return null; // walk.open already set by the callee
            }
            merged.addAll(sub);
        }
        return merged;
    }

    /** The instance-shaping applicator worlds of a node: {@code then}, {@code else} and the values of {@code dependentSchemas}. */
    private static List<JsonNode> applicators(JsonNode node) {
        List<JsonNode> out = new ArrayList<>();
        for (String keyword : List.of("then", "else")) {
            JsonNode applicator = node.get(keyword);
            if (applicator != null) {
                out.add(applicator);
            }
        }
        JsonNode dependent = node.get("dependentSchemas");
        if (dependent != null && dependent.isObject()) {
            dependent.properties().forEach(field -> out.add(field.getValue()));
        }
        return out;
    }

    /** The first array-valued of {@code anyOf}/{@code oneOf}/{@code allOf}, or null when none is an array. */
    private static @Nullable JsonNode combinator(JsonNode node) {
        for (String keyword : List.of("anyOf", "oneOf", "allOf")) {
            JsonNode candidate = node.get(keyword);
            if (candidate != null && candidate.isArray()) {
                return candidate;
            }
        }
        return null;
    }

    private static @Nullable List<JsonNode> nameCandidates(Walk walk, JsonNode node, String name) {
        Set<SchemaDocuments.PinClass> pin = SchemaDocuments.pinnedTypes(walk.root, node);
        if (pin != null && !pin.contains(SchemaDocuments.PinClass.OBJECT)) {
            return List.of(); // a non-object pin: named positions do not exist
        }
        List<JsonNode> covered = new ArrayList<>();
        boolean sawCovered = false;
        JsonNode properties = SchemaDocuments.object(node.get("properties"));
        JsonNode patternProperties = SchemaDocuments.object(node.get("patternProperties"));
        if (properties != null && properties.has(name)) {
            covered.add(properties.get(name));
            sawCovered = true;
        }
        if (patternProperties != null) {
            if (!SchemaDocuments.compilesAll(patternProperties)) {
                return open(walk); // an uncompilable pattern — undecidable
            }
            for (var field : patternProperties.properties()) {
                if (SchemaDocuments.matches(field.getKey(), name)) {
                    covered.add(field.getValue());
                    sawCovered = true;
                }
            }
        }
        if (sawCovered) {
            return covered; // the covered positions exist with the covered subschemas
        }
        JsonNode rest = SchemaDocuments.unevaluatedOrAdditional(node);
        if (rest == null) {
            return open(walk); // unconstrained — a member with this name could exist, unconstrained
        }
        if (rest.isBoolean()) {
            return rest.booleanValue() ? open(walk) : List.of();
        }
        if (rest.isObject()) {
            return List.of(rest);
        }
        return open(walk);
    }

    private static List<JsonNode> indexCandidates(Walk walk, JsonNode node, int index) {
        Set<SchemaDocuments.PinClass> pin = SchemaDocuments.pinnedTypes(walk.root, node);
        if (pin != null && !pin.contains(SchemaDocuments.PinClass.ARRAY)) {
            return List.of(); // a non-array pin: indexed positions do not exist
        }
        long i = index;
        JsonNode prefixItems = SchemaDocuments.array(node.get("prefixItems"));
        JsonNode items = node.get("items");
        if (prefixItems != null) {
            if (i < prefixItems.size()) {
                JsonNode pinned = prefixItems.get((int) i);
                return List.of(pinned != null ? pinned : ANY);
            }
            if (items == null) {
                return List.of(ANY); // trailing elements unconstrained
            }
            return tupleElement(walk, items);
        }
        if (items != null && items.isArray()) {
            // draft-07 tuple form
            if (i < items.size()) {
                return List.of(items.get((int) i));
            }
            JsonNode additionalItems = node.get("additionalItems");
            if (additionalItems == null) {
                return List.of(ANY);
            }
            return tupleElement(walk, additionalItems);
        }
        if (items != null) {
            return tupleElement(walk, items);
        }
        return List.of(ANY); // no tuple keywords and no items — elements unconstrained
    }

    /** The element subschema past the prefix, or {@code ANY}; a boolean false admits no element at all. */
    private static @Nullable List<JsonNode> tupleElement(Walk walk, JsonNode schema) {
        if (schema.isBoolean()) {
            return schema.booleanValue() ? List.of(ANY) : List.of();
        }
        if (schema.isObject()) {
            return List.of(schema);
        }
        return open(walk);
    }

    private static List<JsonNode> wildcardCandidates(Walk walk, JsonNode node) {
        Set<SchemaDocuments.PinClass> pin = SchemaDocuments.pinnedTypes(walk.root, node);
        boolean objectOk = pin == null || pin.contains(SchemaDocuments.PinClass.OBJECT);
        boolean arrayOk = pin == null || pin.contains(SchemaDocuments.PinClass.ARRAY);
        if (!objectOk && !arrayOk) {
            return List.of(); // pinned exclusively elsewhere: no object or array position exists
        }
        boolean openContent = false;
        List<JsonNode> out = new ArrayList<>();
        if (objectOk) {
            List<JsonNode> object = objectMembers(node);
            if (object == null) {
                openContent = true; // uncovered members are unconstrained
            }
            else {
                out.addAll(object);
            }
        }
        if (arrayOk) {
            List<JsonNode> array = arrayElements(node);
            if (array == null) {
                openContent = true; // unconstrained elements
            }
            else {
                out.addAll(array);
            }
        }
        if (openContent) {
            return List.of(ANY); // some position could exist, with unconstrained content
        }
        return out; // possibly empty — a closed empty object, or an array holding no elements
    }

    /** The member subschemas of an object (null when the rest is unconstrained) — the covered set plus any open rest. */
    private static @Nullable List<JsonNode> objectMembers(JsonNode node) {
        List<JsonNode> covered = new ArrayList<>();
        JsonNode properties = SchemaDocuments.object(node.get("properties"));
        JsonNode patternProperties = SchemaDocuments.object(node.get("patternProperties"));
        if (properties != null) {
            properties.properties().forEach(field -> covered.add(field.getValue()));
        }
        if (patternProperties != null) {
            if (!SchemaDocuments.compilesAll(patternProperties)) {
                return null; // an uncompilable pattern — undecidable
            }
            patternProperties.properties().forEach(field -> covered.add(field.getValue()));
        }
        JsonNode rest = SchemaDocuments.unevaluatedOrAdditional(node);
        if (rest == null) {
            return null; // open: uncovered members are unconstrained
        }
        if (rest.isBoolean()) {
            return rest.booleanValue() ? null : covered;
        }
        if (rest.isObject()) {
            covered.add(rest);
            return covered;
        }
        return null;
    }

    /** The element subschemas of an array (null when trailing elements are unconstrained); empty when none exist. */
    private static @Nullable List<JsonNode> arrayElements(JsonNode node) {
        List<JsonNode> out = new ArrayList<>();
        JsonNode prefixItems = SchemaDocuments.array(node.get("prefixItems"));
        if (prefixItems != null) {
            prefixItems.forEach(out::add);
        }
        JsonNode items = node.get("items");
        if (items != null && items.isArray()) {
            items.forEach(out::add); // draft-07 tuple form
            JsonNode additionalItems = node.get("additionalItems");
            if (additionalItems == null) {
                return null; // trailing elements unconstrained
            }
            if (additionalItems.isBoolean()) {
                return additionalItems.booleanValue() ? null : out;
            }
            if (additionalItems.isObject()) {
                out.add(additionalItems);
                return out;
            }
            return null;
        }
        if (prefixItems != null) {
            if (items == null) {
                return null; // trailing elements unconstrained
            }
            if (items.isBoolean()) {
                return items.booleanValue() ? null : out;
            }
            if (items.isObject()) {
                out.add(items);
                return out;
            }
            return null;
        }
        if (items != null) {
            if (items.isBoolean()) {
                return items.booleanValue() ? null : List.of();
            }
            if (items.isObject()) {
                return List.of(items);
            }
            return null;
        }
        return null; // no tuple keywords and no items — elements unconstrained
    }

    /**
     * Applies {@code selector} at every level reachable from {@code node}, depth-first pre-order, stopping at
     * subschemas already visited during this segment's expansion. An undecidable match at any level opens the
     * walk; the caller must then stop and return true.
     */
    private static void descendant(Walk walk, JsonNode node, Selector selector, List<JsonNode> out,
                                   int depth, int refDepth, Set<JsonNode> visited) {
        if (walk.open) {
            return;
        }
        if (walk.budget-- <= 0 || depth > MAX_DEPTH || refDepth > SchemaDocuments.MAX_REF_DEPTH) {
            walk.open = true; // undecidable — a candidate exists, unconstrained
            return;
        }
        // the match at this level
        List<JsonNode> match = childCandidates(walk, node, selector, depth, refDepth);
        if (match != null) {
            out.addAll(match);
        }
        if (walk.open) {
            return;
        }
        for (JsonNode child : allChildSubschemas(walk, node, depth, refDepth)) {
            if (walk.open) {
                return;
            }
            if (visited.add(child)) {
                descendant(walk, child, selector, out, depth + 1, refDepth, visited);
            }
        }
    }

    /**
     * Every subschema a position could be described by, reachable as a child of this node — boolean true is a
     * child (an unconstrained position), boolean false and an unresolvable reference open the walk. Never
     * descends into {@code not} (it constrains no position); {@code propertyNames} and
     * {@code patternPropertyNames} describe keys, which have no positions inside a string, and are skipped.
     */
    private static List<JsonNode> allChildSubschemas(Walk walk, JsonNode node, int depth, int refDepth) {
        if (depth > MAX_DEPTH || refDepth > SchemaDocuments.MAX_REF_DEPTH) {
            walk.open = true;
            return List.of();
        }
        if (node.isBoolean()) {
            return List.of(); // descendant() accounts for the match above this level; there is nothing below
        }
        JsonNode ref = SchemaDocuments.resolveRef(walk.root, node, refDepth);
        if (ref != null) {
            if (ref == node) {
                walk.open = true; // unresolvable or remote — the target's positions are unknown
                return List.of();
            }
            return allChildSubschemas(walk, ref, depth, refDepth + 1);
        }
        if (node.has("$dynamicRef") || node.has("$recursiveRef")) {
            walk.open = true;
            return List.of();
        }
        List<JsonNode> out = new ArrayList<>();
        addSchemas(out, SchemaDocuments.object(node.get("properties")));
        addSchemas(out, SchemaDocuments.object(node.get("patternProperties")));
        JsonNode dependent = node.get("dependentSchemas");
        if (dependent != null && dependent.isObject()) {
            dependent.properties().forEach(field -> addSchema(out, field.getValue()));
        }
        else if (dependent != null) {
            walk.open = true;
        }
        addSchema(out, SchemaDocuments.unevaluatedOrAdditional(node));
        addSchema(out, node.get("unevaluatedItems")); // 2020-12 trailing elements
        addSchema(out, node.get("additionalItems")); // draft-07 trailing elements
        JsonNode prefixItems = SchemaDocuments.array(node.get("prefixItems"));
        if (prefixItems != null) {
            prefixItems.forEach(out::add);
        }
        JsonNode items = node.get("items");
        if (items != null) {
            if (items.isArray()) {
                items.forEach(out::add); // draft-07 tuple form
            }
            else {
                addSchema(out, items);
            }
        }
        for (String keyword : List.of("anyOf", "oneOf", "allOf")) {
            JsonNode branch = node.get(keyword);
            if (branch != null) {
                if (branch.isArray()) {
                    branch.forEach(out::add);
                }
                else {
                    walk.open = true;
                }
            }
        }
        addSchema(out, node.get("contains"));
        addSchema(out, node.get("if")); // tolerated — over-approximate: subschemas that shape the instance
        addSchema(out, node.get("then"));
        addSchema(out, node.get("else"));
        return out;
    }

    private static void addSchemas(List<JsonNode> out, @Nullable JsonNode object) {
        if (object != null) {
            object.properties().forEach(field -> addSchema(out, field.getValue()));
        }
    }

    private static void addSchema(List<JsonNode> out, @Nullable JsonNode schema) {
        if (schema == null) {
            return;
        }
        if (schema.isBoolean()) {
            if (schema.booleanValue()) {
                out.add(schema); // anything is allowed — descend and let the match go open
            }
            return;
        }
        if (schema.isObject()) {
            out.add(schema);
            return;
        }
        // garbage where a schema should be — undecidable
        // (unreachable in a compiled artifact; kept so a hand-built document cannot prune a position)
        out.add(schema);
    }
}
