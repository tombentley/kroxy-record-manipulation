/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import io.github.tombentley.kroxylicious.manipulation.path.core.DepthGuard;
import io.github.tombentley.kroxylicious.manipulation.path.core.Locator;
import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;
import io.github.tombentley.kroxylicious.manipulation.path.core.Segment;
import io.github.tombentley.kroxylicious.manipulation.path.core.Selector;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The path-core binding over Avro generic data: walks a generic datum tree against its {@link Schema} and
 * delivers one {@link Match} per position the program selects.
 *
 * <p>The walk is schema-context driven — Avro's generic trees carry no per-node type information (a map's
 * values are just a {@code Map}, a record a {@code GenericRecord}), so every step consults the schema of the
 * position being walked. The compiled program is produced once, at configuration time, by
 * {@code PathProgram.compile(String)}; the walk interprets its segments — {@code $} root, {@code .name} /
 * {@code ['name']} field or map-key selection, {@code [n]} array index (in bounds only; out of bounds is no
 * match, not an error), {@code *} any field/element/entry, {@code ..} descendant axis — directly against the
 * tree.</p>
 *
 * <p>Selection rules, all mapping onto the Avro tree without an Avro-specific dialect:</p>
 * <ul>
 *   <li>a {@code Name} selector matches a record's field with that name (Avro field names are matched
 *       exactly — aliases are not considered), or a map entry with that exact key; on any other position
 *       kind it matches nothing;</li>
 *   <li>an {@code Index} selector matches an array element at that index when in bounds (an out-of-bounds
 *       index matches nothing — it is not an error); on any other position kind it matches nothing;</li>
 *   <li>a {@code Wildcard} selector matches every field of a record (schema declaration order), every
 *       element of an array (index order) and every entry of a map (the datum map's iteration order);
 *       on any other position kind it matches nothing;</li>
 *   <li>a {@code ..} (descendant) segment applies its selector at every level from the current position
 *       downwards, depth-first pre-order: a position's own matches are delivered before its subtree's, and
 *       candidate positions are visited in field/index/map order;</li>
 *   <li>unions contribute no level and no locator segment: the value in a union-typed slot belongs to
 *       exactly one branch, resolved with {@code GenericData.get().resolveUnion}, and the walk continues
 *       below that branch. A union-typed slot that is itself selected is delivered with
 *       {@link Match#position() position()} pinning the <em>union</em> schema, never the resolved branch —
 *       consumers that need to disjoin a replacement by branch (masking coercion does) work from the
 *       union;</li>
 *   <li>a record field is always a position — the reader materialises every schema-declared field —
 *       including one whose value is {@code null}; a map key absent from the datum is no position, and a
 *       {@code null} element of a nullable array item is a position whose {@link Match#value() value()} is
 *       {@code null}.</li>
 * </ul>
 *
 * <p>The tree must conform to {@code schema}: the walk is undefined on a non-conforming tree (it may skip
 * positions or throw, and {@code resolveUnion} in particular throws on a value no branch admits). The one
 * specified failure is the depth cap: a tree nested deeper than {@link DepthGuard#MAX_DEPTH} container
 * levels fails with {@link PathTooDeepException}, checked at every child expansion.</p>
 *
 * <p>The frontier of selected positions is fully materialised before any match is delivered, so a
 * replacement made by an earlier handler invocation never affects later matches: every match refers to the
 * tree as it stood when the walk expanded it. A match below a position replaced by an earlier handler
 * therefore names a position in a subtree that may no longer be attached to the root.</p>
 *
 * <p>{@code AvroPathBinding} is stateless; the same program may be walked concurrently from any number of
 * threads. Nothing here encodes or re-encodes — the tree is walked and, where {@link Match#replace} is
 * used, spliced in place.</p>
 */
public final class AvroPathBinding {

    private static final GenericData GENERIC_DATA = GenericData.get();

    private AvroPathBinding() {
    }

    /**
     * Walks the datum {@code root} against {@code schema}, delivering one match per position selected by
     * {@code program}.
     *
     * <p>The handler is invoked synchronously, in walk order. If any match takes its
     * {@link Match#replace(Object)} option, the tree (or, for the root, the returned reference) reflects
     * the replacement. Record fields are visited in schema declaration order, array elements in index
     * order, and map entries in the datum {@code Map}'s iteration order — insertion order for the maps
     * Avro's readers materialise, but callers must not rely on map order across encodings.</p>
     *
     * @param root the datum to walk; may be {@code null} — a nullable schema's null root is a legitimate
     *        position ({@code $} matches it, locator {@code ""}), and nothing below it matches. The tree
     *        must conform to {@code schema}
     * @param schema the schema {@code root} conforms to; must not be null
     * @param program the compiled program selecting the positions; must not be null
     * @param handler the match handler; must not be null. Invoked once per matched position, in walk order
     * @return the root after the walk — the same reference as {@code root} unless a match on the root
     *         itself replaced it, in which case the replacement value
     * @throws PathTooDeepException if the tree nests deeper than {@link DepthGuard#MAX_DEPTH} container
     *         levels
     */
    public static Object forEachMatch(Object root, Schema schema, PathProgram program, Consumer<Match> handler) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(program, "program");
        Objects.requireNonNull(handler, "handler");

        Object[] rootHolder = { root };
        List<Frame> frontier = List.of(new Frame(root, schema, effective(schema, root), List.of(), 0, AvroSlot.root(rootHolder)));
        for (Segment segment : program.segments()) {
            List<Frame> next = new ArrayList<>();
            for (Frame frame : frontier) {
                if (segment.axis() == Segment.Axis.CHILD) {
                    expandAt(frame, segment.selector(), next);
                }
                else {
                    expandDescendant(frame, segment.selector(), next);
                }
            }
            frontier = next;
        }

        for (Frame frame : frontier) {
            if (!program.predicate().accept(frame.slotSchema)) {
                continue;
            }
            handler.accept(new AvroMatch(frame.value, Locator.build(frame.tokens), frame.slotSchema, frame.slot));
        }
        return rootHolder[0];
    }

    /**
     * Applies {@code selector} at the current level only: the matching children of {@code frame}'s value.
     */
    private static void expandAt(Frame frame, Selector selector, List<Frame> out) {
        Schema level = frame.effectiveSchema;
        Object value = frame.value;
        switch (selector) {
            case Selector.Name name -> {
                switch (level.getType()) {
                    case RECORD -> {
                        if (value instanceof GenericRecord record) {
                            Schema.Field field = level.getField(name.value());
                            if (field != null) {
                                out.add(child(frame, field.name(), record.get(field.pos()), field.schema(),
                                        AvroSlot.recordField(record, field.pos())));
                            }
                        }
                    }
                    case MAP -> {
                        if (value instanceof Map<?, ?> map) {
                            Object rawKey = lookupKey(map, name.value());
                            if (rawKey != null) {
                                out.add(child(frame, name.value(), map.get(rawKey), level.getValueType(),
                                        AvroSlot.mapValue(map, rawKey)));
                            }
                        }
                    }
                    default -> {
                        // only records and maps have named positions
                    }
                }
            }
            case Selector.Index index -> {
                switch (level.getType()) {
                    case ARRAY -> {
                        if (value instanceof List<?> list && index.index() < list.size()) {
                            out.add(child(frame, Integer.toString(index.index()), list.get(index.index()),
                                    level.getElementType(), AvroSlot.arrayElement(list, index.index())));
                        }
                    }
                    default -> {
                        // only arrays have indexed positions
                    }
                }
            }
            case Selector.Wildcard wildcard -> {
                switch (level.getType()) {
                    case RECORD -> {
                        if (value instanceof GenericRecord record) {
                            for (Schema.Field field : level.getFields()) {
                                out.add(child(frame, field.name(), record.get(field.pos()), field.schema(),
                                        AvroSlot.recordField(record, field.pos())));
                            }
                        }
                    }
                    case ARRAY -> {
                        if (value instanceof List<?> list) {
                            for (int i = 0; i < list.size(); i++) {
                                out.add(child(frame, Integer.toString(i), list.get(i), level.getElementType(),
                                        AvroSlot.arrayElement(list, i)));
                            }
                        }
                    }
                    case MAP -> {
                        if (value instanceof Map<?, ?> map) {
                            for (Map.Entry<?, ?> entry : map.entrySet()) {
                                out.add(child(frame, String.valueOf(entry.getKey()), entry.getValue(), level.getValueType(),
                                        AvroSlot.mapValue(map, entry.getKey())));
                            }
                        }
                    }
                    default -> {
                        // leaves and null have no child positions
                    }
                }
            }
        }
    }

    /**
     * Applies {@code selector} at every level from {@code frame} downwards, depth-first in pre-order: the
     * frame's own matches are added before its subtree's.
     */
    private static void expandDescendant(Frame frame, Selector selector, List<Frame> out) {
        expandAt(frame, selector, out);
        Schema level = frame.effectiveSchema;
        Object value = frame.value;
        switch (level.getType()) {
            case RECORD -> {
                if (value instanceof GenericRecord record) {
                    for (Schema.Field field : level.getFields()) {
                        expandDescendant(child(frame, field.name(), record.get(field.pos()), field.schema(),
                                AvroSlot.recordField(record, field.pos())), selector, out);
                    }
                }
            }
            case ARRAY -> {
                if (value instanceof List<?> list) {
                    for (int i = 0; i < list.size(); i++) {
                        expandDescendant(child(frame, Integer.toString(i), list.get(i), level.getElementType(),
                                AvroSlot.arrayElement(list, i)), selector, out);
                    }
                }
            }
            case MAP -> {
                if (value instanceof Map<?, ?> map) {
                    for (Map.Entry<?, ?> entry : map.entrySet()) {
                        expandDescendant(
                                child(frame, String.valueOf(entry.getKey()), entry.getValue(), level.getValueType(),
                                        AvroSlot.mapValue(map, entry.getKey())),
                                selector, out);
                    }
                }
            }
            default -> {
                // leaves and null have no deeper levels
            }
        }
    }

    /**
     * The schema of the node the walk is at. A union slot's value belongs to exactly one branch and the
     * tree carries no wrapper for it, so the resolved branch is the level the walk sees; the union itself
     * stays the position delivered to {@link Match#position()}. Unions cannot nest directly in Avro, so the
     * loop runs at most twice — it is a loop only for defence.
     */
    private static Schema effective(Schema slotSchema, Object value) {
        Schema schema = slotSchema;
        while (schema.getType() == Schema.Type.UNION) {
            schema = schema.getTypes().get(GENERIC_DATA.resolveUnion(schema, value));
        }
        return schema;
    }

    /**
     * The stored key in {@code map} equal to {@code key}, or {@code null} when absent. Avro readers
     * materialise map keys as {@code Utf8}, so an exact-key lookup against a {@code String} misses; probe the
     * string form, then a {@code Utf8} probe. The returned object is the stored key (the slot writes through
     * it, so splice-by-key keeps working on reader-produced trees).
     */
    @Nullable
    private static Object lookupKey(Map<?, ?> map, String key) {
        if (map.containsKey(key)) {
            return key; // String-keyed maps (hand-built trees)
        }
        org.apache.avro.util.Utf8 probe = new org.apache.avro.util.Utf8(key);
        if (map.containsKey(probe)) {
            return probe; // Utf8-keyed maps (reader-produced trees)
        }
        return null;
    }

    private static Frame child(Frame parent, String token, Object value, Schema slotSchema, AvroSlot slot) {
        DepthGuard.check(parent.depth + 1);
        List<String> tokens = new ArrayList<>(parent.tokens.size() + 1);
        tokens.addAll(parent.tokens);
        tokens.add(token);
        return new Frame(value, slotSchema, effective(slotSchema, value), tokens, parent.depth + 1, slot);
    }

    /**
     * A position on the walk frontier: its value (may be {@code null} — a nullable slot holding null is a
     * position), the schema of the slot it occupies (unions unflattened — that is the delivered
     * {@code position()}), the schema of the level the walk is at (unions resolved against the value), its
     * raw locator tokens (unescaped — escaping happens in {@link Locator#build}), its depth, and the slot
     * {@link Match#replace} writes through.
     */
    private static final class Frame {
        private final Object value;
        private final Schema slotSchema;
        private final Schema effectiveSchema;
        private final List<String> tokens;
        private final int depth;
        private final AvroSlot slot;

        private Frame(Object value, Schema slotSchema, Schema effectiveSchema, List<String> tokens, int depth, AvroSlot slot) {
            this.value = value;
            this.slotSchema = slotSchema;
            this.effectiveSchema = effectiveSchema;
            this.tokens = tokens;
            this.depth = depth;
            this.slot = slot;
        }
    }
}
