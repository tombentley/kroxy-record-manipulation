/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.github.tombentley.kroxylicious.manipulation.path.core.DepthGuard;
import io.github.tombentley.kroxylicious.manipulation.path.core.Locator;
import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;
import io.github.tombentley.kroxylicious.manipulation.path.core.Segment;
import io.github.tombentley.kroxylicious.manipulation.path.core.Selector;

/**
 * The path-core binding over Jackson {@link JsonNode}: walks a JSON tree and delivers one
 * {@link Match} per position the program selects.
 *
 * <p>The compiled program is produced once, at configuration time, by
 * {@code PathProgram.compile(String)}; the walk interprets its segments — {@code $} root,
 * {@code .name} / {@code ['name']} member selection, {@code [n]} array index (non-negative,
 * canonical), {@code *} any member/element, {@code ..} descendant axis — directly against the
 * tree. Objects are walked in member (file) order and arrays in index order; a {@code ..} segment
 * visits candidate nodes in depth-first document order.</p>
 *
 * <p>Selection rules, all mapping onto the tree without any JSON-specific dialect:</p>
 * <ul>
 *   <li>a {@code Name} selector matches an {@link ObjectNode} member with that raw name; on any
 *       other node class it matches nothing;</li>
 *   <li>an {@code Index} selector matches an {@link ArrayNode} element at that index when the
 *       index is within bounds (an out-of-bounds index matches nothing — it is not an error);</li>
 *   <li>a {@code Wildcard} selector matches every member of an {@link ObjectNode} and every
 *       element of an {@link ArrayNode}; on any other node class it matches nothing;</li>
 *   <li>a {@code ..} (descendant) segment applies its selector at every level from the current
 *       node downwards. Candidate parents are visited in depth-first document order, and the
 *       matches produced for a parent are delivered (in member/index order) before the walk
 *       descends into its children;</li>
 *   <li>a member present with a {@code null}/{@code false}/{@code 0}/{@code ""} value is a
 *       position and is matched; an absent member is no position.</li>
 * </ul>
 *
 * <p>The walk allocates nothing for positions it does not select beyond the frontier of selected
 * positions itself — deep scan is O(nodes) with allocation proportional to the selected
 * positions. The core's depth cap applies at every container descent: a tree deeper than
 * {@link DepthGuard#MAX_DEPTH} levels fails with {@link PathTooDeepException}.</p>
 *
 * <p>{@link Match} instances are delivered during the walk and remain valid after it returns —
 * {@link Match#locator()} and {@link Match#value()} describe the position at delivery time — but
 * {@link Match#replace(Object)} mutates the tree, not a snapshot, so a retained match reflects
 * later mutations made through other matches. The frontier is fully materialised before any match
 * is delivered, so a replacement made by an earlier handler invocation never affects later matches:
 * every match refers to the tree as it stood when the walk expanded it. A match below a position
 * replaced by an earlier handler therefore names a position in a subtree that may no longer be
 * attached to the root.</p>
 */
public final class JsonPathBinding {

    private JsonPathBinding() {
    }

    /**
     * Walks {@code root}, delivering one match per position selected by {@code program}.
     *
     * <p>The handler is invoked synchronously, in walk order. If any match takes its
     * {@link Match#replace(Object)} option, the tree (or, for the root, the returned reference)
     * reflects the replacement.</p>
     *
     * @param root the JSON tree to walk; must not be null. A {@code NullNode} is a legitimate
     *        root — it is a position ({@code $} matches it, locator {@code ""}), and present-but-null
     *        members below it are matched; an absent member is no position
     * @param program the compiled program selecting the positions; must not be null
     * @param handler the match handler; must not be null. Invoked once per matched position, in
     *        walk (document) order
     * @return the root after the walk — the same reference as {@code root} unless a match on the
     *         root itself replaced it, in which case the replacement node
     * @throws PathTooDeepException if the tree nests deeper than {@link DepthGuard#MAX_DEPTH}
     *         container levels
     */
    public static JsonNode forEachMatch(JsonNode root, PathProgram program, Consumer<Match> handler) {
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(program, "program");
        Objects.requireNonNull(handler, "handler");

        JsonNode[] rootHolder = { root };
        List<Frame> frontier = List.of(new Frame(root, List.of(), 0, MatchSlot.root(rootHolder)));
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
            Class<? extends JsonNode> position = frame.node.getClass();
            if (!program.predicate().accept(position)) {
                continue;
            }
            handler.accept(new JsonNodeMatch(frame.node, Locator.build(frame.tokens), position, frame.slot));
        }
        return rootHolder[0];
    }

    /**
     * Applies {@code selector} at the current level only: the matching children of
     * {@code frame.node}.
     */
    private static void expandAt(Frame frame, Selector selector, List<Frame> out) {
        JsonNode node = frame.node;
        if (selector instanceof Selector.Name name) {
            if (node instanceof ObjectNode object && object.has(name.value())) {
                out.add(child(frame, name.value(), object.get(name.value()), MatchSlot.property(object, name.value())));
            }
        }
        else if (selector instanceof Selector.Index index) {
            if (node instanceof ArrayNode array && index.index() < array.size()) {
                out.add(child(frame, Integer.toString(index.index()), array.get(index.index()),
                        MatchSlot.element(array, index.index())));
            }
        }
        else { // Wildcard
            addWildcardChildren(frame, out);
        }
    }

    /**
     * Applies {@code selector} at every level from {@code frame} downwards, depth-first in
     * document order.
     */
    private static void expandDescendant(Frame frame, Selector selector, List<Frame> out) {
        expandAt(frame, selector, out);
        JsonNode node = frame.node;
        if (node instanceof ObjectNode object) {
            for (Iterator<Map.Entry<String, JsonNode>> it = object.properties().iterator(); it.hasNext();) {
                Map.Entry<String, JsonNode> entry = it.next();
                Frame child = child(frame, entry.getKey(), entry.getValue(),
                        MatchSlot.property(object, entry.getKey()));
                expandDescendant(child, selector, out);
            }
        }
        else if (node instanceof ArrayNode array) {
            for (int i = 0; i < array.size(); i++) {
                Frame child = child(frame, Integer.toString(i), array.get(i), MatchSlot.element(array, i));
                expandDescendant(child, selector, out);
            }
        }
    }

    private static void addWildcardChildren(Frame frame, List<Frame> out) {
        JsonNode node = frame.node;
        if (node instanceof ObjectNode object) {
            for (Iterator<Map.Entry<String, JsonNode>> it = object.properties().iterator(); it.hasNext();) {
                Map.Entry<String, JsonNode> entry = it.next();
                out.add(child(frame, entry.getKey(), entry.getValue(), MatchSlot.property(object, entry.getKey())));
            }
        }
        else if (node instanceof ArrayNode array) {
            for (int i = 0; i < array.size(); i++) {
                out.add(child(frame, Integer.toString(i), array.get(i), MatchSlot.element(array, i)));
            }
        }
    }

    private static Frame child(Frame parent, String token, JsonNode child, MatchSlot slot) {
        DepthGuard.check(parent.depth + 1);
        List<String> tokens = new ArrayList<>(parent.tokens.size() + 1);
        tokens.addAll(parent.tokens);
        tokens.add(token);
        return new Frame(child, tokens, parent.depth + 1, slot);
    }

    /**
     * A position on the walk frontier: the node, its raw locator tokens (unescaped — escaping
     * happens in {@link Locator#build}), its depth and the slot {@link Match#replace} writes
     * through.
     */
    private static final class Frame {
        private final JsonNode node;
        private final List<String> tokens;
        private final int depth;
        private final MatchSlot slot;

        private Frame(JsonNode node, List<String> tokens, int depth, MatchSlot slot) {
            this.node = node;
            this.tokens = tokens;
            this.depth = depth;
            this.slot = slot;
        }
    }
}
