/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.path.core.Match;

/**
 * The JSON binding's {@link Match} implementation.
 *
 * <p>Binding-pinned types: {@link #value()} is the matched {@link JsonNode}, by reference;
 * {@link #position()} is a {@code Class<? extends JsonNode>} — the runtime class of the matched
 * node (JSON has no schema position types; the node class is the position identity).</p>
 */
final class JsonNodeMatch implements Match {

    private final JsonNode value;
    private final String locator;
    private final Class<? extends JsonNode> position;
    private final MatchSlot slot;

    JsonNodeMatch(JsonNode value, String locator, Class<? extends JsonNode> position, MatchSlot slot) {
        this.value = value;
        this.locator = locator;
        this.position = position;
        this.slot = slot;
    }

    @Override
    public String locator() {
        return locator;
    }

    @Override
    public Object value() {
        return value;
    }

    @Override
    public Object position() {
        return position;
    }

    /**
     * Splices {@code newValue} into the tree in place: an object member at its property (order
     * preserved), an array element at its index, a root replacement through the walk's return
     * value. {@code newValue} must be a {@link JsonNode}; anything else is rejected before the
     * tree is touched.
     */
    @Override
    public void replace(Object newValue) {
        if (!(newValue instanceof JsonNode node)) {
            throw new IllegalArgumentException(
                    "newValue must be a JsonNode, got " + (newValue == null ? "null" : newValue.getClass().getName()));
        }
        slot.replace(node);
    }
}
