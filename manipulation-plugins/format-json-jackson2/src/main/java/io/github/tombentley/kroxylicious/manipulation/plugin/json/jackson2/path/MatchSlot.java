/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Where a matched node splices in on {@code replace}: an object member (parent + property, order
 * preserved), an array element (parent + index), or the root (a one-element holder whose contents
 * {@code JsonPathBinding.forEachMatch} returns to the caller). Exactly one of {@code parentObject},
 * {@code parentArray}, {@code rootHolder} is non-null.
 */
final class MatchSlot {

    @Nullable
    private final ObjectNode parentObject;
    @Nullable
    private final String property;
    @Nullable
    private final ArrayNode parentArray;
    private final int index;
    @Nullable
    private final JsonNode[] rootHolder;

    private MatchSlot(@Nullable ObjectNode parentObject, @Nullable String property, @Nullable ArrayNode parentArray,
                      int index, @Nullable JsonNode[] rootHolder) {
        this.parentObject = parentObject;
        this.property = property;
        this.parentArray = parentArray;
        this.index = index;
        this.rootHolder = rootHolder;
    }

    static MatchSlot root(JsonNode[] rootHolder) {
        return new MatchSlot(null, null, null, -1, rootHolder);
    }

    static MatchSlot property(ObjectNode parent, String property) {
        return new MatchSlot(parent, property, null, -1, null);
    }

    static MatchSlot element(ArrayNode parent, int index) {
        return new MatchSlot(null, null, parent, index, null);
    }

    void replace(JsonNode node) {
        if (rootHolder != null) {
            rootHolder[0] = node;
        }
        else if (parentObject != null && property != null) {
            parentObject.set(property, node);
        }
        else if (parentArray != null) {
            parentArray.set(index, node);
        }
        else {
            throw new IllegalStateException("match slot is unbound");
        }
    }
}
