/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.removeproperties;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.jayway.jsonpath.spi.json.JacksonJsonNodeJsonProvider;

/**
 * A {@code JacksonJsonNodeJsonProvider} that tolerates out-of-range array indices on the write path. Jayway's
 * own provider checks bounds only when reading: {@code read} of a definite out-of-range index like {@code $.a[5]}
 * yields no match (a silent no-op, as documented), but {@code map} of the same path dereferences the index and
 * the underlying Jackson {@code ArrayNode.set} throws {@code IndexOutOfBoundsException} — turning a documented
 * no-match into a failed record. During removal, an out-of-range index is exactly "nothing to remove", so the
 * write is dropped instead of throwing.
 */
final class TolerantJacksonJsonNodeJsonProvider extends JacksonJsonNodeJsonProvider {

    @Override
    public void setArrayIndex(Object array, int index, Object newValue) {
        ArrayNode arrayNode = (ArrayNode) array;
        // upstream semantics: index == size appends (evaluation builds its result arrays this way), index < size
        // replaces. Only an index beyond that is a no-match we may silently drop — never a legitimate operation.
        if (index < 0 || index > arrayNode.size()) {
            return;
        }
        super.setArrayIndex(array, index, newValue);
    }
}
