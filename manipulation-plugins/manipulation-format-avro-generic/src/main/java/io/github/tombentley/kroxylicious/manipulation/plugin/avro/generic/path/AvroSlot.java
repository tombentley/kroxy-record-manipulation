/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import java.util.List;
import java.util.Map;

import org.apache.avro.generic.GenericRecord;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Where a matched value splices in on {@code replace}: a record field (record + field position), an array
 * element (list + index), a map value (map + key), or the root (a one-element holder whose contents
 * {@code AvroPathBinding.forEachMatch} returns to the caller). Exactly one of {@code parentRecord},
 * {@code parentArray}, {@code parentMap}, {@code rootHolder} is non-null.
 */
final class AvroSlot {

    @Nullable
    private final GenericRecord parentRecord;
    private final int fieldPos;
    @Nullable
    private final List<Object> parentArray;
    private final int index;
    @Nullable
    private final Map<Object, Object> parentMap;
    @Nullable
    private final Object key;
    @Nullable
    private final Object[] rootHolder;

    private AvroSlot(@Nullable GenericRecord parentRecord, int fieldPos, @Nullable List<Object> parentArray, int index,
                     @Nullable Map<Object, Object> parentMap, @Nullable Object key, @Nullable Object[] rootHolder) {
        this.parentRecord = parentRecord;
        this.fieldPos = fieldPos;
        this.parentArray = parentArray;
        this.index = index;
        this.parentMap = parentMap;
        this.key = key;
        this.rootHolder = rootHolder;
    }

    static AvroSlot root(Object[] rootHolder) {
        return new AvroSlot(null, -1, null, -1, null, null, rootHolder);
    }

    static AvroSlot recordField(GenericRecord parent, int fieldPos) {
        return new AvroSlot(parent, fieldPos, null, -1, null, null, null);
    }

    @SuppressWarnings("unchecked")
    static AvroSlot arrayElement(List<?> parent, int index) {
        return new AvroSlot(null, -1, (List<Object>) parent, index, null, null, null);
    }

    @SuppressWarnings("unchecked")
    static AvroSlot mapValue(Map<?, ?> parent, Object key) {
        return new AvroSlot(null, -1, null, -1, (Map<Object, Object>) parent, key, null);
    }

    void replace(@Nullable Object value) {
        if (rootHolder != null) {
            rootHolder[0] = value;
        }
        else if (parentRecord != null) {
            parentRecord.put(fieldPos, value);
        }
        else if (parentArray != null) {
            parentArray.set(index, value);
        }
        else if (parentMap != null) {
            parentMap.put(key, value);
        }
        else {
            throw new IllegalStateException("match slot is unbound");
        }
    }
}
