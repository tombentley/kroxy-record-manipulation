/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.util.List;

import io.kroxylicious.kafka.common.record.internal.Record;

import io.github.tombentley.kroxylicious.manipulation.core.internal.BufferViews;
import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordView;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A {@link RecordView} backed by the upstream {@link Record}. Key and value are the record's own
 * (zero-copy) buffers, canonicalised to read-only views positioned at 0; each accessor call returns a
 * fresh independent view of the content.
 */
final class RecordViewImpl implements RecordView {

    private final Record record;
    private @Nullable List<HeaderView> headers;
    private boolean keyResolved;
    private @Nullable ByteBuffer key;
    private boolean valueResolved;
    private @Nullable ByteBuffer value;

    RecordViewImpl(Record record) {
        this.record = record;
    }

    @Override
    public long offset() {
        return record.offset();
    }

    @Override
    public long timestamp() {
        return record.timestamp();
    }

    @Override
    public int sequence() {
        return record.sequence();
    }

    @Override
    public boolean hasKey() {
        return record.hasKey();
    }

    @Override
    @Nullable
    public ByteBuffer key() {
        if (!keyResolved) {
            // Lazily canonicalised and cached: the content is fixed for the record. A fresh view is handed
            // out per call; views are used for a single record's transform on one thread, and a racing
            // double-wrap would be benign anyway.
            key = BufferViews.canonicalOrNull(record.key());
            keyResolved = true;
        }
        return BufferViews.freshOrNull(key);
    }

    @Override
    public boolean hasValue() {
        return record.hasValue();
    }

    @Override
    @Nullable
    public ByteBuffer value() {
        if (!valueResolved) {
            // Lazily canonicalised and cached: the content is fixed for the record. A fresh view is handed
            // out per call; see key() for the caching rationale.
            value = BufferViews.canonicalOrNull(record.value());
            valueResolved = true;
        }
        return BufferViews.freshOrNull(value);
    }

    @Override
    public List<HeaderView> headers() {
        // Lazily wrapped and cached: records whose headers nobody reads pay nothing. Views are used for a
        // single record's transform on one thread; a racing double-wrap would be benign anyway.
        List<HeaderView> view = headers;
        if (view == null) {
            view = HeaderConversions.fromWire(record.headers());
            headers = view;
        }
        return view;
    }

    @Override
    public int sizeInBytes() {
        return record.sizeInBytes();
    }
}
