/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter.engine;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;

import io.github.tombentley.kroxylicious.manipulation.core.record.HeaderView;

/**
 * Package-private conversions between the Kroxylicious wire header representation and {@link HeaderView},
 * the one header type the engine and the plugin contracts speak.
 */
final class HeaderConversions {

    private HeaderConversions() {
    }

    /**
     * Wraps the wire headers as read-only views sharing the records' byte arrays (no copy). The list is
     * unmodifiable.
     * @param headers the wire headers (never null)
     * @return the header views
     */
    static List<HeaderView> fromWire(Header[] headers) {
        List<HeaderView> views = new ArrayList<>(headers.length);
        for (Header header : headers) {
            byte[] value = header.value();
            views.add(new HeaderView(header.key(), value == null ? null : ByteBuffer.wrap(value).asReadOnlyBuffer()));
        }
        return Collections.unmodifiableList(views);
    }

    /**
     * Materialises the views as wire headers for the encoder. Copies each value by absolute index — the
     * views' positions and limits are irrelevant; the encoder writes the bytes, it does not keep them.
     * @param headers the header views (never null)
     * @return the wire headers
     */
    static Header[] toWire(List<HeaderView> headers) {
        Header[] out = new RecordHeader[headers.size()];
        for (int i = 0; i < out.length; i++) {
            HeaderView view = headers.get(i);
            ByteBuffer value = view.value();
            byte[] bytes = null;
            if (value != null) {
                int start = value.position();
                int len = value.remaining();
                bytes = new byte[len];
                for (int j = 0; j < len; j++) {
                    bytes[j] = value.get(start + j);
                }
            }
            out[i] = new RecordHeader(view.name(), bytes);
        }
        return out;
    }
}
