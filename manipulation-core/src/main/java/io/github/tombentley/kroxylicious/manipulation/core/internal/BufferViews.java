/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.internal;

import java.nio.ByteBuffer;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Helpers for the buffer-view contract stated in the {@code manipulation.core.record} package documentation:
 * every buffer the views hand out is an independent read-only view; position and limit belong to the caller.
 *
 * <p>Internal to the project: public only so the edit model and the wire encoder (in {@code manipulation-filter})
 * can share the canonical form across modules. Never part of the plugin-facing contract and never covered by the
 * SPI-compatibility policy; plugins must not reference it (the plugin build enforces this).</p>
 *
 * <p>The shared, private form of a buffer is "canonical": read-only, positioned at 0 with limit = remaining.
 * Content is shared, never copied. A fresh view is one {@link ByteBuffer#slice()} away.</p>
 */
public final class BufferViews {

    private BufferViews() {
    }

    /**
     * Canonicalises a caller-supplied buffer into the shared private form. The content is shared, not
     * copied; the returned buffer is read-only, positioned at 0 with limit = the input's remaining.
     * @param src the buffer to canonicalise (never null)
     * @return the canonical view
     */
    public static ByteBuffer canonical(ByteBuffer src) {
        return src.asReadOnlyBuffer().slice();
    }

    /**
     * {@return a fresh, independent read-only view of a canonical buffer}
     *
     * <p>Position 0, limit = remaining; content shared. Repositioning the returned view does not affect the
     * canonical buffer or any other view of the same bytes.</p>
     */
    public static ByteBuffer fresh(ByteBuffer canonical) {
        return canonical.slice();
    }

    /**
     * {@return the canonical form of the buffer, or null if the input is null}
     * @see #canonical(ByteBuffer)
     */
    public static @Nullable ByteBuffer canonicalOrNull(@Nullable ByteBuffer src) {
        return src == null ? null : canonical(src);
    }

    /**
     * {@return a fresh view of the canonical buffer, or null if the canonical buffer is null}
     * @see #fresh(ByteBuffer)
     */
    public static @Nullable ByteBuffer freshOrNull(@Nullable ByteBuffer canonical) {
        return canonical == null ? null : fresh(canonical);
    }
}
