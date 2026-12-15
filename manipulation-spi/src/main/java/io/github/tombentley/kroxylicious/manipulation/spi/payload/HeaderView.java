/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.spi.payload;

import java.nio.ByteBuffer;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A read-only view of one record header, as handed out by {@link PayloadContext#headers()}.
 *
 * <p>The name is the header's name (Kafka's {@code key}; never null). A null value means the header carries no
 * payload — a null-valued header in the record — mirroring record scope. The value is a read-only view sharing
 * memory with the record block: like every buffer obtained from the record, it is valid only until the
 * enclosing record's processing completes — do not retain it, do not mutate it, do not hand it to another
 * thread.</p>
 *
 * @param name the header's name (never null)
 * @param value the header's value as a read-only view (null for a null-valued header)
 * @throws NullPointerException if {@code name} is null
 */
@SuppressFBWarnings("EI_EXPOSE_REP") // deliberate zero-copy view, exactly like ResolvedRecord; see the class javadoc
public record HeaderView(String name, @Nullable ByteBuffer value) {

    /**
     * Creates a header view.
     * @param name the header's name (never null)
     * @param value the header's value as a read-only view (null for a null-valued header)
     * @throws NullPointerException if {@code name} is null
     */
    public HeaderView {
        Objects.requireNonNull(name, "name must not be null");
    }
}
