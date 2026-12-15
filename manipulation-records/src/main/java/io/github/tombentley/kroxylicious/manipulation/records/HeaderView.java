/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.records;

import java.nio.ByteBuffer;
import java.util.Objects;

import edu.umd.cs.findbugs.annotations.Nullable;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * A read-only view of one record header — the one header type used across the engine and both plugin
 * contracts.
 *
 * <p>The name is the header's name (Kafka's {@code key}; never null). A null value means the header carries no
 * payload — a null-valued header in the record. The value is a read-only view sharing memory with the record
 * block where the header came off the wire: like every buffer obtained from the record, it is valid only until
 * the enclosing record's processing completes — do not retain it, do not mutate it, do not hand it to another
 * thread. A header built for an edit wraps the editor's bytes the same way instead of sharing wire memory; the
 * validity and read-only rules are unchanged.</p>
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
