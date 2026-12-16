/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The wire containment of the Confluent family: {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming}
 * reads and writes the magic-byte envelope (one {@code 0x00} byte, a big-endian int32 schema id, then the
 * payload verbatim).
 *
 * <p>Framing is wire-only. It never reaches the network, a registry or a cache; pairing an id with a schema
 * is the registry client's job, and the enforcer/codecs layer their policies on top. A buffer that does not
 * carry the envelope is <em>not framed</em> — not corrupt, not a registry failure — and the caller decides
 * what that means.</p>
 *
 * <p>This package deliberately holds no codecs. Codecs live in their encoding's format module (e.g.
 * {@code manipulation-format-avro-generic}); module dependencies run format → framing, never the reverse.
 * A header-carried schema id framing ({@code HeaderIdFraming}) lands here as an additional class when its
 * consumer does (see issue D) — never as a separate module; family members share the envelope and the
 * registry identity or they are not the same family.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
