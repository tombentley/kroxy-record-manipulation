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
 * <p>The header-carried sibling is {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming}:
 * the identity travels in a record header as a signed big-endian integer — 4 bytes (Confluent-style) or 8 bytes
 * (Apicurio-native-style) — and the member's bytes are exactly the payload. It is wire-primitives only: the
 * caller selects the first occurrence of the configured header and hands over its bytes; the GUID-prefixed
 * 16-byte variant Confluent Platform 8.1.1+ writes ({@code __*_schema_id}) is deliberately not served — it
 * resolves through a different registry API and would be its own family. A header that is missing, null-valued
 * or of the wrong length is a permanent failure naming the header — never the header's bytes.</p>
 *
 * <p>This package deliberately holds no codecs. Codecs live in their encoding's format module (e.g.
 * {@code manipulation-format-avro-generic}); module dependencies run format → framing, never the reverse.
 * Shells compose the primitives here with the format's encode/decode (one final shell class per
 * (framing × encoding), no logic of their own).</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
