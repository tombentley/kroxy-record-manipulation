/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Out-of-band framing for one record member: the schema identity travels in a record header rather than in
 * the member's bytes. Implementations are created by the deframing step that read the member and are carried
 * by the framing-aware codecs that re-encode it; the record-scope bridge consults them at the write-back to
 * re-emit (or leave absent) the framing header. Plugins should not act on this type — it exists so the
 * bridge can put the framing back, not as a general-purpose header API.
 *
 * <p>There is deliberately no single "header framing format": Confluent's 16-byte schema GUID headers,
 * numeric big-endian ids (4-byte Confluent-style, 8-byte Apicurio-style) and future families differ in the
 * header name, the value width and the value encoding. A {@code Framing} captures those parameters for its
 * family, so the boundary re-framer and the resolver never guess at them. The matching in-band framing
 * (a prefix such as the Confluent magic byte) is not described by this type: it re-emits through the
 * payload's bytes and needs no header work. Families whose framing is in-band therefore report
 * {@link #header()} as {@code null} — see {@link Payload#framing()}.</p>
 */
public interface Framing {

    /**
     * The framing family token, for logging and diagnostics, e.g. {@code "confluent"} (magic byte prefix) or
     * {@code "header"} (header-carried id). New families add tokens; an unrecognised token is not an error
     * anywhere in this contract.
     * @return the family token (never null)
     */
    String family();

    /**
     * The number of bytes before the actual data begins, for in-band framing; {@code 0} for out-of-band
     * (header) framing. Slicing the full member bytes at this offset yields the bytes the format's parser
     * expects.
     * @return the prefix length ({@code >= 0})
     */
    int prefixLength();

    /**
     * The name of the record header carrying the identity, or {@code null} for in-band framing.
     * @return the header name, or null when the framing is in-band
     */
    @Nullable
    String header();

    /**
     * The width of the identity on the wire, in bytes — {@code 4} for the magic-byte framing's int32 id and
     * for a 4-byte header id, {@code 8} for an 8-byte header id, and whatever a future family defines. The
     * boundary does not use this; it exists for families that construct one another's codecs (a re-framing
     * step building a target shell for the carried family).
     * @return the identity width in bytes ({@code > 0})
     */
    int idBytes();

    /**
     * The encoding of the member payload within the framing — for example {@code "binary"} or
     * {@code "json"} for Avro, {@code "strict"} for JSON Schema. Used by a re-framing step to select the
     * target codec unambiguously when the caller does not name one; the value is whatever the owning
     * codec reports, and is opaque to this contract.
     * @return the encoding token (never null)
     */
    String encoding();

    /**
     * Encodes the given carried identity for re-emission in this family's framing. For an in-band family the
     * result is the framing prefix ({@code prefixLength() == result.length}); for an out-of-band family the
     * bytes of the header value. The object passed is the payload's {@link Payload#schemaId()} — a
     * {@link SchemaId} such as {@code ContentId} for registry-content-id families, or the family's own
     * implementation for anything else (e.g. a GUID-typed id); families reject what they do not understand with a
     * {@code PermanentTransformException} naming the encoding, never with an opaque cast failure.
     * @param schemaId the carried identity (never null)
     * @return the framing bytes for the identity (never null)
     */
    byte[] encode(Object schemaId);
}
