/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The framing pipeline for payload-scope steps: {@link io.github.tombentley.kroxylicious.manipulation.frame.Deframe}
 * strips framing once, at the head; every step behind it sees an unframed member whose schema identity rides the
 * payload. {@link io.github.tombentley.kroxylicious.manipulation.frame.Reframe} is the explicit format/schema
 * change capability: it re-tags the payload for a target schema id under the same (or another) encoding.
 *
 * <h2>What this is for</h2>
 * <p>Framing used to be re-implemented inside every framed plugin (framing {@code require} → fetch → parse).
 * This module owns it instead: one built-in head step ({@code Deframe}) produces a tree-backed payload tagged
 * {@code (ShellCodec, schema id)} and carrying the fetched entry as its resolved schema; every plugin behind the
 * head is framing-free and decodes through {@code context.read(codec)} with a codec built for that
 * {@code (shell, id)} pair — one parse per member across the whole chain, and the registry artifact is fetched
 * once per id (coalesced, per-step fetches hit the poison-cached entry).</p>
 *
 * <h2>Two framing families in this module</h2>
 * <p>{@code confluent} — the magic-byte envelope: one {@code 0x00} byte, a big-endian int32 schema id, then the
 * payload (Apicurio ccompat serves this too). {@code header} — the identity travels in a record header as a
 * signed big-endian integer (4 bytes, Confluent-style, or 8 bytes, Apicurio-native-style); the member's bytes
 * are exactly the payload. The header itself is left on the wire untouched by every payload-scope step; the
 * record-scope bridge rewrites it at the write-back when (and only when) the carried identity changed.
 * Confluent Platform 8.1.1+'s 16-byte schema GUID headers are deliberately not served here — that format
 * resolves through a different registry API and would be its own family. AWS Glue is out of scope; a
 * {@code manipulation-framing-glue} module would bring its own shells rather than extend this one.</p>
 *
 * <h2>Threat model</h2>
 * <p>Trusted: the Proxy User's configuration, the proxy runtime, and every plugin on the classpath. Untrusted:
 * Kafka clients, the schema registry, and record bytes. Decoding at the head always runs through a bounded
 * registry-compiled artifact (Avro: pre-flight walk on, {@code avroMaxDecodedItems}-bounded; JSON: strict
 * Jackson, plus the artifact's own checks downstream). Failure output carries code + locator only, never payload
 * content. See the module README for the full threat model.</p>
 *
 * <p>Shell codecs and their framing descriptors are part of the identity rules: the shells are never shaded or
 * relocated. A shaded duplicate silently deopts tag reuse to re-encode+parse; it never corrupts.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.frame;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
