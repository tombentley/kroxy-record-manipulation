/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The framing pipeline for payload-scope steps: {@link io.github.tombentley.kroxylicious.manipulation.frame.SchemaResolution}
 * resolves the schema identity at the head of the pipeline, once — fetching the framed member's registry entry,
 * or attaching a schema by configuration (a file compiled at configure time, or a registry reference probed
 * at configure time) — and does <em>no</em> parsing: the framing prefix is stripped, the entry rides the payload,
 * and every step behind the head sees a pre-parse member. {@link io.github.tombentley.kroxylicious.manipulation.frame.Deframe}
 * is the fused predecessor (frame strip + parse), kept until the readers land. {@code Reframe} is the slim
 * re-targeting step: it re-tags a member a resolving step has seen for a target registry content id under the
 * same framing family and (optionally) a different encoding; with no {@code targetService} it performs no
 * registry I/O at all.
 *
 * <h2>What this is for</h2>
 * <p>Framing used to be re-implemented inside every framed plugin (framing {@code require} → fetch → parse).
 * This module owns it instead: one built-in head step ({@code SchemaResolution}, or the fused {@code Deframe})
 * produces a pre-parse payload carrying the fetched entry as its resolved schema; every plugin behind the
 * head is framing-free and decodes through the carried entry — one fetch per id per cache
 * lifetime, and (once the readers land) one parse per member across the whole chain, with the registry
 * artifact fetched once per id.</p>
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
 * <p>Trusted: the Proxy User's configuration (including a configured schema file — read once, at configure
 * time, bounded to 8 MiB), the proxy runtime, and every plugin on the classpath. Untrusted: Kafka clients, the
 * schema registry, and record bytes. Header-framed decoding bounds arrive with the readers; a resolution-only
 * head performs no decode at all. Failure output carries code + locator only, never payload content or schema
 * text. See the module README for the full threat model.</p>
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
