/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The schema topic: the schema model a registry serves, below any framing family and above any format. Not a
 * plugin, not a codec, not a registry client — the shared vocabulary they all speak. Mixed kinds by design:
 * typed ids travel in {@code core.payload} alongside this package's tree types, the compiler extension point
 * and the container an entry travels as — the topic, not a kind of thing. No Kroxylicious dependency.</p>
 *
 * <p><b>Audience and coverage.</b> This package is covered by the SPI-compatibility policy (it is part of
 * {@code manipulation.core.**}, minus the {@code core.internal} carve-out): from the freezing release, evolution
 * is additive-only.</p>
 *
 * <p>The pieces:</p>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId} — the typed schema-id
 *       namespace, an SPI type ({@code core.payload}); ids are records with value equality that holds across
 *       JVMs, minted at the resolution seam and never per record. This project ships the two 4-byte registry
 *       families — {@link io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId}
 *       (Confluent, and Apicurio ccompat in its default {@code contentId} mode) and
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32} (Apicurio ccompat in
 *       {@code globalId} mode) — plus {@link io.github.tombentley.kroxylicious.manipulation.core.payload.FileSchemaId}
 *       (content-hash identity for a configured schema document);</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.schema.TreeType} — the tree ecosystem an
 *       artifact speaks (Jackson 2/3 trees differ; Avro and Protobuf have no usable common top type). Open —
 *       third parties implement theirs — with stable lower-case tokens unique across loaded compilers;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompiler} — the open
 *       extension point for «compile a registry-served schema document into an artifact»: a
 *       {@code PayloadParser} is the artifact this project's format modules produce. Compilation happens at
 *       fetch time, never at record time; the failure contract is unrestricted (callers wrap); the wiring
 *       of configuration to a compiler uses the two-phase contract of ADR 0021, with
 *       {@link io.github.tombentley.kroxylicious.manipulation.core.schema.CompilerInitialization} as the
 *       value-equal token;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry} — the open container
 *       an entry travels as: typed id, verbatim raw type, and the per-flavor outcomes recorded at fetch
 *       time. A flavor that failed to compile is recorded as failed — fail closed for that flavor, other
 *       flavors of the same id served normally;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaCompilers} — the pure
 *       resolver over a supplied collection: the immutable case-insensitive
 *       {@code (rawSchemaType, TreeType) → SchemaCompiler} map. No discovery; duplicates fail
 *       configuration naming both classes and code sources; token uniqueness enforced separately.</li>
 * </ul>
 *
 * <p>What is deliberately not here: framing, HTTP, caching and coalescing (the framing modules and the
 * registry client), codecs, and any rule bodies — validation is parsing, and the artifact is the parser.
 * The failure types live in {@code core.error}. Nothing in this package performs I/O; the only
 * inputs are what the caller hands in.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.core.schema;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
