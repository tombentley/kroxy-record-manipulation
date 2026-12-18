/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * <p>The schema model a registry serves, below any framing family and above any format. Not a plugin, not a
 * codec, not a registry client — the shared vocabulary they all speak. A library, unfrozen, published with
 * the project version; no Kroxylicious dependency.</p>
 *
 * <p>The pieces:</p>
 * <ul>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaId} — the registry-id
 *       namespace. Registries in one family mint the same id values, so ids are typed: records implementing
 *       the interface with value equality that holds across JVMs. This package ships the two 4-byte families
 *       this project frames today — {@link io.github.tombentley.kroxylicious.manipulation.schema.model.ContentId}
 *       (Confluent, and Apicurio ccompat in its default {@code contentId} mode) and
 *       {@link io.github.tombentley.kroxylicious.manipulation.schema.model.GlobalId32} (Apicurio ccompat in
 *       {@code globalId} mode). Other families arrive with the module or ADR that commits them
 *       ({@code GlobalId64} is only if Apicurio's legacy 8-byte envelope is ever committed; a Glue id is
 *       a separate framing module if ever committed);</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType} — the tree ecosystem an
 *       artifact speaks (Jackson 2/3 trees differ; Avro and Protobuf have no usable common top type). Open —
 *       third parties implement theirs — with stable lower-case tokens unique across loaded compilers;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler} — the open
 *       extension point for «compile a registry-served schema document into an artifact»: a
 *       {@code PayloadParser} is the artifact this project's format modules produce. Compilation happens at
 *       fetch time, never at record time; the failure contract is unrestricted (callers wrap); the wiring
 *       of configuration to a compiler uses the two-phase contract of ADR 0021, with
 *       {@link io.github.tombentley.kroxylicious.manipulation.schema.model.CompilerInitialization} as the
 *       value-equal token;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry} — the open container
 *       an entry travels as: typed id, verbatim raw type, and the per-flavor outcomes recorded at fetch
 *       time. A flavor that failed to compile is recorded as failed — fail closed for that flavor, other
 *       flavors of the same id served normally;</li>
 *   <li>{@link io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers} — the pure
 *       resolver over a supplied collection: the immutable case-insensitive
 *       {@code (rawSchemaType, TreeType) → SchemaCompiler} map. No discovery; duplicates fail
 *       configuration naming both classes and code sources; token uniqueness enforced separately.</li>
 * </ul>
 *
 * <p>What is deliberately not here: framing, HTTP, caching and coalescing (the framing modules and the
 * registry client), codecs, and any rule bodies — validation is parsing, and the artifact is the parser.
 * The failure types live in {@code schema.model.exception}. Nothing in this package performs I/O; the only
 * inputs are what the caller hands in.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.schema.model;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
