/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The AVRO (generic datum tree) format module: the schema compiler the registry fetch path resolves for
 * {@code AVRO} documents, and the Avro arm of the payload pipeline's read stage.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler
 * AvroSchemaCompiler} is discovered by the proxy runtime as a {@code @Plugin} of the schema model's
 * {@code SchemaCompiler} plugin type (listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler}); it is
 * the open extension point for the flavor, not a code path inside a client. Its artifact is
 * {@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser
 * AvroSchemaParser}: a {@code PayloadParser<Object>} owning the strict pre-flight walk (bounded item budget,
 * bounded nesting depth) and the materialising read — one object serving the pipeline's read steps; for a caller
 * holding the materialised datum, {@code AvroSchemaParser#validate(Object, ParseOptions)} checks the tree
 * structurally (union resolution as the writer does it, record fields by position, enum symbols within the
 * schema's, fixed sizes exact) without re-decoding — one decode per member across the pipeline. The raw
 * type ({@code AVRO}) and the tree token ({@code avro-generic}) are stable; the artifact exposes the compiled
 * schema for the codec plan.</p>
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.ReadAvro ReadAvro} is the
 * Avro arm of the read stage, discovered by the proxy runtime as a {@code @Plugin} of the SPI's
 * {@code PayloadTransformService} plugin type (listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService};
 * the plugin type name is {@code ReadAvro}). It requires a member a resolving step has already attached an
 * identity to ({@code Payload.SchemaTagged} of raw type AVRO, with the compiled entry riding it), decodes the
 * member exactly once — binary through the bounded validating artifact read (the pre-flight walk always on),
 * Avro JSON through Avro's own JSON decoder — and produces a {@code Payload.Tree} tagged with the shell for
 * the member's framing, retaining the original member bytes verbatim. The wire encoding is a reader concern;
 * it is configured here, never on the resolver.</p>
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.WriteAvro WriteAvro} is the
 * Avro arm of the write stage, discovered by the proxy runtime as a {@code @Plugin} of the same plugin type
 * (the plugin type name is {@code WriteAvro}). It re-tags a tree an AVRO member was read into with the writer
 * codec selected by its configuration — {@code encoding: binary} (the default) or {@code json}; the member's
 * identity (id and entry) is never retargeted. Where the carried encoding is observable (a framed member) and
 * already equals the configured one, the member transits reference-identical; an unframed member is always
 * re-tagged, and the boundary re-encodes at most once. It touches no registry.</p>
 *
 * <p>Also here: the codecs — {@code AvroGenericCodec} (Avro binary, framing-free) and {@code AvroJsonCodec}
 * (Avro JSON) — and the framing shells, one final class per (framing × encoding): {@code
 * ConfluentAvroGenericCodec}, {@code HeaderAvroGenericCodec}, {@code ConfluentAvroJsonCodec}, {@code
 * HeaderAvroJsonCodec} — tagged {@code (ShellClass, id)}, schema-scoped, never shaded or relocated — plus
 * {@code AvroFramedShells}, the family × encoding → shell selector. Framing primitives live in
 * {@code manipulation-registry-confluent}. Registry access at record time is confined to the resolving head —
 * this module never touches it.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
