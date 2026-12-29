/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The AVRO (generic datum tree) format module: the schema compiler the registry fetch path resolves for
 * {@code AVRO} documents.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler
 * AvroSchemaCompiler} is discovered by the proxy runtime as a {@code @Plugin} of the schema model's
 * {@code SchemaCompiler} plugin type (listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler}); it is
 * the open extension point for the flavor, not a code path inside a client. Its artifact is
 * {@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser
 * AvroSchemaParser}: a {@code PayloadParser<Object>} owning the strict pre-flight walk (bounded item budget,
 * bounded nesting depth) and the materialising read — one object serving the pipeline's head step; for a caller
 * holding the materialised datum, {@code AvroSchemaParser#validate(Object, ParseOptions)} checks the tree
 * structurally (union resolution as the writer does it, record fields by position, enum symbols within the
 * schema's, fixed sizes exact) without re-decoding — one decode per member across the pipeline. The raw
 * type ({@code AVRO}) and the tree token ({@code avro-generic}) are stable; the artifact exposes the compiled
 * schema for the codec plan.</p>
 *
 * <p>What is deliberately not here: codecs (they belong to their own modules), framing (see
 * {@code manipulation-framing-confluent}), registry access (a fetch-time compiler, never a record-time
 * collaborator) and header-carried ids.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
