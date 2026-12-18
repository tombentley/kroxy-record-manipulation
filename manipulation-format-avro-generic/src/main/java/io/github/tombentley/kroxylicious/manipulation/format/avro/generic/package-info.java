/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The AVRO (generic datum tree) format module: the schema compiler the registry fetch path resolves for
 * {@code AVRO} documents, and the shared Avro decode-validation helpers.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler
 * AvroSchemaCompiler} is discovered by the proxy runtime as a {@code @Plugin} of the schema model's
 * {@code SchemaCompiler} plugin type (listed in
 * {@code META-INF/services/io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler}); it is
 * the open extension point for the flavor, not a code path inside a client. Its artifact is, transitionally,
 * the raw {@code org.apache.avro.Schema} — the Avro format plan recasts it as a {@code PayloadParser<Object>}
 * with the allocation-free pre-flight walk; the raw type ({@code AVRO}) and the tree token
 * ({@code avro-generic}) survive that recast unchanged.</p>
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
