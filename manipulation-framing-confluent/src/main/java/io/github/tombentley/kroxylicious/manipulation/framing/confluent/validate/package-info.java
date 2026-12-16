/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Shared validation helpers for the Confluent framing family:
 * {@link io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate.SchemaValidation} —
 * Avro decode-validate (per-call {@code GenericDatumReader}, trailing-garbage assertion) and JSON Schema
 * validation (strict parse, dialect default 2020-12, remote {@code $ref}s never fetched).
 *
 * <p>Deliberately co-located with {@code SchemaEntry} in this module rather than split into the format
 * modules: the client compiles at fetch time (via the built-in {@code SchemaCompiler}s) and the helpers
 * consume the compiled artifact, and splitting would make the framing module depend on the format
 * modules — an inversion of the fixed dependency direction (format → framing). One copy of each rule,
 * used by the enforcer, the codecs and any future framed plugin. When format modules grow codecs that
 * subsume these rules, the Avro trailing-garbage check migrates into the codec's {@code read} and JSON
 * parse strictness into the JSON codec; the façade shrinks or is deleted at that point.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.framing.confluent.validate;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
