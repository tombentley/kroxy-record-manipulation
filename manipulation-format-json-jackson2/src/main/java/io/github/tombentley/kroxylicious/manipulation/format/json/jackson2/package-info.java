/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The JSON format plugin for record manipulation: a Jackson 2 codec for the payload-scope SPI, and the JSON
 * operations shipped with it.
 *
 * <p>{@link io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonCodec} reads and writes
 * <a href="https://www.rfc-editor.org/rfc/rfc8259">RFC 8259</a> documents as Jackson 2 {@code JsonNode} trees,
 * tagged with the codec's own class and a null schema key (JSON is schemaless).
 * {@link io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonRemoveProperties} removes the properties
 * named by configured JSONPaths, and {@link io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonApplyPatch}
 * applies a configured <a href="https://www.rfc-editor.org/rfc/rfc6902">RFC 6902</a> JSON Patch document — typically
 * nested under an {@code ApplyTo} record-scope step.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
