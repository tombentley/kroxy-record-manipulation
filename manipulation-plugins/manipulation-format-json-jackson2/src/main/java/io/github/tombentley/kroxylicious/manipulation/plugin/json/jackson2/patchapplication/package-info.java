/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The {@code JsonPatchApplication} transformation of the Jackson 2 JSON flavour: applies a configured
 * <a href="https://www.rfc-editor.org/rfc/rfc6902">RFC 6902</a> JSON Patch document to each payload. See
 * {@link JsonPatchApplication} for the Proxy User-facing contract; the plugin name is the simple class name.
 *
 * <p>The codec and the shared mapper machinery stay in the root {@code jackson2} package; nothing in this
 * package is an API.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.patchapplication;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
