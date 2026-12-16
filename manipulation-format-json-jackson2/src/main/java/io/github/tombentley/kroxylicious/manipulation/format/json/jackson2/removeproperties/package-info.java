/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The {@code JsonRemoveProperties} transformation of the Jackson 2 JSON flavour: removes the properties named by
 * configured JSONPaths from each payload. See {@link JsonRemoveProperties} for the Proxy User-facing contract; the
 * plugin name is the simple class name.
 *
 * <p>Package-private machinery that only this transformation uses lives here rather than in the shared
 * {@code jackson2} root package — {@code TolerantJacksonJsonNodeJsonProvider}, the Jayway provider that tolerates
 * out-of-range array indices on the write path (a no-match there means "nothing to remove", never a legitimate
 * edit). The codec and the shared mapper machinery stay in the root package; nothing in this package is an API.
 * </p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.removeproperties;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
