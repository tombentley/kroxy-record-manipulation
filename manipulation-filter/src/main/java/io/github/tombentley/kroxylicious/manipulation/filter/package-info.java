/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * The record-manipulation filter plugin for the Kroxylicious proxy: a Kroxylicious {@code FilterFactory}
 * plugin that rewrites Kafka records in flight.
 *
 * <p>Configured manipulations ({@code when}/{@code then} pairs) are compiled at startup into immutable runtime
 * forms; at request time, partitions whose topic and direction match are transformed and unmatched partitions
 * are forwarded untouched.</p>
 *
 * <p>This module is internal to the project: it is not covered by the SPI-compatibility policy and may change
 * in any release. Its Proxy User-facing identifier is the Kroxylicious plugin type name ({@code RecordManipulation});
 * Proxy Users reference it by implementation name in the proxy configuration, so renaming it is a compatibility
 * break even though it is not an API break. Unmatched messages are forwarded untouched and are never charged
 * to the inflight budget; matched messages reserve an estimated permit before processing and release it on
 * every completion path.</p>
 *
 * <p>Packages: {@code config} carries the configuration model; {@code service} carries the plugin interface for
 * shared named services. The record-axis pipeline, the per-step stage input and the ApplyTo bridge (the
 * record-scope-to-payload-scope device) live in this package; the pipeline construction classes are package-private, while
 * {@link ConfiguredStep} and {@link ApplyTo} are public by design — the former is part of the compiled
 * manipulation, the latter is the bridge plugin.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.filter;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
