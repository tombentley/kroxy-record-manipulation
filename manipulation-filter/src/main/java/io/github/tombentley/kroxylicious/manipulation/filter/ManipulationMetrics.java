/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Metrics;

/**
 * The meters published by the manipulation filter. The meters are resolved through the micrometer global registry
 * (which caches by name and tags), so calling the factory methods per message is cheap and idiomatic.
 */
public final class ManipulationMetrics {

    private ManipulationMetrics() {
        // utility class
    }

    /** The name of the metric label holding the virtual cluster name. */
    public static final String VIRTUAL_CLUSTER_LABEL = "virtual_cluster";
    /** The name of the metric label holding the direction records were travelling in. */
    public static final String DIRECTION_LABEL = "direction";
    /** The name of the metric label holding the absorbing plugin's configured name, or the terminal policy's wire name. */
    public static final String ABSORBER_LABEL = "absorber";

    /** The name of the metric label holding the error policy in effect when a failure was observed. */
    public static final String POLICY_LABEL = "policy";
    /** The name of the metric label holding the category of a failure. */
    public static final String CATEGORY_LABEL = "category";

    /** The name of the counter of records processed by the manipulation pipeline. */
    public static final String RECORDS = "manipulation.core.record";
    /** The name of the counter of failures observed while applying manipulations. */
    public static final String ERRORS = "manipulation.errors";
    /** The name of the counter of failures absorbed while applying manipulations. */
    public static final String ABSORBED = "manipulation.absorbed";
    /** The name of the counter of topic-id-to-name mapping failures (produce v13+/fetch v13+). */
    public static final String NAME_MAPPING_FAILURES = "manipulation.name_mapping_failures";

    /**
     * The counter of records processed by the manipulation pipeline.
     * @param clusterName the virtual cluster name
     * @param direction the direction the records are travelling in ({@code INTO_CLUSTER} or {@code OUT_OF_CLUSTER})
     * @return the counter
     */
    public static Counter recordsCounter(String clusterName, String direction) {
        return Counter.builder(RECORDS)
                .description("The number of records processed by the manipulation pipeline.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(DIRECTION_LABEL, direction)
                .register(Metrics.globalRegistry);
    }

    /**
     * The counter of failures observed while applying manipulations. Incremented once per absorption by a block's
     * {@code passthrough}/{@code drop} catch and once per failed partition under {@code fail}/{@code respond}.
     * A record is counted once per failed manipulation (block), not once overall. Absorptions are additionally
     * counted, with the absorber's name, in
     * {@link #absorbedCounter(String, String, String, String)}.
     * @param clusterName the virtual cluster name
     * @param direction the direction the records were travelling in ({@code INTO_CLUSTER} or {@code OUT_OF_CLUSTER})
     * @param policy the error policy in effect for the failing manipulation, lowercase ({@code fail}, {@code drop},
     *               {@code respond} or {@code passthrough})
     * @param category the failure category; {@code permanent} or {@code temporary}
     * @return the counter
     */
    public static Counter errorsCounter(String clusterName, String direction, String policy, String category) {
        return Counter.builder(ERRORS)
                .description("The number of failures observed while applying manipulations.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(DIRECTION_LABEL, direction)
                .tag(POLICY_LABEL, policy)
                .tag(CATEGORY_LABEL, category)
                .register(Metrics.globalRegistry);
    }

    /**
     * The counter of failures absorbed while applying manipulations. Incremented once per absorption, whether
     * the absorber was a step whose {@code recover} completed normally or a block's {@code onError} policy
     * (a record may absorb once per failed manipulation).
     * @param clusterName the virtual cluster name
     * @param direction the direction the records were travelling in ({@code INTO_CLUSTER} or {@code OUT_OF_CLUSTER})
     * @param absorber the configured name of the absorber: the plugin name of the step that absorbed the failure,
     *                 or the wire name of the policy that absorbed it ({@code passthrough}, {@code drop}).
     *                 Bounded by the configuration, never by record content.
     * @param category the category of the absorbed failure; {@code permanent} or {@code temporary}
     * @return the counter
     */
    public static Counter absorbedCounter(String clusterName, String direction, String absorber, String category) {
        return Counter.builder(ABSORBED)
                .description("The number of failures absorbed while applying manipulations.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(DIRECTION_LABEL, direction)
                .tag(ABSORBER_LABEL, absorber)
                .tag(CATEGORY_LABEL, category)
                .register(Metrics.globalRegistry);
    }

    /**
     * The counter of topic-id-to-name mapping failures. When the proxy cannot resolve the name for a topic id
     * (produce v13+, fetch v13+), the affected topics are left untouched; this counter records that it happened.
     * @param clusterName the virtual cluster name
     * @param direction the direction the message was travelling in ({@code INTO_CLUSTER} or {@code OUT_OF_CLUSTER})
     * @return the counter
     */
    public static Counter nameMappingFailuresCounter(String clusterName, String direction) {
        return Counter.builder(NAME_MAPPING_FAILURES)
                .description("The number of topic-id-to-name mapping failures; the affected topics were left untouched.")
                .tag(VIRTUAL_CLUSTER_LABEL, clusterName)
                .tag(DIRECTION_LABEL, direction)
                .register(Metrics.globalRegistry);
    }
}
