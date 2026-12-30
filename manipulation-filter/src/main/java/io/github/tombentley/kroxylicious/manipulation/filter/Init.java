/*
 * Copyright Kroxylicious Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.List;
import java.util.Map;

import io.github.tombentley.kroxylicious.manipulation.filter.budget.InflightBudget;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ErrorPolicy;
import io.github.tombentley.kroxylicious.manipulation.filter.config.ResourceControl;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * Initialization data for the manipulation filter: the compiled manipulations, the named services created at
 * startup, the configured record-axis steps (and their nested payload-scope steps), the record-transform
 * window size, the filter-wide default error policy, the resource-control configuration, and the shared
 * inflight budget.
 *
 * @param compiledManipulations the compiled manipulations, in configured order
 * @param services the named services created at startup, by name; closed by {@link #close()}
 * @param windowSize the maximum number of records whose transform is in flight at once
 * @param stepClosers close the configured steps' transforms (and any nested payload-scope transforms) at shutdown;
 *                    closed by {@link #close()} before the named services, in reverse order of creation
 * @param defaultErrorPolicy the filter-wide error policy; used for failures whose attribution does not index the
 *                           configured pipeline. Failures unattributable to any step at all fail the message
 *                           regardless of this default
 * @param resourceControl the resource-control configuration of this filter (never null)
 * @param budget the process-wide inflight budget shared by all connections of this virtual cluster (never null)
 */
public record Init(List<CompiledManipulation> compiledManipulations,
                   Map<String, AutoCloseable> services,
                   int windowSize,
                   List<AutoCloseable> stepClosers,
                   ErrorPolicy defaultErrorPolicy,
                   ResourceControl resourceControl,
                   InflightBudget budget) {

    /** A budget of the default size shared by all convenience constructors, to avoid per-construction meter churn in tests. */
    private static final InflightBudget DEFAULT_BUDGET = new InflightBudget(ResourceControl.DEFAULT_INFLIGHT_BUDGET_BYTES);

    /**
     * Creates the initialization data with no configured steps to close and the default error policy of {@code fail}.
     * @param compiledManipulations the compiled manipulations, in configured order (never null)
     * @param services the named services created at startup, by name; closed by {@link #close()} (never null)
     * @param windowSize the maximum number of records whose transform is in flight at once; must be at least 1
     */
    public Init(List<CompiledManipulation> compiledManipulations, Map<String, AutoCloseable> services, int windowSize) {
        this(compiledManipulations, services, windowSize, List.of(), ErrorPolicy.fail());
    }

    /**
     * Creates the initialization data with the given default error policy.
     * @param compiledManipulations the compiled manipulations, in configured order (never null)
     * @param services the named services created at startup, by name; closed by {@link #close()} (never null)
     * @param windowSize the maximum number of records whose transform is in flight at once; must be at least 1
     * @param defaultErrorPolicy the filter-wide error policy (never null)
     */
    public Init(List<CompiledManipulation> compiledManipulations, Map<String, AutoCloseable> services, int windowSize, ErrorPolicy defaultErrorPolicy) {
        this(compiledManipulations, services, windowSize, List.of(), defaultErrorPolicy);
    }

    /**
     * Creates the initialization data with the given default error policy.
     * @param compiledManipulations the compiled manipulations, in configured order (never null)
     * @param services the named services created at startup, by name; closed by {@link #close()} (never null)
     * @param windowSize the maximum number of records whose transform is in flight at once; must be at least 1
     * @param stepClosers the step closers; closed by {@link #close()} (never null)
     * @param defaultErrorPolicy the filter-wide error policy (never null)
     */
    public Init(List<CompiledManipulation> compiledManipulations, Map<String, AutoCloseable> services, int windowSize,
                List<AutoCloseable> stepClosers, ErrorPolicy defaultErrorPolicy) {
        this(compiledManipulations, services, windowSize, stepClosers, defaultErrorPolicy, ResourceControl.DEFAULTS, DEFAULT_BUDGET);
    }

    /**
     * Creates the initialization data with the given resource-control configuration. A budget of the configured
     * size is created for this filter.
     * @param compiledManipulations the compiled manipulations, in configured order (never null)
     * @param services the named services created at startup, by name; closed by {@link #close()} (never null)
     * @param windowSize the maximum number of records whose transform is in flight at once; must be at least 1
     * @param stepClosers the step closers; closed by {@link #close()} (never null)
     * @param defaultErrorPolicy the filter-wide error policy (never null)
     * @param resourceControl the resource-control configuration (never null)
     */
    public Init(List<CompiledManipulation> compiledManipulations, Map<String, AutoCloseable> services, int windowSize,
                List<AutoCloseable> stepClosers, ErrorPolicy defaultErrorPolicy, ResourceControl resourceControl) {
        this(compiledManipulations, services, windowSize, stepClosers, defaultErrorPolicy,
                java.util.Objects.requireNonNull(resourceControl, "resourceControl must not be null"),
                new InflightBudget(resourceControl.inflightBudgetBytes()));
    }

    /**
     * Copies the collections defensively, validates the window size, and requires a default error policy, the
     * resource-control configuration and the budget.
     */
    public Init {
        compiledManipulations = List.copyOf(compiledManipulations);
        services = Map.copyOf(services);
        stepClosers = List.copyOf(stepClosers);
        java.util.Objects.requireNonNull(defaultErrorPolicy, "defaultErrorPolicy must not be null");
        java.util.Objects.requireNonNull(resourceControl, "resourceControl must not be null");
        java.util.Objects.requireNonNull(budget, "budget must not be null");
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be at least 1 (was " + windowSize + ")");
        }
    }

    /**
     * Closes the configured steps, then the named services, each in reverse order of creation. Steps may depend
     * on services, so steps are closed first. Every resource is closed even if an earlier one fails; if any
     * fails to close, the first failure is thrown with the later ones suppressed.
     *
     * @throws RuntimeException if any resource fails to close (the first such failure), with later failures suppressed
     */
    @SuppressFBWarnings("THROWS_METHOD_THROWS_RUNTIMEEXCEPTION") // the proxy's filter-chain teardown aggregates RuntimeExceptions from close(); surfacing is the contract
    void close() {
        List<RuntimeException> failures = new java.util.ArrayList<>();
        for (int i = stepClosers.size() - 1; i >= 0; i--) {
            try {
                stepClosers.get(i).close();
            }
            catch (Exception e) {
                failures.add(e instanceof RuntimeException runtimeException
                        ? runtimeException
                        : new IllegalStateException("Failed to close a configured step", e));
            }
        }
        List<Map.Entry<String, AutoCloseable>> entries = List.copyOf(services.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            var entry = entries.get(i);
            try {
                entry.getValue().close();
            }
            catch (Exception e) {
                failures.add(e instanceof RuntimeException runtimeException
                        ? runtimeException
                        : new IllegalStateException("Failed to close service '" + entry.getKey() + "'", e));
            }
        }
        if (failures.isEmpty()) {
            return;
        }
        RuntimeException first = failures.get(0);
        for (int i = 1; i < failures.size(); i++) {
            first.addSuppressed(failures.get(i));
        }
        throw first;
    }
}
