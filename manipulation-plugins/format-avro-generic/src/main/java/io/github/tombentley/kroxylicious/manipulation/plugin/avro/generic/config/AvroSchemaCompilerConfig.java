/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Configuration for the {@code AVRO} schema compiler — one switch, deliberately. The record exists because
 * the proxy's plugin framework binds every {@code @Plugin} against its {@code configType}.
 *
 * <p>{@code preFlightWalk} is the allocation-free pre-flight decode walk's off switch — an OOM opt-out for
 * trusted, profiled deployments, never per-record and never field-merged. Absent (or explicitly {@code true})
 * the walk is <strong>on, unconditionally</strong>; {@code false} is the only way to turn it off. With the
 * walk off, the budget guarantee is lost and reader errors surface as {@code decode} problems — see the
 * module README and the {@code AvroSchemaParser} javadoc. The knob itself is resolved per scope at
 * configure time and carried to the artifact as {@code ParseOptions.formatLimits["avro.preFlightWalk"]}
 * ({@code 0} disables; {@code 1}/absent means on) — this configuration is the <em>source</em> of that value,
 * translated by the consuming step at configure time, never read at record time. An unconfigured compiler —
 * every compiler enumerated with no bound entry — runs on its built-in defaults and is never initialised.
 */
public record AvroSchemaCompilerConfig(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Boolean preFlightWalk) {

    /**
     * The built-in default: the pre-flight walk is on. The only off switch is an explicit {@code false}.
     * @return the effective walk toggle (true unless explicitly disabled)
     */
    public boolean effectivePreFlightWalk() {
        return preFlightWalk == null || preFlightWalk;
    }
}
