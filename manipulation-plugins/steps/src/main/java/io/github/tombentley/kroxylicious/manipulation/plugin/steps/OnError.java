/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.core.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.core.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.OnErrorConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.OnErrorConfig.Substitute;

/**
 * A decorator that absorbs failures reported by earlier steps in a record's pipeline.
 *
 * <p>While no failure is standing, this step keeps the record unchanged. While a failure is standing — the
 * record could not be processed by an earlier step — and the failure kind matches {@code on}
 * ({@code permanent} — the default — or {@code any}), the configured {@code substitute} edit is returned in
 * its place: the record proceeds down the pipeline with the substitution folded on top of the edits accumulated
 * before the failure, and the failure is absorbed. Otherwise the failure stands, with its origin attribution
 * unchanged.</p>
 *
 * <p>Typical use: clear a member the flow cannot process rather than fail the record, e.g. clear the value of
 * a record whose contents could not be parsed, keeping the rest of the record's members intact.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: OnError
 *   config:
 *     on: permanent            # permanent (the default) | any
 *     substitute:
 *       clearValue: true      # clearKey | clearValue | clearHeaders; at least one must be true
 * }</pre>
 *
 * <p>{@code on: permanent} absorbs only permanent failures. Temporary failures (a registry, a key service,
 * I/O) are left to be retried or to fail the record as configured; use {@code on: any} to absorb those too.</p>
 *
 * <p>The substitution is applied per record, after the steps before this one in the configured pipeline; steps
 * after this one observe the substituted record, not the failure.</p>
 */
@Plugin(configType = OnErrorConfig.class)
public final class OnError implements RecordTransformService<OnErrorConfig> {

    /**
     * Creates the plugin.
     */
    public OnError() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(OnErrorConfig config, RecordInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Mode mode = parseOn(config.on());
        RecordEdit substitution = substitution(config.substitute());
        return new RecordTransform() {
            @Override
            public java.util.concurrent.CompletionStage<StepOutcome> transform(StepInput input) {
                // no failure is standing; there is nothing to absorb, this step changes nothing
                return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
            }

            @Override
            public java.util.concurrent.CompletionStage<StepOutcome> recover(StepFailure failure, StepInput input) {
                if (mode == Mode.PERMANENT && !(failure.cause() instanceof PermanentTransformException)) {
                    // not a failure this decorator absorbs: the failure stands, with its origin attribution unchanged
                    return CompletableFuture.failedStage(failure.cause());
                }
                return CompletableFuture.completedFuture(new StepEdit(substitution));
            }
        };
    }

    private enum Mode {
        PERMANENT,
        ANY
    }

    private static Mode parseOn(String on) {
        if (on == null) {
            return Mode.PERMANENT;
        }
        if ("permanent".equalsIgnoreCase(on)) {
            return Mode.PERMANENT;
        }
        if ("any".equalsIgnoreCase(on)) {
            return Mode.ANY;
        }
        throw new PluginConfigurationException("on must be 'permanent' or 'any' but was '" + on + "'");
    }

    private static boolean isTrue(Boolean flag) {
        return flag != null && flag;
    }

    private static RecordEdit substitution(Substitute substitute) {
        if (substitute == null) {
            throw new PluginConfigurationException(
                    "substitute must be configured, e.g. substitute: { clearValue: true }");
        }
        boolean clearKey = isTrue(substitute.clearKey());
        boolean clearValue = isTrue(substitute.clearValue());
        boolean clearHeaders = isTrue(substitute.clearHeaders());
        if (!clearKey && !clearValue && !clearHeaders) {
            throw new PluginConfigurationException(
                    "substitute must set at least one of clearKey, clearValue, clearHeaders to true");
        }
        RecordEdit.Builder builder = RecordEdit.builder();
        if (clearKey) {
            builder.clearKey();
        }
        if (clearValue) {
            builder.clearValue();
        }
        if (clearHeaders) {
            builder.clearHeaders();
        }
        return builder.build();
    }
}
