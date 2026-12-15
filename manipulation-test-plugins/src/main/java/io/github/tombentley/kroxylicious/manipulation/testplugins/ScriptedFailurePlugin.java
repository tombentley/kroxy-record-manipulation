/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.testplugins;

import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

/**
 * A step that always fails, for exercises the failure paths. An incoming {@link StepFailure} is passed through
 * unchanged; otherwise the step throws (or, with {@code asynchronous: true}, completes its returned stage
 * exceptionally with) a {@link TransformException} of the configured kind and the configured message.
 */
@Plugin(configType = ScriptedFailurePlugin.Config.class)
public final class ScriptedFailurePlugin implements RecordTransformService<ScriptedFailurePlugin.Config> {

    /**
     * Configuration for the plugin.
     * @param message the failure message (never null)
     * @param category the failure kind: {@code permanent} (default) or {@code temporary}
     * @param asynchronous when true, fail the returned stage exceptionally rather than throwing synchronously
     */
    public record Config(@JsonProperty(required = true) String message,
                         @JsonProperty String category,
                         @JsonProperty Boolean asynchronous) {

        /**
         * Canonical constructor with defaults applied.
         */
        public Config {
            Objects.requireNonNull(message, "message must not be null");
            category = category == null ? "permanent" : category.toLowerCase(Locale.ROOT);
            asynchronous = asynchronous != null && asynchronous;
        }
    }

    /**
     * Creates the plugin.
     */
    public ScriptedFailurePlugin() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(Config config, TransformInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        final boolean temporary;
        if ("permanent".equals(config.category())) {
            temporary = false;
        }
        else if ("temporary".equals(config.category())) {
            temporary = true;
        }
        else {
            throw new PluginConfigurationException("category must be 'permanent' or 'temporary' but was '" + config.category() + "'");
        }
        boolean asynchronous = config.asynchronous();
        String message = config.message();
        return new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StageInput input) {
                if (input.pending() instanceof StepFailure failure) {
                    // failures are not absorbed: pass them through unchanged
                    return CompletableFuture.completedFuture(failure);
                }
                TransformException failure = temporary
                        ? new TemporaryTransformException(message)
                        : new PermanentTransformException(message);
                if (asynchronous) {
                    return CompletableFuture.failedFuture(failure);
                }
                throw failure;
            }
        };
    }
}
