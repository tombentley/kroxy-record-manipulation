/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.records.HeaderEdits;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StageInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepFailure;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;
import io.github.tombentley.kroxylicious.manipulation.spi.record.TransformInitializationContext;

/**
 * Injects a statically configured header into each record.
 *
 * <p>The typical use is to stamp records in flight — a routing hint, a compliance marker or a tracing
 * correlation id — with a fixed value known at configuration time. The header key and value are configured
 * once and applied to every record the pipeline processes.</p>
 *
 * <p>Whether the record already carries a header with the configured key is tested against what the record's
 * headers look like at this point in the pipeline — i.e. with every earlier stage's edits applied — not
 * against the record as read from the wire. That makes this step compose correctly with an earlier stage
 * that adds or removes the same header.</p>
 *
 * <p>The injected edit rides the record's header pipeline like any other header edit, so later steps observe it,
 * and a later wholesale header replacement supersedes it.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: InjectHeader
 *   config:
 *     key: x-trace-id          # required, non-empty
 *     value: "00-abc-01"       # required, a static string encoded as UTF-8
 *     replace: last            # first | last | none — what to do when a matching header exists (default: last)
 *     whenAbsent: addLast      # noop | addFirst | addLast — what to do when none exists (default: addLast)
 * }</pre>
 *
 * <p>With no {@code replace}/{@code whenAbsent} configured the plugin sets the header: the last existing
 * occurrence is replaced, or a new header is appended when none exists. {@code replace: none} leaves an
 * existing header untouched (first configured wins); {@code whenAbsent: noop} only ever updates an existing
 * header and never adds one.</p>
 *
 * <p>The value is encoded as UTF-8. Header values that are not valid UTF-8 strings (for example, binary
 * correlation ids) cannot be expressed in this version.</p>
 */
@Plugin(configType = InjectHeader.Config.class)
public final class InjectHeader implements RecordTransformService<InjectHeader.Config> {

    /**
     * Configuration for the plugin.
     * @param key the header key to set (required, non-empty)
     * @param value the static header value, encoded as UTF-8 (required)
     * @param replace which existing header to replace when one or more headers with {@code key} exist:
     *         {@code first}, {@code last} (the default) or {@code none} (keep the existing headers untouched)
     * @param whenAbsent what to do when no header with {@code key} exists: {@code noop},
     *         {@code addFirst} or {@code addLast} (the default)
     */
    public record Config(@JsonProperty String key, @JsonProperty String value, @JsonProperty String replace,
                         @JsonProperty String whenAbsent) {}

    /**
     * Creates the plugin.
     */
    public InjectHeader() {
        // created by the plugin framework
    }

    @Override
    public RecordTransform configure(Config config, TransformInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        String key = requireKey(config.key());
        if (config.value() == null) {
            throw new PluginConfigurationException("value must be configured, e.g. value: \"00-abc-01\"");
        }
        Replace replace = parseReplace(config.replace());
        Absent whenAbsent = parseWhenAbsent(config.whenAbsent());
        byte[] value = config.value().getBytes(StandardCharsets.UTF_8);

        return new RecordTransform() {
            @Override
            public CompletionStage<StepOutcome> transform(StageInput input) {
                StepOutcome pending = input.pending();
                if (pending instanceof StepFailure) {
                    // nothing to add to a failed record; the failure passes through unchanged
                    return CompletableFuture.completedFuture(pending);
                }
                StepEdit pendingEdit = (StepEdit) pending;
                if (pendingEdit.edit().isDrop()) {
                    // the record will be discarded; a header edit would have no observable effect
                    return CompletableFuture.completedFuture(new StepEdit(RecordEdit.keep()));
                }
                List<HeaderView> headers = input.resolved().headers();
                boolean present = false;
                for (HeaderView header : headers) {
                    if (header.name().equals(key)) {
                        present = true;
                        break;
                    }
                }
                HeaderEdits edits = editFor(replace, whenAbsent, key, value, present);
                return CompletableFuture.completedFuture(new StepEdit(RecordEdit.builder().headers(edits).build()));
            }
        };
    }

    private static HeaderEdits editFor(Replace replace, Absent whenAbsent, String key, byte[] value, boolean present) {
        if (present) {
            return switch (replace) {
                case NONE -> HeaderEdits.keep();
                case FIRST -> HeaderEdits.builder().replaceFirst(key, value, HeaderEdits.WhenAbsent.NOOP).build();
                case LAST -> HeaderEdits.builder().replaceLast(key, value, HeaderEdits.WhenAbsent.NOOP).build();
            };
        }
        return switch (whenAbsent) {
            case NOOP -> HeaderEdits.keep();
            case ADD_FIRST -> HeaderEdits.builder().addFirst(key, value).build();
            case ADD_LAST -> HeaderEdits.builder().addLast(key, value).build();
        };
    }

    private static String requireKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new PluginConfigurationException("key must be configured and non-empty, e.g. key: \"x-trace-id\"");
        }
        return key;
    }

    private static Replace parseReplace(String replace) {
        if (replace == null) {
            return Replace.LAST;
        }
        if ("none".equalsIgnoreCase(replace)) {
            return Replace.NONE;
        }
        if ("first".equalsIgnoreCase(replace)) {
            return Replace.FIRST;
        }
        if ("last".equalsIgnoreCase(replace)) {
            return Replace.LAST;
        }
        throw new PluginConfigurationException("replace must be one of 'none', 'first', 'last' but was '" + replace + "'");
    }

    private static Absent parseWhenAbsent(String whenAbsent) {
        if (whenAbsent == null) {
            return Absent.ADD_LAST;
        }
        if ("noop".equalsIgnoreCase(whenAbsent)) {
            return Absent.NOOP;
        }
        if ("addFirst".equalsIgnoreCase(whenAbsent)) {
            return Absent.ADD_FIRST;
        }
        if ("addLast".equalsIgnoreCase(whenAbsent)) {
            return Absent.ADD_LAST;
        }
        throw new PluginConfigurationException(
                "whenAbsent must be one of 'noop', 'addFirst', 'addLast' but was '" + whenAbsent + "'");
    }

    private enum Replace {
        NONE,
        FIRST,
        LAST
    }

    private enum Absent {
        NOOP,
        ADD_FIRST,
        ADD_LAST
    }
}
