/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.plugin.steps.config.FailOnNullConfig;

/**
 * A presence gate: fails the members whose presence case matches its {@code match} set, and passes every other
 * member through unchanged. Prepend it to a pipeline that must not see an absent member — the fail-closed
 * spelling, composed rather than configured:
 *
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: FailOnNull          # fail-closed: tombstones fail loudly here
 *           - plugin: JsonRemoveProperties
 *             config: { remove: ["$.card.cvv"] }
 * }</pre>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>A member whose case is in the {@code match} set fails <strong>permanently</strong> with a
 *       {@link PermanentTransformException} naming this gate and the case it failed on. When nested in a
 *       {@code Chain}, the chain wraps the failure with the chain-step attribution
 *       ({@code chain step <k> ('FailOnNull') …}). The enclosing {@code ApplyTo} adds the member context.</li>
 *   <li>Every other member — any byte-carrying case ({@code Payload.Bytes}, {@code Payload.SchemaTagged}
 *       or {@code Payload.Tree}) always — is carried through
 *       reference-identical. This gate never writes, never produces a {@code Clear} and never produces
 *       {@code Problems}.</li>
 *   <li>{@code match} is a list of the presence tokens {@code null} and {@code empty}, matched
 *       case-insensitively; absent (or an unquoted YAML {@code match: [null]}, which binds to a Java null
 *       entry) means only the absent member matches. {@code match: [null, empty]} additionally fails
 *       zero-byte members. {@code match: [empty]} fails only zero-byte members. An empty list or an unknown
 *       token fails startup.</li>
 *   <li>A {@link Payload.Empty} member is <em>not</em> the absent member: with the default match it passes
 *       through. Opt in to failing it with {@code match: [null, empty]}.</li>
 * </ul>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = FailOnNullConfig.class)
public final class FailOnNull implements PayloadTransformService<FailOnNullConfig> {

    /**
     * Creates the plugin.
     */
    public FailOnNull() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(FailOnNullConfig config, PayloadInitializationContext context) {
        if (config == null) {
            // a null configuration is the default match ([null]); the gate takes only optional keys
            config = new FailOnNullConfig(null);
        }
        Objects.requireNonNull(context, "context must not be null");
        PresenceMatch match = PresenceMatch.parse(config.match(), "FailOnNull");
        return new FailOnNullTransform(match);
    }

    private static final class FailOnNullTransform implements PayloadTransform {

        private final PresenceMatch match;

        private FailOnNullTransform(PresenceMatch match) {
            this.match = match;
        }

        @Override
        public CompletableFuture<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (!match.matches(member)) {
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "FailOnNull: the member is absent (tombstone or null-valued occurrence) and 'null' is in this gate's match set ("
                                + match.describe() + ")"));
            }
            return CompletableFuture.failedFuture(new PermanentTransformException(
                    "FailOnNull: the member is zero bytes and 'empty' is in this gate's match set ("
                            + match.describe() + ")"));
        }
    }
}
