/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugins;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

/**
 * A presence gate: ends the member as absent when its presence case matches the gate's {@code match} set, by
 * completing with {@link Result#clear()}. Otherwise the member passes through unchanged. Prepend it to strip an
 * absent targeted member instead of processing it — the removal spelling of the presence gates:
 *
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: RemoveMemberOnNull  # leave an absent value absent instead of processing it
 *           - plugin: JsonRemoveProperties
 *             config: { remove: ["$.card.cvv"] }
 * }</pre>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>A member whose case is in the {@code match} set completes with {@code Result.Clear}: not an error, not
 *       attributed to this gate, no metric label of its own. A {@code Chain} short-circuits the remaining steps
 *       when a link produces {@code Clear}; the enclosing {@code ApplyTo} maps it kind-aware — key and value
 *       members end absent (a tombstone), and <em>every</em> occurrence with a targeted header name is removed,
 *       valued and null-valued.</li>
 *   <li>Every other member — any byte-carrying case ({@code Payload.Bytes}, {@code Payload.SchemaTagged}
 *       or {@code Payload.Tree}) always — is carried through
 *       reference-identical. This gate never writes bytes.</li>
 *   <li>{@code match} is a list of the presence tokens {@code null} and {@code empty}, matched
 *       case-insensitively; absent (or an unquoted YAML {@code match: [null]}, which binds to a Java null
 *       entry) means only the absent member matches. {@code match: [null, empty]} additionally clears
 *       zero-byte members. {@code match: [empty]} clears only zero-byte members. An empty list or an unknown
 *       token fails startup.</li>
 *   <li>Clearing an already-absent member is a no-op at the bridge (the member is absent; the enclosing
 *       {@code ApplyTo} needs to change nothing for the key and value members).</li>
 * </ul>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = RemoveMemberOnNull.Config.class)
public final class RemoveMemberOnNull implements PayloadTransformService<RemoveMemberOnNull.Config> {

    /**
     * Configuration for the plugin.
     * @param match the presence cases to clear on: a list of {@code null} and/or {@code empty}; absent means
     *              {@code [null]}. An unquoted {@code null} entry (YAML) is the {@code null} token.
     */
    public record Config(@JsonProperty("match") List<String> match) {

        /** Defensive copy that preserves (rather than NPEs on) the null entries YAML binds for unquoted {@code null}. */
        public Config {
            match = match == null ? null : Collections.unmodifiableList(new ArrayList<>(match));
        }
    }

    /**
     * Creates the plugin.
     */
    public RemoveMemberOnNull() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        if (config == null) {
            // a null configuration is the default match ([null]); the gate takes only optional keys
            config = new Config(null);
        }
        Objects.requireNonNull(context, "context must not be null");
        PresenceMatch match = PresenceMatch.parse(config.match(), "RemoveMemberOnNull");
        return new RemoveMemberOnNullTransform(match);
    }

    private static final class RemoveMemberOnNullTransform implements PayloadTransform {

        private final PresenceMatch match;

        private RemoveMemberOnNullTransform(PresenceMatch match) {
            this.match = match;
        }

        @Override
        public CompletableFuture<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (match.matches(member)) {
                return CompletableFuture.completedFuture(Result.clear());
            }
            return CompletableFuture.completedFuture(Result.value(member));
        }
    }
}
