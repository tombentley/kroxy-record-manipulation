/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.Option;
import com.jayway.jsonpath.spi.json.JacksonJsonNodeJsonProvider;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;

/**
 * Removes configured JSONPath-matched properties from each JSON payload it is applied to. Suited to redaction and
 * minimization — stripping {@code $.card.cvv}, authorization headers, or PII properties before a record leaves a
 * trust boundary. The typical use is as the payload-scope step nested in an
 * {@code ApplyTo} record-scope step targeting the key, the value, or a header.
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: JsonRemoveProperties
 *   config:
 *     remove:
 *       - $.card.cvv        # required, at least one path; each must start with '$'
 *       - $.orders[*].token
 * }</pre>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>Paths are compiled once, at startup; an entry that is not a valid JSONPath (or does not start with
 *       {@code $}) fails startup with a message naming the entry.</li>
 *   <li>A path that matches nothing is a no-op — at any depth. A leaf or intermediate property that is absent, an
 *       array element that does not exist, and a path segment whose shape does not fit the document (for example
 *       {@code $.card.cvv} when the document's {@code card} property is a string rather than an object) all
 *       contribute zero matches and pass through unchanged. Removal is only ever of what matches; the step does
 *       not fail a record merely because a path matched nothing.</li>
 *   <li>Wildcard matches are applied element by element; elements of an array that do not match are left alone.</li>
 *   <li>A matched array index or wildcard deletes the element, shrinking the array.</li>
 *   <li>A payload that is not JSON fails the step with a message beginning {@code payload is not JSON}.</li>
 *   <li>When nothing was removed, the step changes nothing — the payload is carried on reference-identical, so
 *       any byte splicing the calling framework does for untouched payloads is preserved.</li>
 * </ul>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = JsonRemoveProperties.Config.class)
public final class JsonRemoveProperties implements PayloadTransformService<JsonRemoveProperties.Config> {

    private static final Configuration DELETE_CONFIG = Configuration.builder()
            .jsonProvider(new JacksonJsonNodeJsonProvider())
            .options(Option.SUPPRESS_EXCEPTIONS)
            .build();

    /**
     * Configuration for the plugin. The stored list is a defensive unmodifiable copy made in the compact
     * constructor, so returning it exposes no mutable state.
     * @param remove the JSONPaths of the properties to remove (required, at least one entry, each starting with '$')
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("EI_EXPOSE_REP")
    public record Config(@JsonProperty("remove") List<String> remove) {
        /** Defensive copy, so neither the caller's list nor the stored one can be mutated afterwards; null entries are rejected here. */
        public Config {
            if (remove != null) {
                for (String entry : remove) {
                    if (entry == null) {
                        throw new PluginConfigurationException("remove entries must not be null");
                    }
                }
                remove = List.copyOf(remove);
            }
        }
    }

    /**
     * Creates the plugin.
     */
    public JsonRemoveProperties() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        List<String> entries = requireRemove(config.remove());
        List<JsonPath> paths = compilePaths(entries);
        JsonCodec codec = new JsonCodec();
        return new RemovePropertiesTransform(paths, codec);
    }

    private static List<String> requireRemove(List<String> remove) {
        if (remove == null) {
            throw new PluginConfigurationException("remove must be configured, e.g. remove: [\"$.card.cvv\"]");
        }
        if (remove.isEmpty()) {
            throw new PluginConfigurationException(
                    "remove must name at least one JSONPath, e.g. remove: [\"$.card.cvv\"]");
        }
        for (int i = 0; i < remove.size(); i++) {
            String entry = remove.get(i);
            if (entry.isBlank()) {
                throw new PluginConfigurationException("remove entry " + i + " must not be blank");
            }
            if (!entry.startsWith("$")) {
                throw new PluginConfigurationException(
                        "remove entry " + i + " '" + entry + "' is not a JSONPath document path; it must start with '$', e.g. '$.card.cvv'");
            }
        }
        return remove;
    }

    private static List<JsonPath> compilePaths(List<String> entries) {
        return entries.stream().map(entry -> {
            try {
                return JsonPath.compile(entry);
            }
            catch (RuntimeException e) {
                throw new PluginConfigurationException(
                        "remove entry '" + entry + "' is not a valid JSONPath: " + e.getMessage(), e);
            }
        }).toList();
    }

    private static final class RemovePropertiesTransform implements PayloadTransform {

        private final List<JsonPath> paths;
        private final JsonCodec codec;

        private RemovePropertiesTransform(List<JsonPath> paths, JsonCodec codec) {
            this.paths = paths;
            this.codec = codec;
        }

        @Override
        public CompletionStage<Payload> apply(Payload member, PayloadContext context) {
            final JsonNode tree;
            try {
                tree = context.read(member, codec);
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
            // deepCopy so a carried (shared, mutable) tree is never edited in place; the copy is also what the
            // change detection below compares against the original
            JsonNode working = tree.deepCopy();
            try {
                for (JsonPath path : paths) {
                    path.delete(working, DELETE_CONFIG);
                }
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
            if (working.equals(tree)) {
                // nothing was removed; the payload rides through untouched
                return CompletableFuture.completedFuture(member);
            }
            return CompletableFuture.completedFuture(context.write(codec, working));
        }
    }
}
