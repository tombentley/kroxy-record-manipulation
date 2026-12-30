/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.removeproperties;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.MapFunction;
import com.jayway.jsonpath.Option;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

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
 * <p>Two optional maps, <code>readFeatures</code> and <code>deserializationFeatures</code>, relax or adjust the
 * Jackson mapper used to parse the payload — e.g.
 * <code>deserializationFeatures: { STRICT_DUPLICATE_DETECTION: false }</code> to cope with a peer that emits
 * duplicate keys. Keys are Jackson feature enum constant names; an unknown name fails startup. The defaults are
 * strict (no trailing tokens, no duplicate keys, decimals read exactly, payloads must be UTF-8).</p>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>Paths are compiled once, at startup; an entry that is not a valid JSONPath (or does not start with
 *       {@code $}) fails startup with a message naming the entry. A path containing a negative array index
 *       (e.g. {@code $.a[-1]}) is rejected at startup as well — deleting through it would be a silent no-op.</li>
 *   <li>A path that matches nothing is a no-op — at any depth. A leaf or intermediate property that is absent, an
 *       array element that does not exist, and a path segment whose shape does not fit the document (for example
 *       {@code $.card.cvv} when the document's {@code card} property is a string rather than an object) all
 *       contribute zero matches and pass through unchanged. Removal is only ever of what matches; the step does
 *       not fail a record merely because a path matched nothing.</li>
 *   <li>Wildcard matches are applied element by element; elements of an array that do not match are left alone.</li>
 *   <li>All paths are matched against the same document before anything is removed; a matched array element
 *       is deleted by splicing its slot — indices are not observed to shift between the paths, so a path list
 *       like {@code ["$.a[0]", "$.a[1]"]} removes the first two elements, not the first and the third.</li>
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
            .jsonProvider(new TolerantJacksonJsonNodeJsonProvider())
            .options(Option.SUPPRESS_EXCEPTIONS)
            .build();

    /**
     * Configuration for the plugin. The stored list is a defensive unmodifiable copy made in the compact
     * constructor, so returning it exposes no mutable state.
     * @param remove the JSONPaths of the properties to remove (required, at least one entry, each starting with '$')
     * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec's mapper
     * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec's mapper
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings("EI_EXPOSE_REP")
    public record Config(@JsonProperty("remove") List<String> remove,
                         @JsonProperty("readFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                         @JsonProperty("deserializationFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures) {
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
            readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
            deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
        }

        /** Convenience constructor for the common case: no mapper overrides. */
        public Config(List<String> remove) {
            this(remove, null, null);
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
        final JsonCodec codec;
        try {
            codec = new JsonCodec(config.readFeatures(), config.deserializationFeatures());
        }
        catch (IllegalArgumentException e) {
            throw new PluginConfigurationException(e.getMessage(), e);
        }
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
            if (entry.trim().equals("$")) {
                throw new PluginConfigurationException(
                        "remove entry " + i
                                + " '$' targets the whole document — there is nothing to remove into; a remove path must locate properties or elements within the payload");
            }
            checkNoNegativeIndices(entry, i);
        }
        return remove;
    }

    /**
     * Rejects paths containing a negative array index or slice bound (e.g. {@code $.a[-1]} or {@code $.a[-3:-1]}).
     * As <em>reads</em> those match last elements, but via the removal machinery they silently do nothing (or
     * corrupt the splice), which is exactly the silent redaction failure this plugin exists to prevent. Filter
     * expressions ({@code [?(...)]}) may contain negative numbers freely and are left alone.
     */
    private static void checkNoNegativeIndices(String entry, int i) {
        for (String segment : bracketSegments(entry)) {
            String trimmed = segment.trim();
            if (trimmed.startsWith("?")) {
                continue; // filter expression — negative numbers are fine here
            }
            if (trimmed.startsWith("\"") || trimmed.startsWith("'")) {
                continue; // quoted member name
            }
            if (trimmed.contains(":")) {
                // slice: forbid negative slice bounds ($.a[-3:-1]); positive slices are fine
                if (trimmed.matches(".*-\\s*\\d.*")) {
                    throw new PluginConfigurationException(
                            "remove entry " + i + " '" + entry + "' contains a negative slice bound; negative slice bounds are not supported "
                                    + "— use explicit positive indices or a wildcard instead");
                }
                continue;
            }
            for (String part : trimmed.split(",")) {
                if (part.trim().matches("-\\s*\\d.*")) {
                    throw new PluginConfigurationException(
                            "remove entry " + i + " '" + entry + "' contains the negative array index '" + part.trim() + "'; "
                                    + "negative indices match on read but cannot be removed — refusing to configure a no-op redaction");
                }
            }
        }
    }

    /**
     * Extracts the contents of the top-level {@code [...]} segments of a JSONPath, so their shapes can be
     * validated. Parentheses and quoted strings inside a segment (filter expressions) are tracked so that
     * nested brackets — {@code [?(@.a[0] == 'x')]} — are not mistaken for segment boundaries.
     */
    private static List<String> bracketSegments(String path) {
        List<String> segments = new ArrayList<>();
        int i = 0, n = path.length();
        while (i < n) {
            if (path.charAt(i) != '[') {
                i++;
                continue;
            }
            int start = i + 1, depth = 1, j = start;
            boolean inString = false, inEscape = false;
            char quote = 0;
            while (j < n && depth > 0) {
                char c = path.charAt(j);
                if (inEscape) {
                    inEscape = false;
                }
                else if (inString) {
                    if (c == '\\') {
                        inEscape = true;
                    }
                    else if (c == quote) {
                        inString = false;
                    }
                }
                else if (c == '\'' || c == '"') {
                    inString = true;
                    quote = c;
                }
                else if (c == '(') {
                    depth++;
                }
                else if (c == ')') {
                    depth--;
                }
                else if (c == '[') {
                    depth++;
                }
                else if (c == ']') {
                    depth--;
                }
                j++;
            }
            // j is one past the consumed bracket (']' included); on an unterminated bracket, j == n and
            // the remainder is the segment — either way the entry fails Jayway compilation afterwards
            segments.add(depth == 0 ? path.substring(start, j - 1) : path.substring(start));
            i = j;
        }
        return segments;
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
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // presence passthrough: a stage that does not opt in passes the absent case through unchanged
                return CompletableFuture.completedFuture(Result.value(member));
            }
            final JsonNode tree;
            try {
                // the tree the read step produced, reached through Payload#tree() — no re-parse when the
                // member is a JSON tree; anything else transcodes through the codec as before
                tree = member instanceof Payload.Tree carried && carried.tree() instanceof JsonNode jsonTree
                        ? jsonTree
                        : context.read(member, codec);
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
            // deepCopy so a carried (shared, mutable) tree is never edited in place. Matches are first replaced
            // by an unforgeable tombstone (a fresh random marker per invocation); a final sweep drops tombstoned
            // elements and members. Marking is positional, so: matches survive any configuration order, array
            // indices never shift between paths, wildcard/union/filter/slice matches are all consistent, and a
            // match is always removed exactly where it was found — regardless of what other nodes look like.
            JsonNode working = tree.deepCopy();
            String marker = "__remove__" + UUID.randomUUID().toString().replace("-", "");
            JsonNode tombstone = JsonNodeFactory.instance.objectNode().put(marker, true);
            final AtomicInteger hits = new AtomicInteger();
            try {
                for (JsonPath path : paths) {
                    path.map(working, (MapFunction) (current, cfg) -> {
                        hits.incrementAndGet();
                        return tombstone;
                    }, DELETE_CONFIG);
                }
            }
            catch (RuntimeException e) {
                return CompletableFuture.failedFuture(
                        new IllegalArgumentException("remove paths could not be applied to the payload: " + e, e));
            }
            if (hits.get() == 0) {
                // nothing was removed; the payload rides through untouched
                return CompletableFuture.completedFuture(Result.value(member));
            }
            final AtomicInteger removed = new AtomicInteger();
            JsonNode swept = sweep(working, marker, removed);
            if (removed.get() == 0) {
                // every match was out of range or otherwise unplaceable (e.g. a definite out-of-range index) —
                // the payload is byte-for-byte identical, so carry it reference-identical
                return CompletableFuture.completedFuture(Result.value(member));
            }
            // re-tag with the member's own framing shell (tag-equal) so the boundary re-frames, identity verbatim
            final Payload out;
            try {
                out = Payload.Tree.of(io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonFramedShells
                        .retagShell(member, codec), swept, null,
                        member.schemaId(), member.rawSchemaType(), member.resolvedSchema());
            }
            catch (PermanentTransformException e) {
                return CompletableFuture.failedFuture(e);
            }
            return CompletableFuture.completedFuture(Result.value(out));
        }

        private static JsonNode sweep(JsonNode node, String marker, AtomicInteger removed) {
            if (node.isObject()) {
                ObjectNode obj = (ObjectNode) node;
                List<String> drop = new ArrayList<>();
                obj.fields().forEachRemaining(entry -> {
                    if (isTombstone(entry.getValue(), marker)) {
                        drop.add(entry.getKey());
                    }
                });
                removed.addAndGet(drop.size());
                drop.forEach(obj::remove);
                List<Map.Entry<String, JsonNode>> fields = new ArrayList<>();
                obj.fields().forEachRemaining(fields::add);
                for (Map.Entry<String, JsonNode> entry : fields) {
                    entry.setValue(sweep(entry.getValue(), marker, removed));
                }
                return obj;
            }
            if (node.isArray()) {
                ArrayNode arr = (ArrayNode) node;
                ArrayNode result = JsonNodeFactory.instance.arrayNode();
                for (JsonNode element : arr) {
                    if (isTombstone(element, marker)) {
                        removed.incrementAndGet();
                    }
                    else {
                        result.add(sweep(element, marker, removed));
                    }
                }
                return result;
            }
            return node;
        }

        private static boolean isTombstone(JsonNode node, String marker) {
            JsonNode value = node != null && node.isObject() ? node.get(marker) : null;
            return value != null && value.isBoolean() && value.booleanValue() && node.size() == 1;
        }
    }
}
