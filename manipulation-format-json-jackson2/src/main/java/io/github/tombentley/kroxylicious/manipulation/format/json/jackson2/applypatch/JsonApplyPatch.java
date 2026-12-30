/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.applypatch;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.regex.Pattern;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.flipkart.zjsonpatch.JsonPatch;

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
 * Applies a configured <a href="https://www.rfc-editor.org/rfc/rfc6902">RFC 6902</a> JSON Patch document to each
 * JSON payload it is applied to. Suited to mechanical rewriting that goes beyond removing properties — renaming,
 * inlining, restructuring — and to asserting preconditions with the {@code test} operation. The typical use is as
 * the payload-scope step nested in an {@code ApplyTo} record-scope step targeting the key, the value, or a header.
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: JsonApplyPatch
 *   config:
 *     patch:
 *       - { op: replace, path: /card/cvv, value: "***" }
 *       - { op: remove, path: /card/verificationToken }
 * }</pre>
 *
 * <p>Two optional maps, <code>readFeatures</code> and <code>deserializationFeatures</code>, relax or adjust the
 * Jackson mapper used to parse the payload and the patch's values — e.g.
 * <code>deserializationFeatures: { STRICT_DUPLICATE_DETECTION: false }</code> to cope with a peer that emits
 * duplicate keys. Keys are Jackson feature enum constant names; an unknown name fails startup. The defaults are
 * strict (no trailing tokens, no duplicate keys, decimals read exactly, payloads must be UTF-8).</p>
 *
 * <p>The patch is the RFC 6902 document itself, written as a YAML list of operation objects and bound directly at
 * startup — there is no JSON-in-a-string wrapping. Each operation object carries an {@code op}
 * ({@code add}, {@code remove}, {@code replace}, {@code move}, {@code copy} or {@code test}), a {@code path}
 * (an RFC 6901 JSON Pointer; {@code ""} addresses the whole document) and, where RFC 6902 requires them,
 * {@code value} ({@code add}, {@code replace}, {@code test}; the value may be JSON {@code null}) and
 * {@code from} ({@code move}, {@code copy}). Operation objects may carry additional members, which are ignored,
 * as RFC 6902 specifies.</p>
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>The patch is validated once, at startup: it must be an array of operation objects; every {@code op} must
 *       be one of the six RFC 6902 operations; every {@code path} and {@code from} must be a syntactically valid
 *       JSON Pointer; and the members each operation requires must be present (and textual, where a JSON Pointer or
 *       an operation name is expected). Any violation fails startup with a message naming the operation's index.</li>
 *   <li>The patch is applied strictly, as RFC 6902 defines it. A {@code test} operation whose expected value does
 *       not match, a pointer that does not resolve (a missing object member, an array index out of bounds, adding
 *       through a missing parent) or any other application failure fails the step with a message naming the
 *       operation and the pointer; the record then fails under the configured {@code onError} policy. Note that
 *       removing a member that does not exist is a no-op, not a failure.</li>
 *   <li>A payload that is not JSON fails the step with a message beginning {@code payload is not JSON}.</li>
 *   <li>When the patch changes nothing — including a net-zero patch such as replacing a value with itself — the
 *       payload is carried on reference-identical, so any byte splicing the calling framework does for untouched
 *       payloads is preserved.</li>
 *   <li>The patch is applied to a copy; a payload carried as a tree is never modified in place.</li>
 * </ul>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = JsonApplyPatch.Config.class)
public final class JsonApplyPatch implements PayloadTransformService<JsonApplyPatch.Config> {

    private static final List<String> SUPPORTED_OPS = List.of("add", "remove", "replace", "move", "copy", "test");
    // An RFC 6901 pointer segment: '~' may only appear as the '~0' or '~1' escape sequences. Slashes were already
    // consumed by the split, so any other '~' is invalid.
    private static final Pattern POINTER_SEGMENT = Pattern.compile("(~[01]|[^~])*");

    /**
     * Configuration for the plugin. The stored patch is a defensive deep copy made in the compact constructor, so
     * the tree the configuration was bound from can be mutated afterwards without affecting the plugin; null is
     * allowed here and rejected in {@code configure} with a legible message.
     * @param patch the RFC 6902 JSON Patch document, as a YAML list of operation objects (required)
     * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec's mapper
     * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec's mapper
     */
    public record Config(@JsonProperty("patch") JsonNode patch,
                         @JsonProperty("readFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                         @JsonProperty("deserializationFeatures") @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures) {
        /** Defensive copy, so the patch is the plugin's own snapshot; null is rejected at configure time with a clear message. */
        public Config {
            patch = patch == null ? null : patch.deepCopy();
            readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
            deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
        }

        /** Convenience constructor for the common case: no mapper overrides. */
        public Config(JsonNode patch) {
            this(patch, null, null);
        }
    }

    /**
     * Creates the plugin.
     */
    public JsonApplyPatch() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        JsonNode patch = requirePatch(config.patch());
        final JsonCodec codec;
        try {
            codec = new JsonCodec(config.readFeatures(), config.deserializationFeatures());
        }
        catch (IllegalArgumentException e) {
            throw new PluginConfigurationException(e.getMessage(), e);
        }
        // Re-read the patch through the same strict codec as the payload it will be applied to: numbers in the
        // patch arrive as the binding mapper produced them (doubles), while the payload contract is exact
        // BigDecimal — normalising here keeps node classes aligned, so a `test` op compares like with like and
        // a `replace` never inserts a DoubleNode into a BigDecimal tree
        final JsonNode normalizedPatch;
        try {
            normalizedPatch = codec.read(ByteBuffer.wrap(codec.write(patch).array()));
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "patch could not be normalised through the codec: " + e.getMessage(), e);
        }
        return new ApplyPatchTransform(normalizedPatch, codec);
    }

    private static JsonNode requirePatch(JsonNode patch) {
        if (patch == null || patch.isMissingNode()) {
            throw new PluginConfigurationException(
                    "patch must be configured, e.g. patch: [ { op: replace, path: /a, value: 1 } ]");
        }
        if (!patch.isArray()) {
            throw new PluginConfigurationException(
                    "patch must be a JSON array of operations, e.g. patch: [ { op: replace, path: /a, value: 1 } ]; "
                            + "got " + describe(patch));
        }
        int index = 0;
        for (JsonNode operation : patch) {
            checkOperation(operation, index);
            index++;
        }
        // Backstop: my own checks run first so startup failures name the operation; this catches anything they
        // miss rather than letting a malformed patch through to fail the first record on the proxy.
        try {
            JsonPatch.validate(patch);
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException("patch is not a valid RFC 6902 JSON Patch: " + e.getMessage(), e);
        }
        // a private snapshot for the transform, independent of anything a caller retains via Config.patch()
        return patch.deepCopy();
    }

    private static void checkOperation(JsonNode operation, int index) {
        String what = "patch operation " + index;
        if (!operation.isObject()) {
            throw new PluginConfigurationException(
                    what + " must be a JSON object with op, path and (where required) value/from members, got "
                            + describe(operation));
        }
        JsonNode op = operation.get("op");
        if (op == null) {
            throw new PluginConfigurationException(what + " is missing its 'op' member");
        }
        if (!op.isTextual()) {
            throw new PluginConfigurationException(what + " has a non-text 'op' member, got " + describe(op));
        }
        String name = op.asText();
        if (!SUPPORTED_OPS.contains(name)) {
            throw new PluginConfigurationException(what + " has unknown op '" + name
                    + "'; supported ops are add, remove, replace, move, copy and test (RFC 6902)");
        }
        checkPointer(operation.get("path"), "path", what);
        if (name.equals("move") || name.equals("copy")) {
            checkPointer(operation.get("from"), "from", what);
        }
        if (name.equals("add") || name.equals("replace") || name.equals("test")) {
            if (!operation.has("value")) {
                throw new PluginConfigurationException(what + " ('" + name + "') is missing its 'value' member");
            }
        }
    }

    private static void checkPointer(JsonNode pointer, String member, String what) {
        if (pointer == null) {
            throw new PluginConfigurationException(what + " is missing its '" + member + "' member");
        }
        if (!pointer.isTextual()) {
            throw new PluginConfigurationException(what + " has a non-text '" + member + "' member, got "
                    + describe(pointer));
        }
        String value = pointer.asText();
        if (value.isEmpty()) {
            // the whole document — valid
            return;
        }
        if (!value.startsWith("/")) {
            throw new PluginConfigurationException(what + " '" + member + "' must be a JSON Pointer (RFC 6901): "
                    + "\"\" for the whole document or a string starting with '/', e.g. /card/cvv");
        }
        for (String segment : value.substring(1).split("/", -1)) {
            if (!POINTER_SEGMENT.matcher(segment).matches()) {
                throw new PluginConfigurationException(what + " '" + member + "' contains an invalid JSON Pointer "
                        + "segment '" + segment + "'; '~' must be written as '~0' (for '~') or '~1' (for '/')");
            }
        }
    }

    private static String describe(JsonNode node) {
        if (node == null) {
            return "nothing";
        }
        if (node.isArray()) {
            return "an array of " + node.size() + " elements";
        }
        if (node.isObject()) {
            List<String> names = new ArrayList<>();
            node.fieldNames().forEachRemaining(names::add);
            return names.isEmpty() ? "an empty object" : "an object with members " + String.join(", ", names);
        }
        if (node.isTextual()) {
            return "the text '" + node.asText() + "'";
        }
        return "the " + node.getNodeType().toString().toLowerCase(Locale.ROOT).replace('_', ' ');
    }

    private static final class ApplyPatchTransform implements PayloadTransform {

        private final JsonNode patch;
        private final JsonCodec codec;

        private ApplyPatchTransform(JsonNode patch, JsonCodec codec) {
            this.patch = patch;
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
            final JsonNode patched;
            try {
                // apply() copies the document; a carried (shared, mutable) tree is never modified in place
                patched = JsonPatch.apply(patch, tree);
            }
            catch (RuntimeException e) {
                // the exception's own rendering names the operation, the pointer and the reason
                return CompletableFuture.failedFuture(
                        new IllegalArgumentException("payload could not be patched: " + e, e));
            }
            if (patched.equals(tree)) {
                // the patch changed nothing; the payload rides through untouched
                return CompletableFuture.completedFuture(Result.value(member));
            }
            // re-tag with the member's own framing shell (tag-equal) so the boundary re-frames, identity verbatim
            final Payload out;
            try {
                out = Payload.Tree.of(io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonFramedShells
                        .retagShell(member, codec), patched, null,
                        member.schemaId(), member.rawSchemaType(), member.resolvedSchema());
            }
            catch (PermanentTransformException e) {
                return CompletableFuture.failedFuture(e);
            }
            return CompletableFuture.completedFuture(Result.value(out));
        }
    }
}
