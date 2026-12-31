/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import com.fasterxml.jackson.databind.JsonNode;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The shared primitives for the best-effort analyses that read a raw schema <em>document</em> — the
 * {@code JsonNode} tree the compiled artifact compiled (exposed as {@code JsonSchemaParser#schemaDocument()}) —
 * rather than a typed graph. One definition, so the analyses cannot drift apart: the pinned-type classification
 * ({@link #pinnedTypes}), local-{@code $ref} resolution ({@link #resolveRef}), the {@code
 * additionalProperties}/{@code unevaluatedProperties} rest-selection ({@link #unevaluatedOrAdditional}), and the
 * object/regex helpers. Callers that need a bounded walk layer their own caps on top (schema-document analysis
 * is always best-effort; undecidability anywhere must propagate as "no claim", never as a decision).
 *
 * <p>Not used in unframed mode — there is no schema in play. Not for validating data; validation is the
 * artifact's job. This class reasons about the schema document itself.</p>
 */
public final class SchemaDocuments {

    /** Local-$ref resolution depth cap shared by the analyses. */
    public static final int MAX_REF_DEPTH = 32;

    private SchemaDocuments() {
    }

    /**
     * The pinned type set of a position, or {@code null} when the position is unpinnable (open) — the one
     * definition of pinning both best-effort analyses use ({@code type}/{@code enum}/{@code const}, enumerated
     * through {@code anyOf}/{@code oneOf}/{@code allOf} and resolved local {@code $ref}s). "Open" includes
     * every unmodelled keyword ({@code not} among them), an unresolvable reference and an unknown type token.
     *
     * @param root the schema document root (never null)
     * @param schemaNode the subschema governing the position (never null)
     * @return the pinned type set; {@code null} when the position is unpinnable (open)
     */
    public static @Nullable Set<PinClass> pinnedTypes(JsonNode root, JsonNode schemaNode) {
        return pinOf(root, schemaNode, 0);
    }

    /**
     * The rest subschema governing members not covered by {@code properties}/{@code patternProperties}:
     * {@code unevaluatedProperties} when present, else {@code additionalProperties}. {@code null} when neither
     * is present (the rest is unconstrained).
     * @param schemaNode the subschema (never null)
     * @return the rest subschema; {@code null} when unconstrained
     */
    public static @Nullable JsonNode unevaluatedOrAdditional(JsonNode schemaNode) {
        JsonNode unevaluated = schemaNode.get("unevaluatedProperties");
        return unevaluated != null ? unevaluated : schemaNode.get("additionalProperties");
    }

    /**
     * The node as an object, or {@code null} when it is not one.
     * @param node the node, or null
     * @return the object node, or {@code null}
     */
    public static @Nullable JsonNode object(@Nullable JsonNode node) {
        return node != null && node.isObject() ? node : null;
    }

    /**
     * The node as an array, or {@code null} when it is not one.
     * @param node the node, or null
     * @return the array node, or {@code null}
     */
    public static @Nullable JsonNode array(@Nullable JsonNode node) {
        return node != null && node.isArray() ? node : null;
    }

    /** True when the name is matched by the pattern (an uncompilable pattern matches nothing). */
    public static boolean matches(String pattern, String name) {
        try {
            return Pattern.compile(pattern).matcher(name).find();
        }
        catch (PatternSyntaxException e) {
            return false; // caller treats an uncompilable pattern as unknown via compiles()
        }
    }

    /** True when the pattern compiles. */
    public static boolean compiles(String pattern) {
        try {
            Pattern.compile(pattern);
            return true;
        }
        catch (PatternSyntaxException e) {
            return false;
        }
    }

    /** True when every {@code patternProperties} key compiles. */
    public static boolean compilesAll(JsonNode patternProperties) {
        for (var it = patternProperties.properties().iterator(); it.hasNext();) {
            if (!compiles(it.next().getKey())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Resolves a local JSON-Pointer $ref; returns the target node, or the ref node itself when unresolvable
     * (a remote ref is never fetched; a malformed or dangling pointer, a non-{@code $ref} value or a
     * non-textual ref all yield the open answer), or {@code null} when the node carries no {@code $ref} at
     * all.
     */
    public static @Nullable JsonNode resolveRef(JsonNode root, JsonNode schemaNode, int refDepth) {
        JsonNode ref = schemaNode.get("$ref");
        if (ref == null) {
            return null;
        }
        if (refDepth > MAX_REF_DEPTH) {
            return schemaNode; // unresolvable within the cap — open
        }
        if (!ref.isTextual()) {
            return schemaNode;
        }
        String pointer = ref.textValue();
        if (!pointer.startsWith("#")) {
            return schemaNode; // remote refs are never fetched — open
        }
        if (pointer.length() == 1) {
            return root;
        }
        String[] parts = pointer.substring(1).split("/", -1);
        JsonNode current = root;
        for (int i = 1; i < parts.length; i++) {
            String token = parts[i].replace("~1", "/").replace("~0", "~");
            if (current.isObject()) {
                current = current.get(token);
            }
            else if (current.isArray()) {
                try {
                    current = current.get(Integer.parseInt(token));
                }
                catch (NumberFormatException e) {
                    return schemaNode;
                }
            }
            else {
                return schemaNode;
            }
            if (current == null) {
                return schemaNode;
            }
        }
        return current;
    }

    /** The pinned type set of a position, or null when unpinnable (open). */
    private static @Nullable Set<PinClass> pinOf(JsonNode root, JsonNode schemaNode, int refDepth) {
        if (refDepth > MAX_REF_DEPTH) {
            return null;
        }
        if (schemaNode.isBoolean()) {
            return null;
        }
        JsonNode ref = resolveRef(root, schemaNode, refDepth);
        if (ref != null) {
            if (ref == schemaNode) {
                return null;
            }
            return pinOf(root, ref, refDepth + 1);
        }
        if (schemaNode.has("anyOf") || schemaNode.has("oneOf")) {
            String keyword = schemaNode.has("anyOf") ? "anyOf" : "oneOf";
            Set<PinClass> out = new LinkedHashSet<>();
            JsonNode combinator = schemaNode.get(keyword);
            if (!combinator.isArray()) {
                return null;
            }
            for (JsonNode branch : combinator) {
                Set<PinClass> branchPin = pinOf(root, branch, refDepth + 1);
                if (branchPin == null) {
                    return null;
                }
                out.addAll(branchPin);
            }
            return out.isEmpty() ? null : out;
        }
        if (schemaNode.has("allOf")) {
            JsonNode combinator = schemaNode.get("allOf");
            if (!combinator.isArray() || combinator.isEmpty()) {
                return null;
            }
            Set<PinClass> out = null;
            for (JsonNode branch : combinator) {
                Set<PinClass> branchPin = pinOf(root, branch, refDepth + 1);
                if (branchPin == null) {
                    return null;
                }
                if (out == null) {
                    out = new LinkedHashSet<>(branchPin);
                }
                else {
                    out.retainAll(branchPin);
                }
                if (out.isEmpty()) {
                    return null;
                }
            }
            return out;
        }
        if (schemaNode.has("type")) {
            return typePin(schemaNode.get("type"));
        }
        if (schemaNode.has("enum")) {
            Set<PinClass> out = new LinkedHashSet<>();
            JsonNode claim = schemaNode.get("enum");
            if (!claim.isArray() || claim.isEmpty()) {
                return null;
            }
            for (JsonNode literal : claim) {
                out.add(literalPin(literal));
            }
            return out;
        }
        if (schemaNode.has("const")) {
            JsonNode literal = schemaNode.get("const");
            LinkedHashSet<PinClass> out = new LinkedHashSet<>();
            out.add(literalPin(literal));
            return out;
        }
        return null; // not: and every other keyword — open
    }

    private static @Nullable Set<PinClass> typePin(JsonNode type) {
        Set<PinClass> out = new LinkedHashSet<>();
        if (type.isTextual()) {
            return typeTokenPin(type.textValue(), out) ? out : null;
        }
        if (type.isArray()) {
            for (JsonNode member : type) {
                if (!member.isTextual() || !typeTokenPin(member.textValue(), out)) {
                    return null; // unknown token — open
                }
            }
            return out;
        }
        return null;
    }

    private static boolean typeTokenPin(String token, Set<PinClass> out) {
        switch (token) {
            case "null" -> out.add(PinClass.NULL);
            case "boolean" -> out.add(PinClass.BOOLEAN);
            case "integer" -> out.add(PinClass.INTEGER);
            // an untyped number position can hold integer or fractional literals — both branches are pinned
            case "number" -> {
                out.add(PinClass.INTEGER);
                out.add(PinClass.DECIMAL);
            }
            case "string" -> out.add(PinClass.STRING);
            case "array" -> out.add(PinClass.ARRAY);
            case "object" -> out.add(PinClass.OBJECT);
            default -> {
                return false;
            }
        }
        return true;
    }

    private static PinClass literalPin(JsonNode literal) {
        if (literal == null || literal.isNull() || literal.isMissingNode()) {
            return PinClass.NULL;
        }
        if (literal.isBoolean()) {
            return PinClass.BOOLEAN;
        }
        if (literal.isFloatingPointNumber()) {
            return PinClass.DECIMAL;
        }
        if (literal.isIntegralNumber()) {
            return PinClass.INTEGER;
        }
        if (literal.isTextual()) {
            return PinClass.STRING;
        }
        if (literal.isArray()) {
            return PinClass.ARRAY;
        }
        return PinClass.OBJECT;
    }

    /**
     * The CEL-mappable type branches a JSON Schema can pin a position to — the vocabulary
     * {@link #pinnedTypes} classifies into.
     */
    public enum PinClass {
        NULL,
        BOOLEAN,
        INTEGER,
        DECIMAL,
        STRING,
        ARRAY,
        OBJECT
    }
}
