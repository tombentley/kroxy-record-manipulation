/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validate;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import com.fasterxml.jackson.databind.JsonNode;

import io.github.tombentley.kroxylicious.manipulation.core.path.Segment;
import io.github.tombentley.kroxylicious.manipulation.core.path.Selector;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckKind;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CompiledValidation;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationEntry;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationSubCheck;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The best-effort pinned-type analysis behind the framed-mode warnings. When a framed schema pins a position
 * the entry's path can select to a CEL-mappable set of types (via {@code type}/{@code enum}/{@code const},
 * enumerated through {@code anyOf}/{@code oneOf}/{@code allOf} and resolved local {@code $ref}s), the analysis
 * reports two classes of finding — an <em>uncovered branch</em> (some type in a pinned position's set is
 * admitted by no sub-check) and an <em>unreachable sub-check</em> (a specific sub-check admits no pinned
 * position). Both are warnings only, never errors, never poisoning — JSON Schema's open world
 * ({@code additionalProperties}, {@code patternProperties}, open objects, remote {@code $ref}s) defeats pinning,
 * and an unpinnable position contributes nothing.
 *
 * <p>Undecidable or unsupported constructs ({@code not}, unknown keywords, invalid or unresolvable
 * {@code $ref}s, invalid {@code patternProperties} regexes) yield an <em>unknown</em> branch, which disables
 * every claim depending on it. The analysis is bounded: a global expansion budget and a depth cap stop
 * pathological schemas; partial results are discarded for the branches that gave up (never claimed).</p>
 *
 * <p>Not used in unframed mode — there is no schema in play, so the warning simply never fires.</p>
 */
final class PinnedTypes {

    /** The CEL-mappable type branches a JSON Schema can pin a position to. */
    enum PinClass {
        NULL,
        BOOLEAN,
        INTEGER,
        DECIMAL,
        STRING,
        ARRAY,
        OBJECT
    }

    /** Hard caps on the analysis's work — a hostile schema document must not burn the record path's CPU. */
    private static final int MAX_EXPANSIONS = 4096;

    /** Schema-tree descent depth cap (independent of the record-tree depth guard). */
    private static final int MAX_DEPTH = 40;

    /** Local-$ref resolution depth cap. */
    private static final int MAX_REF_DEPTH = 32;

    private PinnedTypes() {
    }

    /**
     * Analyses the framed schema document against every configured entry.
     * @param schemaDocument the raw schema document the framed artifact compiled (never null)
     * @param validations the compiled validations, one per configured entry, in configuration order (never null)
     * @return the findings, in configuration order — empty when nothing is pinned (never null)
     */
    static List<String> analyze(JsonNode schemaDocument, List<CompiledValidation> validations) {
        List<String> findings = new ArrayList<>();
        for (CompiledValidation compiled : validations) {
            analyze(schemaDocument, compiled, findings);
        }
        return findings;
    }

    private static void analyze(JsonNode schemaDocument, CompiledValidation compiled, List<String> findings) {
        ValidationEntry entry = compiled.entry();
        List<Set<PinClass>> rawPins = new ArrayList<>();
        int[] budget = { MAX_EXPANSIONS };
        expand(schemaDocument, schemaDocument, entry.program().segments(), rawPins, budget, 0, 0);
        // one claim per distinct pinned type set — repeated pins are one branch
        List<Set<PinClass>> pins = new ArrayList<>(new LinkedHashSet<>(rawPins));
        if (pins.isEmpty()) {
            // nothing pinned anywhere the path reaches — the schema is open at every selected position
            return;
        }
        String path = entry.path();
        String code = entry.code();

        // Uncovered branch: some class within some pinned position is admitted by no sub-check.
        Set<PinClass> admitted = new LinkedHashSet<>();
        for (ValidationSubCheck subCheck : entry.checks()) {
            admitted.addAll(admittedClasses(subCheck));
        }
        for (Set<PinClass> pin : pins) {
            for (PinClass pinClass : pin) {
                if (!admitted.contains(pinClass)) {
                    findings.add("the framed schema pins a selected position (path '" + path + "') to '" + pinClass
                            + "', which no sub-check of the entry (code '" + code + "') covers");
                }
            }
        }

        // Unreachable sub-check: a specific sub-check admits no pinned position anywhere.
        for (int i = 0; i < entry.checks().size(); i++) {
            ValidationSubCheck subCheck = entry.checks().get(i);
            if (subCheck.isCatchAll()) {
                continue;
            }
            Set<PinClass> admittedBy = admittedClasses(subCheck);
            boolean reachable = false;
            for (Set<PinClass> pin : pins) {
                for (PinClass pinClass : pin) {
                    if (admittedBy.contains(pinClass)) {
                        reachable = true;
                        break;
                    }
                }
                if (reachable) {
                    break;
                }
            }
            if (!reachable) {
                findings.add("sub-check at index " + i + " (kind: [" + String.join(", ", kindTokens(subCheck))
                        + "]) of the entry (code '" + code + "', path '" + path
                        + "') is admitted by no position the framed schema can produce");
            }
        }
    }

    /** The pin classes a sub-check admits — an INTEGER-pinned position can only hold Int/Long/BigInteger nodes. */
    private static Set<PinClass> admittedClasses(ValidationSubCheck subCheck) {
        Set<PinClass> out = new LinkedHashSet<>();
        for (CheckKind kind : subCheck.kinds()) {
            switch (kind) {
                case BOOL -> out.add(PinClass.BOOLEAN);
                case INT, UINT -> out.add(PinClass.INTEGER);
                case DOUBLE -> out.add(PinClass.DECIMAL);
                case STRING -> out.add(PinClass.STRING);
                case NULL -> out.add(PinClass.NULL);
                case MAP -> out.add(PinClass.OBJECT);
                case LIST -> out.add(PinClass.ARRAY);
                case ANY -> Collections.addAll(out, PinClass.values());
                case BYTES, TIMESTAMP -> {
                    // no JSON Schema type pins to bytes or a timestamp — no pin admits these kinds
                }
            }
        }
        return out;
    }

    private static List<String> kindTokens(ValidationSubCheck subCheck) {
        List<String> tokens = new ArrayList<>();
        for (CheckKind kind : subCheck.kinds()) {
            tokens.add(kind.token());
        }
        return tokens;
    }

    // ---------------------------------------------------------------------------------------------------
    // Schema walk
    // ---------------------------------------------------------------------------------------------------

    /**
     * Expands the remaining segments against the schema node, recording one pin set per selected position.
     * The budget is shared across the whole walk; running out discards the remainder of the walk (partial
     * results are simply not claimed).
     */
    private static void expand(JsonNode root, JsonNode schemaNode, List<Segment> segments, List<Set<PinClass>> pins,
                               int[] budget, int depth, int refDepth) {
        if (budget[0] <= 0 || depth > MAX_DEPTH) {
            return;
        }
        budget[0]--;
        if (segments.isEmpty()) {
            Set<PinClass> pin = pinOf(root, schemaNode, refDepth);
            if (pin != null && !pin.isEmpty()) {
                pins.add(pin);
            }
            return;
        }
        Segment head = segments.get(0);
        List<Segment> rest = segments.subList(1, segments.size());
        if (head.axis() == Segment.Axis.CHILD) {
            List<JsonNode> candidates = childCandidates(root, schemaNode, head.selector(), depth, refDepth);
            if (candidates == null) {
                return; // an open branch: no pin anywhere below the selector at this level
            }
            for (JsonNode candidate : candidates) {
                expand(root, candidate, rest, pins, budget, depth + 1, refDepth);
            }
            return;
        }
        // Descendant: match the selector at this level, and keep descending at every level below.
        List<JsonNode> candidates = childCandidates(root, schemaNode, head.selector(), depth, refDepth);
        if (candidates != null) {
            for (JsonNode candidate : candidates) {
                expand(root, candidate, rest, pins, budget, depth + 1, refDepth);
            }
        }
        for (JsonNode child : allChildSubschemas(root, schemaNode, depth, refDepth)) {
            expand(root, child, segments, pins, budget, depth + 1, refDepth);
        }
    }

    /**
     * The subschemas a CHILD selector selects at this level — {@code null} when the branch is open (no claim
     * possible), an empty list when the position definitively cannot exist (e.g. a name under a
     * string-pinned schema), otherwise the pinned candidate subschemas.
     */
    private static @Nullable List<JsonNode> childCandidates(JsonNode root, JsonNode schemaNode, Selector selector, int depth,
                                                            int refDepth) {
        if (refDepth > MAX_REF_DEPTH) {
            return null;
        }
        if (schemaNode.isBoolean()) {
            return schemaNode.booleanValue() ? null : List.of();
        }
        JsonNode ref = resolveRef(root, schemaNode, refDepth);
        if (ref != null) {
            if (ref == schemaNode) {
                return null; // unresolvable $ref — open
            }
            return childCandidates(root, ref, selector, depth, refDepth + 1);
        }
        if (schemaNode.has("anyOf") || schemaNode.has("oneOf")) {
            String keyword = schemaNode.has("anyOf") ? "anyOf" : "oneOf";
            return unionCandidates(root, schemaNode.get(keyword), selector, depth, refDepth);
        }
        if (schemaNode.has("allOf")) {
            return unionCandidates(root, schemaNode.get("allOf"), selector, depth, refDepth);
        }
        if (schemaNode.has("not")) {
            return null;
        }
        if (selector instanceof Selector.Name name) {
            return nameCandidates(schemaNode, name.value());
        }
        if (selector instanceof Selector.Index index) {
            return indexCandidates(schemaNode, index.index());
        }
        return wildcardCandidates(schemaNode); // Wildcard
    }

    private static @Nullable List<JsonNode> unionCandidates(JsonNode root, JsonNode combinator, Selector selector, int depth,
                                                            int refDepth) {
        if (!combinator.isArray()) {
            return null;
        }
        List<JsonNode> out = new ArrayList<>();
        boolean sawUnknown = false;
        for (JsonNode branch : combinator) {
            List<JsonNode> sub = childCandidates(root, branch, selector, depth, refDepth);
            if (sub == null) {
                sawUnknown = true;
            }
            else {
                out.addAll(sub);
            }
        }
        return sawUnknown ? null : out;
    }

    private static @Nullable List<JsonNode> nameCandidates(JsonNode schemaNode, String name) {
        String pinnedType = singleType(schemaNode);
        if (pinnedType != null && !"object".equals(pinnedType)) {
            return List.of(); // members impossible under a non-object pin
        }
        List<JsonNode> covered = new ArrayList<>();
        boolean sawProperties = false;
        boolean sawPatternMatch = false;
        JsonNode properties = object(schemaNode.get("properties"));
        JsonNode patternProperties = object(schemaNode.get("patternProperties"));
        if (properties != null && properties.has(name)) {
            sawProperties = true;
            covered.add(properties.get(name));
        }
        if (patternProperties != null) {
            if (!compilesAll(patternProperties)) {
                return null; // an uncompilable pattern — unknown
            }
            for (var it = patternProperties.properties().iterator(); it.hasNext();) {
                var field = it.next();
                if (matches(field.getKey(), name)) {
                    sawPatternMatch = true;
                    covered.add(field.getValue());
                }
            }
        }
        if (sawProperties || sawPatternMatch) {
            return covered; // properties and patternProperties take precedence over additionalProperties
        }
        JsonNode unevaluated = schemaNode.get("unevaluatedProperties");
        JsonNode additional = schemaNode.get("additionalProperties");
        JsonNode rest = unevaluated != null ? unevaluated : additional;
        if (rest == null) {
            return null; // no constraint: the position could hold anything
        }
        if (rest.isBoolean()) {
            return rest.booleanValue() ? null : List.of();
        }
        if (rest.isObject()) {
            return List.of(rest);
        }
        return null;
    }

    private static @Nullable List<JsonNode> indexCandidates(JsonNode schemaNode, long index) {
        String pinnedType = singleType(schemaNode);
        if (pinnedType != null && !"array".equals(pinnedType)) {
            return List.of(); // elements impossible under a non-array pin
        }
        JsonNode prefixItems = schemaNode.get("prefixItems");
        if (prefixItems != null && prefixItems.isArray()) {
            if (index >= 0 && index < prefixItems.size()) {
                JsonNode pinned = prefixItems.get((int) index);
                return pinned != null ? List.of(pinned) : null;
            }
            JsonNode items = schemaNode.get("items");
            if (items == null) {
                return null; // trailing elements unconstrained
            }
            return tupleElement(items);
        }
        JsonNode items = schemaNode.get("items");
        if (items != null && items.isArray()) {
            // draft-07 tuple form
            if (index >= 0 && index < items.size()) {
                return List.of(items.get((int) index));
            }
            JsonNode additionalItems = schemaNode.get("additionalItems");
            if (additionalItems == null) {
                return null;
            }
            return tupleElement(additionalItems);
        }
        if (items != null) {
            return tupleElement(items);
        }
        return null; // no tuple keywords: elements unconstrained
    }

    /** The element subschema for one position past the prefix, or null when anything is allowed. */
    private static @Nullable List<JsonNode> tupleElement(JsonNode schema) {
        if (schema.isBoolean()) {
            return schema.booleanValue() ? null : List.of();
        }
        if (schema.isObject()) {
            return List.of(schema);
        }
        return null;
    }

    /** The wildcard candidate set for an object, an array or an untyped schema. */
    private static @Nullable List<JsonNode> wildcardCandidates(JsonNode schemaNode) {
        String pinnedType = singleType(schemaNode);
        if (pinnedType != null) {
            if ("object".equals(pinnedType)) {
                return objectWildcardCandidates(schemaNode);
            }
            if ("array".equals(pinnedType)) {
                return arrayWildcardCandidates(schemaNode);
            }
            return List.of();
        }
        List<JsonNode> object = objectWildcardCandidates(schemaNode);
        List<JsonNode> array = arrayWildcardCandidates(schemaNode);
        if (object == null || array == null) {
            return null; // not pinned to either, but unprovable — open
        }
        List<JsonNode> both = new ArrayList<>(object);
        both.addAll(array);
        return both;
    }

    private static @Nullable List<JsonNode> objectWildcardCandidates(JsonNode schemaNode) {
        String pinnedType = singleType(schemaNode);
        if (pinnedType != null && !"object".equals(pinnedType)) {
            return List.of();
        }
        List<JsonNode> covered = new ArrayList<>();
        JsonNode properties = object(schemaNode.get("properties"));
        JsonNode patternProperties = object(schemaNode.get("patternProperties"));
        if (properties != null) {
            properties.properties().forEach(field -> covered.add(field.getValue()));
        }
        if (patternProperties != null) {
            if (!compilesAll(patternProperties)) {
                return null; // an uncompilable pattern — unknown
            }
            patternProperties.properties().forEach(field -> covered.add(field.getValue()));
        }
        JsonNode unevaluated = schemaNode.get("unevaluatedProperties");
        JsonNode additional = schemaNode.get("additionalProperties");
        JsonNode rest = unevaluated != null ? unevaluated : additional;
        if (rest == null) {
            // members not covered by properties/patternProperties are unconstrained — open
            return null;
        }
        if (rest.isBoolean()) {
            if (rest.booleanValue()) {
                return null; // open, however much is covered
            }
            return covered; // unevaluated members prohibited: only the covered set exists
        }
        if (rest.isObject()) {
            covered.add(rest);
            return covered;
        }
        return null;
    }

    private static @Nullable List<JsonNode> arrayWildcardCandidates(JsonNode schemaNode) {
        String pinnedType = singleType(schemaNode);
        if (pinnedType != null && !"array".equals(pinnedType)) {
            return List.of();
        }
        List<JsonNode> out = new ArrayList<>();
        JsonNode prefixItems = schemaNode.get("prefixItems");
        if (prefixItems != null && prefixItems.isArray()) {
            prefixItems.forEach(out::add);
        }
        JsonNode items = schemaNode.get("items");
        if (items != null && items.isArray()) {
            items.forEach(out::add); // draft-07 tuple form
            return out.isEmpty() ? null : out;
        }
        if (items != null) {
            if (items.isBoolean()) {
                if (!items.booleanValue() && prefixItems == null) {
                    return List.of(); // no items allowed anywhere and no prefix: nothing exists
                }
                if (!items.booleanValue()) {
                    return out.isEmpty() ? null : out;
                }
                return null; // anything allowed beyond the prefix — open
            }
            if (items.isObject()) {
                out.add(items);
                return out;
            }
        }
        else if (prefixItems == null) {
            return null; // no tuple keywords and no items: elements unconstrained
        }
        else {
            return null; // prefixItems but trailing elements unconstrained
        }
        return out.isEmpty() ? null : out;
    }

    /**
     * Every subschema reachable as a child of this node (for the descendant axis) — never includes boolean
     * true (an unconstrained keyword has nothing to descend into) or unresolvable references.
     */
    private static List<JsonNode> allChildSubschemas(JsonNode root, JsonNode schemaNode, int depth, int refDepth) {
        if (refDepth > MAX_REF_DEPTH || depth > MAX_DEPTH) {
            return List.of();
        }
        if (schemaNode.isBoolean()) {
            return List.of();
        }
        JsonNode ref = resolveRef(root, schemaNode, refDepth);
        if (ref != null) {
            if (ref == schemaNode) {
                return List.of();
            }
            return allChildSubschemas(root, ref, depth, refDepth + 1);
        }
        List<JsonNode> out = new ArrayList<>();
        JsonNode properties = object(schemaNode.get("properties"));
        if (properties != null) {
            properties.properties().forEach(field -> out.add(field.getValue()));
        }
        JsonNode patternProperties = object(schemaNode.get("patternProperties"));
        if (patternProperties != null) {
            patternProperties.properties().forEach(field -> out.add(field.getValue()));
        }
        JsonNode unevaluated = schemaNode.get("unevaluatedProperties");
        JsonNode additional = schemaNode.get("additionalProperties");
        if (unevaluated != null && unevaluated.isObject()) {
            out.add(unevaluated);
        }
        else if (additional != null && additional.isObject()) {
            out.add(additional);
        }
        JsonNode prefixItems = schemaNode.get("prefixItems");
        if (prefixItems != null && prefixItems.isArray()) {
            prefixItems.forEach(out::add);
        }
        JsonNode items = schemaNode.get("items");
        if (items != null) {
            if (items.isArray()) {
                items.forEach(out::add); // draft-07 tuple form
            }
            else if (items.isObject()) {
                out.add(items);
            }
        }
        for (String keyword : List.of("anyOf", "oneOf", "allOf")) {
            JsonNode combinator = schemaNode.get(keyword);
            if (combinator != null && combinator.isArray()) {
                combinator.forEach(branch -> {
                    if (!branch.isBoolean() || !branch.booleanValue()) {
                        out.add(branch);
                    }
                });
            }
        }
        JsonNode contains = schemaNode.get("contains");
        if (contains != null && !contains.isBoolean()) {
            out.add(contains);
        }
        return out;
    }

    // ---------------------------------------------------------------------------------------------------
    // Pinning
    // ---------------------------------------------------------------------------------------------------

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

    /** The single pinned type token when the subschema pins exactly one, else null. */
    private static @Nullable String singleType(JsonNode schemaNode) {
        JsonNode type = schemaNode.get("type");
        if (type != null && type.isTextual()) {
            return type.textValue();
        }
        if (type != null && type.isArray() && type.size() == 1 && type.get(0).isTextual()) {
            return type.get(0).textValue();
        }
        return null;
    }

    private static @Nullable JsonNode object(JsonNode node) {
        return node != null && node.isObject() ? node : null;
    }

    private static boolean matches(String pattern, String name) {
        try {
            return Pattern.compile(pattern).matcher(name).find();
        }
        catch (PatternSyntaxException e) {
            return false; // caller treats an uncompilable pattern as unknown via compiles()
        }
    }

    private static boolean compiles(String pattern) {
        try {
            Pattern.compile(pattern);
            return true;
        }
        catch (PatternSyntaxException e) {
            return false;
        }
    }

    private static boolean compilesAll(JsonNode patternProperties) {
        for (var it = patternProperties.properties().iterator(); it.hasNext();) {
            if (!compiles(it.next().getKey())) {
                return false;
            }
        }
        return true;
    }

    /** Resolves a local JSON-Pointer $ref; returns the target node, or the ref node itself when unresolvable. */
    private static @Nullable JsonNode resolveRef(JsonNode root, JsonNode schemaNode, int refDepth) {
        JsonNode ref = schemaNode.get("$ref");
        if (ref == null) {
            return null;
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

}
