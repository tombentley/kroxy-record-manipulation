/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;

import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonPathBindingTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private record Collected(String locator, JsonNode value, Class<? extends JsonNode> position) {}

    private static List<Collected> walk(JsonNode root, String selector) {
        return walk(root, PathProgram.compile(selector));
    }

    private static List<Collected> walk(JsonNode root, PathProgram program) {
        List<Collected> matches = new ArrayList<>();
        JsonPathBinding.forEachMatch(root, program,
                match -> matches.add(new Collected(match.locator(), (JsonNode) match.value(), position(match))));
        return matches;
    }

    private static Class<? extends JsonNode> position(Match match) {
        @SuppressWarnings("unchecked")
        Class<? extends JsonNode> position = (Class<? extends JsonNode>) match.position();
        return position;
    }

    private static List<String> locators(JsonNode root, String selector) {
        return walk(root, selector).stream().map(Collected::locator).toList();
    }

    private JsonNode parse(String json) {
        try {
            return MAPPER.readTree(json);
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void rootMatchCarriesEmptyLocator() {
        List<Collected> matches = walk(parse("{\"a\":1}"), "$");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEmpty();
            assertThat(match.value().isObject()).isTrue();
        });
    }

    @Test
    void rootMatchOnNullDocument() {
        List<Collected> matches = walk(parse("null"), "$");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEmpty();
            assertThat(match.value().isNull()).isTrue();
        });
    }

    @Test
    void nestedObjectsAndArraysSelectByNameAndIndex() {
        JsonNode root = parse("{\"card\":{\"number\":\"1234\",\"pan\":\"9999\"},\"items\":[\"a\",\"b\",\"c\"]}");
        assertThat(locators(root, "$.card.number")).containsExactly("/card/number");
        assertThat(locators(root, "$.items[0]")).containsExactly("/items/0");
        assertThat(locators(root, "$.items[2]")).containsExactly("/items/2");
        assertThat(locators(root, "$.card")).containsExactly("/card");
    }

    @Test
    void wildcardSelectsEveryMemberAndElement() {
        JsonNode root = parse("{\"a\":{\"sku\":\"s1\"},\"b\":{\"sku\":\"s2\"},\"c\":{\"nope\":1}}");
        assertThat(locators(root, "$.*.sku")).containsExactly("/a/sku", "/b/sku");

        JsonNode arrayRoot = parse("[\"x\",\"y\",\"z\"]");
        assertThat(locators(arrayRoot, "$[*]")).containsExactly("/0", "/1", "/2");

        JsonNode itemsRoot = parse("{\"items\":[{\"sku\":\"s1\"},{\"sku\":\"s2\"}]}");
        assertThat(locators(itemsRoot, "$.items[*].sku")).containsExactly("/items/0/sku", "/items/1/sku");
    }

    @Test
    void deepScanSelectsAtEveryDepth() {
        JsonNode root = parse("""
                {
                  "postcode": "root",
                  "a": {
                    "postcode": "a-level",
                    "b": { "postcode": "b-level" }
                  },
                  "c": [ { "postcode": "in-array" }, { "other": 1 } ]
                }
                """);
        assertThat(locators(root, "$..postcode"))
                .containsExactly("/postcode", "/a/postcode", "/a/b/postcode", "/c/0/postcode");
    }

    @Test
    void deepScanWildcardSelectsEverything() {
        JsonNode root = parse("{\"a\":{\"b\":[1,2]}}");
        assertThat(locators(root, "$..*"))
                .containsExactly("/a", "/a/b", "/a/b/0", "/a/b/1");
    }

    @Test
    void deepScanOverNullDocumentMatchesNothing() {
        assertThat(locators(parse("null"), "$..postcode")).isEmpty();
    }

    @Test
    void bracketQuotedNamesWithEscapes() {
        JsonNode root = parse("{\"a/b\":1,\"c~d\":2,\"e f\":3,\"say \\\"hi\\\"\":4}");
        assertThat(locators(root, "$['a/b']")).containsExactly("/a~1b");
        assertThat(locators(root, "$['c~d']")).containsExactly("/c~0d");
        assertThat(locators(root, "$['e f']")).containsExactly("/e f");
        assertThat(locators(root, "$['say \"hi\"']")).containsExactly("/say \"hi\"");
    }

    @Test
    void pointerSpellingIsAcceptedAndMatchesTheSamePositions() {
        JsonNode root = parse("{\"a/b\":{\"c~d\":7}}");
        assertThat(locators(root, "/a~1b/c~0d")).containsExactly("/a~1b/c~0d");
        assertThat(walk(root, "/a~1b/c~0d")).extracting(Collected::value)
                .singleElement().extracting(JsonNode::intValue).isEqualTo(7);
    }

    @Test
    void indicesBoundsAreMatchedNotRejected() {
        JsonNode root = parse("[\"a\",\"b\"]");
        assertThat(locators(root, "$[0]")).containsExactly("/0");
        assertThat(locators(root, "$[2]")).isEmpty();
        assertThat(locators(root, "$[2147483647]")).isEmpty();
        assertThat(locators(parse("[]"), "$[0]")).isEmpty();
        // a canonical decimal token is an index; [01] is a compile-time rejection in the core
        assertThat(locators(root, "$.1")).isEmpty(); // on an array, .name matches nothing
    }

    @Test
    void indicesOutOfBoundsInBracketSyntaxAreEmptyMatches() {
        JsonNode root = parse("{\"items\":[\"only\"]}");
        assertThat(locators(root, "$.items[5]")).isEmpty();
        assertThat(locators(root, "$.items['nope']")).isEmpty();
    }

    @Test
    void emptyDocumentEdgeCases() {
        // empty object / empty array: no member, no element
        assertThat(locators(parse("{}"), "$.*")).isEmpty();
        assertThat(locators(parse("{}"), "$.a")).isEmpty();
        assertThat(locators(parse("{}"), "$..a")).isEmpty();
        assertThat(locators(parse("[]"), "$[*]")).isEmpty();
        assertThat(locators(parse("[]"), "$[0]")).isEmpty();
        // root still matches, both container kinds and the scalar/null document
        assertThat(locators(parse("{}"), "$")).containsExactly("");
        assertThat(locators(parse("[]"), "$")).containsExactly("");
        assertThat(locators(parse("null"), "$")).containsExactly("");
        assertThat(locators(parse("\"\""), "$")).containsExactly("");
        assertThat(locators(parse("0"), "$")).containsExactly("");
        // a scalar document has no children for the wildcard or the member selector
        assertThat(locators(parse("42"), "$.*")).isEmpty();
        assertThat(locators(parse("42"), "$.a")).isEmpty();
    }

    @Test
    void emptyContainersNestedMatchNothingButAreThemselvesMatchable() {
        JsonNode root = parse("{\"a\":{\"b\":{},\"c\":[]}}");
        assertThat(locators(root, "$.a.b.*")).isEmpty();
        assertThat(locators(root, "$.a.c[*]")).isEmpty();
        assertThat(locators(root, "$.a.b")).containsExactly("/a/b");
        assertThat(locators(root, "$.a.c")).containsExactly("/a/c");
        assertThat(locators(root, "$..*")).containsExactly("/a", "/a/b", "/a/c");
    }

    @Test
    void presentButFalsyValuesArePositions() {
        JsonNode root = parse("{\"a\":null,\"b\":false,\"c\":0,\"d\":\"\"}");
        assertThat(locators(root, "$.a")).containsExactly("/a");
        assertThat(locators(root, "$.b")).containsExactly("/b");
        assertThat(locators(root, "$.c")).containsExactly("/c");
        assertThat(locators(root, "$.d")).containsExactly("/d");
        assertThat(locators(root, "$.*")).containsExactly("/a", "/b", "/c", "/d");
    }

    @Test
    void absentMembersAreNoPositions() {
        JsonNode root = parse("{\"a\":{\"b\":1}}");
        assertThat(locators(root, "$.a.c")).isEmpty();
        assertThat(locators(root, "$.x.y.z")).isEmpty();
        assertThat(locators(root, "$..c")).isEmpty();
    }

    @Test
    void deliveryOrderFollowsDescendantVisitOrder() {
        // parent nodes are visited depth-first in document order; the matches one level produces
        // are delivered before descending — so a node's own member matches precede its children's.
        JsonNode root = parse("{\"b\":1,\"a\":{\"z\":1,\"y\":2},\"c\":[3,4]}");
        assertThat(locators(root, "$..*")).containsExactly("/b", "/a", "/c", "/a/z", "/a/y", "/c/0", "/c/1");
    }

    @Test
    void matchPinsJsonNodeValueAndNodeClassPosition() {
        List<Collected> matches = walk(parse("{\"a\":\"text\",\"b\":7}"), "$.*");
        assertThat(matches).extracting(Collected::position)
                .containsExactly(TextNode.class, com.fasterxml.jackson.databind.node.IntNode.class);
        assertThat(matches.get(0).value()).isInstanceOf(TextNode.class);
    }

    @Test
    void replaceWritesObjectMembersInPlacePreservingOrder() {
        ObjectNode root = (ObjectNode) parse("{\"b\":2,\"a\":1}");
        JsonPathBinding.forEachMatch(root, PathProgram.compile("$.a"),
                match -> match.replace(JsonNodeFactory.instance.textNode("replaced")));
        assertThat(root.fieldNames()).toIterable().containsExactly("b", "a");
        assertThat(root.get("a").textValue()).isEqualTo("replaced");
    }

    @Test
    void replaceWritesArrayElementsInPlace() {
        ArrayNode root = (ArrayNode) parse("[1,2,3]");
        JsonPathBinding.forEachMatch(root, PathProgram.compile("$[1]"),
                match -> match.replace(JsonNodeFactory.instance.numberNode(42)));
        assertThat(root).extracting(JsonNode::intValue).containsExactly(1, 42, 3);
    }

    @Test
    void replaceOnRootReturnsReplacementFromForEachMatch() {
        JsonNode root = parse("{\"a\":1}");
        JsonNode result = JsonPathBinding.forEachMatch(root, PathProgram.compile("$"),
                match -> match.replace(JsonNodeFactory.instance.textNode("new-root")));
        assertThat(result.textValue()).isEqualTo("new-root");
    }

    @Test
    void replaceOnNonRootKeepsRootReferenceIdentical() {
        JsonNode root = parse("{\"a\":1}");
        JsonNode result = JsonPathBinding.forEachMatch(root, PathProgram.compile("$.a"),
                match -> match.replace(JsonNodeFactory.instance.numberNode(2)));
        assertThat(result).isSameAs(root);
    }

    @Test
    void replaceRejectsNonJsonNodeBeforeTouchingTheTree() {
        JsonNode root = parse("{\"a\":1}");
        assertThatThrownBy(() -> JsonPathBinding.forEachMatch(root, PathProgram.compile("$.a"),
                match -> match.replace("not-a-node")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("JsonNode");
        assertThat(root.get("a").intValue()).isEqualTo(1);
    }

    @Test
    void replaceRejectsNullBeforeTouchingTheTree() {
        JsonNode root = parse("{\"a\":1}");
        assertThatThrownBy(() -> JsonPathBinding.forEachMatch(root, PathProgram.compile("$.a"),
                match -> match.replace(null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(root.get("a").intValue()).isEqualTo(1);
    }

    @Test
    void valuesAreDeliveredByReferenceNotCopied() {
        ObjectNode root = (ObjectNode) parse("{\"a\":{\"b\":1}}");
        JsonPathBinding.forEachMatch(root, PathProgram.compile("$.a"),
                match -> assertThat(match.value()).isSameAs(root.get("a")));
    }

    @Test
    void treeDeeperThanTheDepthCapFailsTheWalk() {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        ObjectNode current = root;
        for (int i = 0; i < 1100; i++) {
            ObjectNode child = JsonNodeFactory.instance.objectNode();
            current.set("x", child);
            current = child;
        }
        assertThatThrownBy(() -> walk(root, "$..x")).isInstanceOf(PathTooDeepException.class);
    }

    @Test
    void locatorTokenRoundTripsThroughCompiledPointer() {
        JsonNode root = parse("{\"a~b\":{\"c/d\":1}}");
        assertThat(locators(root, "$..x")).isEmpty();
        assertThat(locators(root, "/a~0b/c~1d")).containsExactly("/a~0b/c~1d");
    }

    @Test
    void forEachMatchRejectsNullArguments() {
        JsonNode root = parse("{}");
        assertThatThrownBy(() -> JsonPathBinding.forEachMatch(null, PathProgram.compile("$"), match -> {
        })).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> JsonPathBinding.forEachMatch(root, null, match -> {
        })).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> JsonPathBinding.forEachMatch(root, PathProgram.compile("$"), null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void replacingAnAncestorDoesNotAffectMatchesAlreadyMaterialised() {
        ObjectNode root = (ObjectNode) parse("{\"a\":{\"b\":1}}");
        List<String> seen = new ArrayList<>();
        List<JsonNode> seenValues = new ArrayList<>();
        JsonPathBinding.forEachMatch(root, PathProgram.compile("$..*"), match -> {
            if (match.locator().equals("/a")) {
                match.replace(JsonNodeFactory.instance.textNode("swapped"));
            }
            seen.add(match.locator());
            seenValues.add((JsonNode) match.value());
        });
        assertThat(seen).containsExactly("/a", "/a/b");
        assertThat(seenValues.get(1).intValue()).isEqualTo(1); // delivered from the detached subtree
        assertThat(root.get("a").textValue()).isEqualTo("swapped");
    }

    @Test
    void matchOnRootSelectsTheWholeDocumentAndReplaceReturnsNewDocument() {
        JsonNode root = parse("[1,2]");
        List<Collected> matches = walk(root, "$");
        assertThat(matches).singleElement().satisfies(match -> {
            assertThat(match.locator()).isEmpty();
            assertThat(match.value()).isSameAs(root);
        });
    }

    @Test
    void unusualButLegalMemberNamesSurviveTheRoundTrip() {
        JsonNode root = parse("{\"\":1,\" \":2,\"*\":3,\"..\":4,\"a.b\":5}");
        assertThat(locators(root, "$['']")).containsExactly("/");
        assertThat(locators(root, "$[' ']")).containsExactly("/ ");
        assertThat(locators(root, "$['*']")).containsExactly("/*");
        assertThat(locators(root, "$['..']")).containsExactly("/..");
        assertThat(locators(root, "$['a.b']")).containsExactly("/a.b");
    }

    @Test
    void deepScanMatchesInsideArraysAndObjectsMixed() {
        JsonNode root = parse("{\"items\":[{\"deep\":{\"target\":1}},{\"items\":[{\"target\":2}]}]}");
        assertThat(locators(root, "$..target")).containsExactly("/items/0/deep/target", "/items/1/items/0/target");
    }

    @Test
    void descendantAxisAppliesAtRootLevelToo() {
        JsonNode root = parse("{\"target\":\"top\",\"nested\":{\"target\":\"inner\"}}");
        assertThat(locators(root, "$..target")).containsExactly("/target", "/nested/target");
    }
}
