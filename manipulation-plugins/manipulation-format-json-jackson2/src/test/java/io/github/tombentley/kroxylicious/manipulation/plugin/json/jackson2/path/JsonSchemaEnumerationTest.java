/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.spi.path.PathProgram;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The best-effort schema-enumeration analysis: {@code hasCandidates} answers whether any conforming datum
 * could have a position selected by the program. {@code false} is exact — nothing anywhere can match, ever —
 * and {@code true} is an over-approximation that errs toward "candidate" on every undecidable construct.
 */
class JsonSchemaEnumerationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode schema(String json) throws Exception {
        return MAPPER.readTree(json);
    }

    private static boolean candidates(JsonNode schema, String path) {
        return JsonSchemaEnumeration.hasCandidates(schema, PathProgram.compile(path));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // the closed-world rules — where a "false" (dead) answer is exact
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void closedObjectWithoutTheNameIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":false}");
        assertFalse(candidates(schema, "$.b"));
    }

    @Test
    void closedObjectWithTheListedNameIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.a"));
    }

    @Test
    void closedObjectUnevaluatedFalseUnlistedIsNotACandidateListedIs() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"unevaluatedProperties\":false}");
        assertFalse(candidates(schema, "$.b"));
        assertTrue(candidates(schema, "$.a"));
    }

    @Test
    void unevaluatedPropertiesObjectGovernsUnlistedNames() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"unevaluatedProperties\":{\"type\":\"string\"}}");
        assertTrue(candidates(schema, "$.b"));
        // the rest subschema is a string — no named position exists below it
        assertFalse(candidates(schema, "$.b.c"));
    }

    @Test
    void patternPropertiesMatchMakesTheNameACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"patternProperties\":{\"^c\":{\"type\":\"string\"}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.card"));
        assertFalse(candidates(schema, "$.a"));
    }

    @Test
    void closedObjectWithNoMembersWildcardIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false}");
        assertFalse(candidates(schema, "$.*"));
    }

    @Test
    void wildcardOverClosedObjectWithMembersIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.*"));
    }

    @Test
    void indexAgainstPinnedNonArrayIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":false}");
        assertFalse(candidates(schema, "$.a[0]"));
    }

    @Test
    void indexAgainstAnyArrayIsACandidateAtAnyIndex() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"array\",\"items\":{\"type\":\"string\"}}},"
                        + "\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.a[0]"));
        // length is deliberately not read — arrays may be any length; only a non-array pin kills the index
        assertTrue(candidates(schema, "$.a[99999]"));
    }

    @Test
    void pinnedElementFlowsIntoTheNextSegment() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"array\","
                        + "\"prefixItems\":[{\"type\":\"object\",\"properties\":{\"b\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}],\"items\":false}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.a[0].b"));
        assertFalse(candidates(schema, "$.a[0].nope"));
    }

    @Test
    void booleanFalseSchemaYieldsNoCandidatesBelowIt() throws Exception {
        JsonNode schema = schema("false");
        assertFalse(candidates(schema, "$.a"));
        assertFalse(candidates(schema, "$..a"));
        // the root position of a schema with zero instances is still claimed as a candidate — over-approximation,
        // never a wrong dead answer
        assertTrue(candidates(schema, "$"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // pinning through const/enum — non-container pins exclude positions
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void constExcludingObjectsMakesNameDead() throws Exception {
        assertFalse(candidates(schema("{\"const\":42}"), "$.a"));
        assertTrue(candidates(schema("{\"const\":{\"a\":1}}"), "$.anything"));
    }

    @Test
    void enumExcludingContainersMakesNameAndWildcardAndIndexDead() throws Exception {
        assertFalse(candidates(schema("{\"enum\":[1,true,\"x\"]}"), "$.a"));
        assertFalse(candidates(schema("{\"enum\":[1,true,\"x\"]}"), "$.*"));
        assertFalse(candidates(schema("{\"enum\":[1,true,\"x\"]}"), "$.a[0]"));
    }

    @Test
    void enumIncludingObjectsDoesNotMakeWildcardOrNameDead() throws Exception {
        assertTrue(candidates(schema("{\"enum\":[{\"a\":1},{\"b\":2}]}"), "$.*"));
        assertTrue(candidates(schema("{\"enum\":[{\"a\":1},\"x\"]}"), "$.a"));
    }

    @Test
    void constNullMakesWildcardDeadAndConstArrayKeepsItOpen() throws Exception {
        assertFalse(candidates(schema("{\"const\":null}"), "$.*"));
        assertTrue(candidates(schema("{\"const\":[]}"), "$.*"));
    }

    @Test
    void constStringExcludesIndex() throws Exception {
        assertFalse(candidates(schema("{\"const\":\"x\"}"), "$.a[0]"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // open worlds — over-approximated to candidate, never dead
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void objectWithoutAdditionalPropertiesIsOpen() throws Exception {
        JsonNode schema = schema("{\"properties\":{\"a\":{\"type\":\"string\"}}}");
        assertTrue(candidates(schema, "$.b"));
    }

    @Test
    void additionalPropertiesTrueIsOpen() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":true}");
        assertTrue(candidates(schema, "$.b"));
    }

    @Test
    void unconstrainedRootIsOpen() throws Exception {
        assertTrue(candidates(schema("{}"), "$.a.b.c"));
    }

    @Test
    void booleanTrueRootIsOpen() throws Exception {
        assertTrue(candidates(schema("true"), "$.a.b.c"));
    }

    @Test
    void remoteRefIsOverApproximatedToCandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"card\":{\"$ref\":\"https://internal/schema.json\"}},"
                        + "\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.card.cvv"));
    }

    @Test
    void unresolvableLocalRefIsOverApproximatedToCandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"card\":{\"$ref\":\"#/$defs/nope\"}},"
                        + "\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.card.cvv"));
    }

    @Test
    void dynamicRefIsOverApproximatedToCandidate() throws Exception {
        JsonNode schema = schema("{\"$dynamicRef\":\"#x\"}");
        assertTrue(candidates(schema, "$.cvv"));
        assertTrue(candidates(schema, "$..cvv"));
    }

    @Test
    void notIsOverApproximatedToCandidate() throws Exception {
        assertTrue(candidates(schema("{\"not\":{\"type\":\"string\"}}"), "$.a"));
    }

    @Test
    void uncompilablePatternPropertiesIsOverApproximatedToCandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"patternProperties\":{\"^(\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$.anything"));
    }

    @Test
    void wildcardOverUnconstrainedArrayIsACandidate() throws Exception {
        assertTrue(candidates(schema("{\"type\":\"array\"}"), "$.*"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // unions and applicator worlds — branch disjunctions
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void anyOfWithOneCandidateBranchIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"object\",\"properties\":{\"cvv\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}]}");
        assertTrue(candidates(schema, "$.cvv"));
    }

    @Test
    void anyOfWithNoCandidateBranchIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"anyOf\":[{\"type\":\"string\"},{\"type\":\"object\",\"properties\":{},"
                        + "\"additionalProperties\":false}]}");
        assertFalse(candidates(schema, "$.cvv"));
    }

    @Test
    void allOfOfClosedWorldsWithoutTheNameIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"allOf\":[{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false},"
                        + "{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false}]}");
        assertFalse(candidates(schema, "$.cvv"));
    }

    @Test
    void allOfWithAnOpenBranchIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"allOf\":[{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false},{}]}");
        assertTrue(candidates(schema, "$.cvv"));
    }

    @Test
    void oneOfBranchPinningIsHonoured() throws Exception {
        JsonNode schema = schema(
                "{\"oneOf\":[{\"type\":\"integer\"},{\"type\":\"string\"}]}");
        assertFalse(candidates(schema, "$.a"));
    }

    @Test
    void thenWorldContributesCandidates() throws Exception {
        // the main world is closed without cvv, but a conforming instance in the then-world could carry it
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false,"
                        + "\"if\":{\"const\":{}},\"then\":{\"properties\":{\"cvv\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}}");
        assertTrue(candidates(schema, "$.cvv"));
    }

    @Test
    void dependentSchemasWorldContributesCandidates() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"additionalProperties\":false,"
                        + "\"dependentSchemas\":{\"a\":{\"properties\":{\"cvv\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}}}");
        assertTrue(candidates(schema, "$.cvv"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // references and recursion
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void localRefResolvesForEnumeration() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"card\":{\"$ref\":\"#/$defs/card\"}},"
                        + "\"additionalProperties\":false,"
                        + "\"$defs\":{\"card\":{\"type\":\"object\",\"properties\":{\"number\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}}}");
        assertTrue(candidates(schema, "$.card.number"));
        assertFalse(candidates(schema, "$.card.cvv"));
    }

    @Test
    void recursiveRefTerminatesAndEnumerates() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"child\":{\"$ref\":\"#\"},\"item\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$..child"));
        assertTrue(candidates(schema, "$..item"));
        assertFalse(candidates(schema, "$..cvv"));
    }

    @Test
    void localRefCycleThroughDefsTerminates() throws Exception {
        JsonNode schema = schema(
                "{\"$defs\":{\"node\":{\"type\":\"object\",\"properties\":{\"next\":{\"$ref\":\"#/$defs/node\"},"
                        + "\"secret\":{\"type\":\"string\"}},\"additionalProperties\":false}},"
                        + "\"$ref\":\"#/$defs/node\"}");
        assertTrue(candidates(schema, "$..secret"));
        assertFalse(candidates(schema, "$..nope"));
    }

    @Test
    void refToBooleanTrueBranchIsOverApproximatedToCandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"anything\":{\"$ref\":\"#/$defs/anything\"}},"
                        + "\"additionalProperties\":false,\"$defs\":{\"anything\":true}}");
        assertTrue(candidates(schema, "$.anything.deep.path"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // arrays and tuples
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void wildcardOverTupleWithItemsFalseIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"array\",\"prefixItems\":[{\"type\":\"string\"}],\"items\":false}");
        assertTrue(candidates(schema, "$.*"));
    }

    @Test
    void wildcardOverClosedEmptyArrayIsNotACandidate() throws Exception {
        assertFalse(candidates(schema("{\"type\":\"array\",\"items\":false}"), "$.*"));
    }

    @Test
    void indexZeroIntoPrefixItemsFalseIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"array\",\"prefixItems\":[false],\"items\":false}");
        assertFalse(candidates(schema, "$[0]"));
    }

    @Test
    void draft07TupleFormIsHonoured() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"array\",\"items\":[{\"type\":\"object\",\"properties\":{\"b\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}],\"additionalItems\":false}");
        assertTrue(candidates(schema, "$[0].b"));
        assertFalse(candidates(schema, "$[0].nope"));
        assertFalse(candidates(schema, "$[1]"));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // the descendant axis
    // ─────────────────────────────────────────────────────────────────────────

    @Test
    void deepScanFindsANestedCandidateAnywhereInTheDocument() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"card\":{\"type\":\"object\","
                        + "\"properties\":{\"number\":{\"type\":\"string\"},\"cvv\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$..cvv"));
        assertTrue(candidates(schema, "$..number"));
    }

    @Test
    void deepScanDeadAgainstAClosedDocumentIsNotACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"card\":{\"type\":\"object\","
                        + "\"properties\":{\"number\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false},\"items\":{\"type\":\"array\","
                        + "\"items\":{\"type\":\"object\",\"properties\":{\"keep\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}}},\"additionalProperties\":false}");
        assertFalse(candidates(schema, "$..cvv"));
        assertTrue(candidates(schema, "$..keep"));
    }

    @Test
    void deepScanIntoAnyOfBranchesIsACandidate() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"anyOf\":[{\"type\":\"string\"},"
                        + "{\"type\":\"object\",\"properties\":{\"secret\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}]}},\"additionalProperties\":false}");
        assertTrue(candidates(schema, "$..secret"));
    }

    @Test
    void rootDollarIsAlwaysACandidate() throws Exception {
        assertTrue(candidates(schema("{\"const\":42}"), "$"));
    }
}
