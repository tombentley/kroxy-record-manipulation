/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.spi.path.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CompiledValidation;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationEntry;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationSubCheck;

/**
 * The best-effort pinned-type analysis: schema-pinned positions are compared against the entry's sub-checks,
 * and an uncovered branch or an unreachable sub-check is a finding — never an error.
 */
class PinnedTypesTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode schema(String json) throws Exception {
        return MAPPER.readTree(json);
    }

    private static CompiledValidation compiled(String path, ValidationSubCheck... subChecks) {
        ValidationEntry entry = new ValidationEntry(PathProgram.compile(path), List.of(subChecks), "test-entry", 0L, null);
        return CompiledValidation.untyped(entry);
    }

    private static ValidationSubCheck subCheck(String kind, String check, String message) {
        return ValidationSubCheck.of(List.of(kind), check, message);
    }

    private static ValidationSubCheck listSubCheck(List<String> kinds, String check, String message) {
        return ValidationSubCheck.of(kinds, check, message);
    }

    @Test
    void pinnedStringWithIntOnlyEntryReportsUncoveredAndUnreachable() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"postcode\":{\"type\":\"string\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.postcode",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings)
                .anyMatch(f -> f.contains("'STRING'") && f.contains("$.postcode") && f.contains("test-entry"));
        Assertions.assertThat(findings)
                .anyMatch(f -> f.contains("sub-check at index 0") && f.contains("admitted by no position"));
    }

    @Test
    void pinnedStringWithStringEntryReportsNothing() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"postcode\":{\"type\":\"string\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.postcode",
                subCheck("string", "true", "string accepted"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void anyOfEnumeratesPinnedBranches() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"anyOf\":[{\"type\":\"integer\"},{\"type\":\"string\"}]}},\"additionalProperties\":false}");

        // int-only entry: STRING branch uncovered, INTEGER branch covers the int sub-check
        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings)
                .anyMatch(f -> f.contains("'STRING'"))
                .noneMatch(f -> f.contains("admitted by no position"));

        // string-only entry: INTEGER branch uncovered
        List<String> findingsString = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("string", "true", "string only"))));

        Assertions.assertThat(findingsString).anyMatch(f -> f.contains("'INTEGER'"));
    }

    @Test
    void oneOfEnumeratesPinnedBranches() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"oneOf\":[{\"type\":\"number\"},{\"type\":\"null\"}]}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("string", "true", "string only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'INTEGER'"));
        Assertions.assertThat(findings).anyMatch(f -> f.contains("'DECIMAL'"));
        Assertions.assertThat(findings).anyMatch(f -> f.contains("'NULL'"));
    }

    @Test
    void allOfIntersectsPinnedBranches() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"allOf\":[{\"type\":\"integer\"},{\"type\":\"integer\"}]}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int accepted"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void enumPinsToLiteralTypes() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"enum\":[1,\"two\",null]}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'STRING'"));
        Assertions.assertThat(findings).anyMatch(f -> f.contains("'NULL'"));
    }

    @Test
    void constPinsToTheLiteralType() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"flag\":{\"const\":true}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.flag",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'BOOLEAN'"));
    }

    @Test
    void numberTypeDecomposesIntoIntegerAndDecimalBranches() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"number\"}},\"additionalProperties\":false}");

        List<String> intOnly = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int only"))));
        Assertions.assertThat(intOnly).anyMatch(f -> f.contains("'DECIMAL'"));
        Assertions.assertThat(intOnly).noneMatch(f -> f.contains("'INTEGER'"));

        List<String> doubleOnly = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("double", "true", "double only"))));
        Assertions.assertThat(doubleOnly).anyMatch(f -> f.contains("'INTEGER'"));
        Assertions.assertThat(doubleOnly).noneMatch(f -> f.contains("'DECIMAL'"));

        List<String> intAndDouble = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int"),
                subCheck("double", "true", "double"))));
        Assertions.assertThat(intAndDouble).isEmpty();
    }

    @Test
    void localRefResolvesForPinning() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\","
                        + "\"properties\":{\"postcode\":{\"$ref\":\"#/definitions/pc\"}},"
                        + "\"definitions\":{\"pc\":{\"type\":\"string\"}},"
                        + "\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.postcode",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'STRING'"));
    }

    @Test
    void remoteRefYieldsNoClaims() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"postcode\":{\"$ref\":\"https://example.com/schemas/pc.json\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.postcode",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void additionalPropertiesTrueYieldsNoClaims() throws Exception {
        JsonNode schema = schema("{\"type\":\"object\",\"additionalProperties\":true}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.whatever",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void openWildcardYieldsNoClaims() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}}}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.*",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void closedWildcardPinsMembers() throws Exception {
        // additionalProperties:false pins every member position to a properties entry
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"},\"b\":{\"type\":\"integer\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.*",
                subCheck("string", "true", "string only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'INTEGER'"));
    }

    @Test
    void unevaluatedPropertiesFalseClosesTheWildcard() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"a\":{\"type\":\"string\"}},\"unevaluatedProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.*",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'STRING'"));
    }

    @Test
    void prefixItemsAndItemsCloseTuplePositions() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"pair\":{\"type\":\"array\",\"prefixItems\":[{\"type\":\"string\"},{\"type\":\"integer\"}],\"items\":false}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.pair[*]",
                subCheck("string", "true", "string only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'INTEGER'"));
    }

    @Test
    void deepScanFindsPinnedPositionsAnywhereInTheDocument() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\","
                        + "\"properties\":{\"a\":{\"type\":\"object\",\"properties\":{\"postcode\":{\"type\":\"string\"}},\"additionalProperties\":false},"
                        + "\"b\":{\"type\":\"object\",\"properties\":{\"postcode\":{\"type\":\"string\"}},\"additionalProperties\":false}},"
                        + "\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$..postcode",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("'STRING'"));
    }

    @Test
    void catchAllSuppressesUncoveredButSpecificSubCheckIsStillUnreachable() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"postcode\":{\"type\":\"string\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.postcode",
                subCheck("int", "true", "int only"),
                subCheck("any", "true", "catch-all"))));

        Assertions.assertThat(findings).noneMatch(f -> f.contains("no sub-check of the entry"));
        Assertions.assertThat(findings).anyMatch(f -> f.contains("sub-check at index 0"));
    }

    @Test
    void byteAndTimestampKindsAreUnreachableUnderAnyPin() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"integer\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("bytes", "true", "bytes only"),
                subCheck("timestamp", "true", "timestamp only"))));

        Assertions.assertThat(findings).anyMatch(f -> f.contains("sub-check at index 0"));
        Assertions.assertThat(findings).anyMatch(f -> f.contains("sub-check at index 1"));
    }

    @Test
    void numberPinnedPositionCanReachBothIntAndDoubleSubChecks() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"number\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int"),
                subCheck("double", "true", "double"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void kindListAdmitsThePinnedType() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"integer\"}},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                listSubCheck(List.of("int", "bytes"), "true", "int or bytes"))));

        Assertions.assertThat(findings).isEmpty();
    }

    @Test
    void pinningUnderABooleanSchemaTrueIsIgnored() throws Exception {
        JsonNode schema = schema(
                "{\"type\":\"object\",\"properties\":{\"n\":true},\"additionalProperties\":false}");

        List<String> findings = PinnedTypes.analyze(schema, List.of(compiled("$.n",
                subCheck("int", "true", "int only"))));

        Assertions.assertThat(findings).isEmpty();
    }
}
