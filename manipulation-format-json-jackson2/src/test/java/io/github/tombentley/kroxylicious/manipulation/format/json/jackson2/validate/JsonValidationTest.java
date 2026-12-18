/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.validate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.SacrificialServer;
import io.github.tombentley.kroxylicious.manipulation.schema.model.ContentId;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonValidationTest {

    private static final String JSON_OBJECT = "{ \"type\": \"object\", \"properties\": { \"a\": { \"type\": \"integer\" } }, \"required\": [\"a\"] }";

    private static ByteBuffer utf8(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static SchemaEntry jsonEntry(int id, String schemaText) {
        ContentId typedId = new ContentId(id);
        return SchemaEntry.of(typedId, "JSON", Map.of(TreeType.Jackson2.INSTANCE,
                new JsonSchemaCompiler().compile(typedId, schemaText)), Map.of());
    }

    @Test
    void jsonConformingPayloadYieldsNoProblems() {
        SchemaEntry entry = jsonEntry(51, JSON_OBJECT);
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": 1}"))).isEmpty();
        JsonValidation.requireJsonConforms(entry, utf8("{\"a\": 1}")); // no throw
    }

    @Test
    void jsonViolatingPayloadYieldsProblems() {
        SchemaEntry entry = jsonEntry(52, JSON_OBJECT);
        List<String> problems = JsonValidation.validateJson(entry, utf8("{\"b\": 1}"));
        assertThat(problems).isNotEmpty();
        assertThat(problems.get(0)).contains("ContentId(52)");
        assertThatThrownBy(() -> JsonValidation.requireJsonConforms(entry, utf8("{\"b\": 1}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(52)");
    }

    @Test
    void jsonWrongValueTypeYieldsProblems() {
        SchemaEntry entry = jsonEntry(53, JSON_OBJECT);
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": \"not-an-integer\"}")))
                .isNotEmpty();
    }

    @Test
    void jsonPayloadThatIsNotJsonYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(54, JSON_OBJECT);
        List<String> problems = JsonValidation.validateJson(entry, utf8("not json {"));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("ContentId(54)");
    }

    @Test
    void jsonEmptyPayloadYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(55, JSON_OBJECT);
        assertThat(JsonValidation.validateJson(entry, ByteBuffer.wrap(new byte[0]))).hasSize(1);
    }

    @Test
    void jsonPayloadWithTrailingGarbageYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(56, JSON_OBJECT);
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": 1} garbage")))
                .hasSize(1)
                .allSatisfy(problem -> assertThat(problem).contains("ContentId(56)"));
    }

    @Test
    void jsonPayloadWithConcatenatedDocumentsYieldsOneProblem() {
        SchemaEntry entry = jsonEntry(57, JSON_OBJECT);
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": 1}{\"a\": 2}")))
                .hasSize(1);
    }

    @Test
    void jsonPayloadWithDuplicateKeysFailsToConform() {
        // a downstream first-wins parser would see {"role":"admin"}; last-wins validation alone would wave it through
        SchemaEntry entry = jsonEntry(58, "{ \"type\": \"object\", \"properties\": { \"role\": {\"type\":\"string\"} }, \"required\": [\"role\"] }");
        List<String> problems = JsonValidation.validateJson(entry, utf8("{\"role\":\"admin\",\"role\":\"user\"}"));
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0)).contains("ContentId(58)").containsIgnoringCase("duplicate");
    }

    @Test
    void jsonPayloadThatIsNotUtf8FailsToConform() {
        SchemaEntry entry = jsonEntry(59, JSON_OBJECT);
        byte[] utf16 = "{\"a\": 1}".getBytes(StandardCharsets.UTF_16LE); // no BOM: a UTF-16LE document, ambiguous with UTF-8
        assertThat(JsonValidation.validateJson(entry, ByteBuffer.wrap(utf16)))
                .hasSize(1)
                .allSatisfy(problem -> assertThat(problem).contains("ContentId(59)"));
    }

    @Test
    void jsonSchemaWithRemoteRefNeverFetchesIt() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            String remoteRef = "{ \"type\": \"object\", \"properties\": { "
                    + "\"a\": { \"$ref\": \"" + remote.baseUrl() + "/remote.json\" } } }";
            SchemaEntry entry = jsonEntry(58, remoteRef);
            List<String> problems = JsonValidation.validateJson(entry, utf8("{\"a\": 1}"));
            assertThat(problems).hasSize(1);
            assertThat(problems.get(0)).contains("ContentId(58)").contains("not allowed to be loaded");
            assertThatThrownBy(() -> JsonValidation.requireJsonConforms(entry, utf8("{\"a\": 1}")))
                    .isInstanceOf(RegistryContentException.class)
                    .hasMessageContaining("not allowed to be loaded");
            assertThat(remote.hitCount()).isZero();
        }
    }

    @Test
    void jsonSchemaWithLocalRefsCompilesAndValidates() {
        String localRef = "{ \"type\": \"object\", \"properties\": {"
                + " \"a\": { \"$ref\": \"#/$defs/positive\" } },"
                + " \"$defs\": { \"positive\": { \"type\": \"integer\", \"minimum\": 1 } } }";
        SchemaEntry entry = jsonEntry(59, localRef);
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": 1}"))).isEmpty();
        assertThat(JsonValidation.validateJson(entry, utf8("{\"a\": -1}"))).isNotEmpty();
    }

    @Test
    void avroArtifactEntryFailsClosedAsContentFailure() {
        // an entry with no jackson2 flavor is a content failure (permanent), never an exception type lie
        SchemaEntry avroOnly = SchemaEntry.of(new ContentId(60), "AVRO",
                Map.of(TreeType.AvroGeneric.INSTANCE, "avro-artifact"), Map.of());
        assertThatThrownBy(() -> JsonValidation.validateJson(avroOnly, utf8("{}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(60)");
    }

    @Test
    void unsupportedEntryFailsAsContentFailure() {
        SchemaEntry unsupported = SchemaEntry.unsupported(new ContentId(46), "PROTOBUF");
        assertThatThrownBy(() -> JsonValidation.validateJson(unsupported, utf8("{}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("PROTOBUF");
    }

    @Test
    void failedFlavorFailsClosedAsContentFailure() {
        // a flavor that failed to compile at fetch time is recorded; its consumers fail closed naming the flavor
        SchemaEntry entry = SchemaEntry.of(new ContentId(65), "JSON", Map.of(),
                Map.of(TreeType.Jackson2.INSTANCE, new RegistryContentException("compile blew up")));
        assertThatThrownBy(() -> JsonValidation.validateJson(entry, utf8("{}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("jackson2");
    }

    @Test
    void requireVariantsJoinProblemsIntoTheContentException() {
        SchemaEntry entry = jsonEntry(61, JSON_OBJECT);
        assertThatThrownBy(() -> JsonValidation.requireJsonConforms(entry, utf8("{\"b\": 1}")))
                .isInstanceOf(RegistryContentException.class)
                .hasMessageContaining("ContentId(61)");
    }

    @Test
    void nullArgumentsAreRejected() {
        SchemaEntry json = jsonEntry(63, JSON_OBJECT);
        assertThatThrownBy(() -> JsonValidation.validateJson(json, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> JsonValidation.validateJson(null, utf8("{}")))
                .isInstanceOf(NullPointerException.class);
    }
}
