/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonSchemaParserTest {

    private static final String JSON_OBJECT = "{ \"type\": \"object\", \"properties\": { \"a\": { \"type\": \"integer\" } }, \"required\": [\"a\"] }";

    private static ByteBuffer utf8(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static PayloadParser<com.fasterxml.jackson.databind.JsonNode> parserFor(int id, String schemaText) {
        Object artifact = new JsonSchemaCompiler().compile(new ContentId(id), schemaText);
        assertThat(artifact).isInstanceOf(PayloadParser.class);
        @SuppressWarnings("unchecked")
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = (PayloadParser<com.fasterxml.jackson.databind.JsonNode>) artifact;
        return parser;
    }

    private static Map<String, ValidationProblem> byLocator(List<ValidationProblem> problems) {
        return problems.stream().collect(Collectors.toMap(ValidationProblem::locator, p -> p, (a, b) -> a));
    }

    // --- exit gate: conforming member ---------------------------------------------------------------

    @Test
    void conformingPayloadYieldsValueCarryingTheParsedTree() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(51, JSON_OBJECT);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"a\": 1}"), ParseOptions.DEFAULT);
        assertThat(result).isInstanceOf(Result.Value.class);
        com.fasterxml.jackson.databind.JsonNode root = ((Result.Value<com.fasterxml.jackson.databind.JsonNode>) result).root();
        assertThat(root.get("a").isInt()).isTrue();
    }

    // --- exit gate: schema-invalid member -------------------------------------------------------------

    @Test
    void schemaInvalidPayloadYieldsProblemsCodedByKeyword() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(52, JSON_OBJECT);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"b\": 1}"), ParseOptions.DEFAULT);
        assertThat(result).isInstanceOf(Result.Problems.class);
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).isNotEmpty();
        ValidationProblem problem = problems.get(0);
        assertThat(problem.code()).isEqualTo("required");
        // RFC 6901: the missing member is reported at the root (empty path)
        assertThat(problem.locator()).isEmpty();
        assertThat(problem.message()).isEqualTo("violates 'required'");
    }

    @Test
    void wrongValueTypeIsCodedByKeywordWithRfc6901Locator() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(53, JSON_OBJECT);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"a\": \"not-an-integer\"}"), ParseOptions.DEFAULT);
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).code()).isEqualTo("type");
        assertThat(problems.get(0).locator()).isEqualTo("/a");
        assertThat(problems.get(0).message()).isEqualTo("violates 'type'");
    }

    @Test
    void problemMessageIsSynthesizedAndCarriesNoPayloadContent() {
        String schema = "{ \"type\": \"object\", \"properties\": { \"s\": { \"pattern\": \"^[a-f]+$\" } } }";
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(54, schema);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"s\": \"ZZZ-SECRET\"}"), ParseOptions.DEFAULT);
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(1);
        ValidationProblem problem = problems.get(0);
        assertThat(problem.code()).isEqualTo("pattern");
        assertThat(problem.message()).isEqualTo("violates 'pattern'");
        assertThat(problem.message()).doesNotContain("ZZZ-SECRET").doesNotContain("^[a-f]+$");
    }

    @Test
    void problemsAreSortedByLocatorThenCode() {
        String schema = "{ \"type\": \"object\", \"properties\": {"
                + " \"b\": { \"type\": \"integer\" }, \"a\": { \"type\": \"integer\" } } }";
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(55, schema);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"b\": \"x\", \"a\": \"y\"}"),
                new ParseOptions(10, Map.of()));
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems.stream().map(ValidationProblem::locator).toList())
                .containsExactly("/a", "/b");
    }

    @Test
    void maxProblemsOneShortCircuitsValidationToFailFast() {
        String schema = "{ \"type\": \"object\", \"properties\": {"
                + " \"a\": { \"type\": \"integer\" }, \"b\": { \"type\": \"integer\" }, \"c\": { \"type\": \"integer\" } } }";
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(56, schema);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"a\":\"x\",\"b\":\"y\",\"c\":\"z\"}"),
                ParseOptions.DEFAULT); // maxProblems == 1
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(1);
    }

    @Test
    void problemsAreTruncatedToMaxProblemsAfterSorting() {
        StringBuilder props = new StringBuilder();
        for (int i = 1; i <= 12; i++) {
            props.append(i > 1 ? ", " : "").append("\"k").append(String.format("%02d", i)).append("\": { \"type\": \"integer\" }");
        }
        String schema = "{ \"type\": \"object\", \"properties\": { " + props + " } }";
        StringBuilder instance = new StringBuilder();
        for (int i = 1; i <= 12; i++) {
            instance.append(i > 1 ? ", " : "").append("\"k").append(String.format("%02d", i)).append("\": \"x\"");
        }
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(57, schema);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{ " + instance + " }"), new ParseOptions(ParseOptions.MAX_PROBLEMS, Map.of()));
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(ParseOptions.MAX_PROBLEMS);
        assertThat(problems.stream().map(ValidationProblem::locator).toList())
                .containsExactly("/k01", "/k02", "/k03", "/k04", "/k05", "/k06", "/k07", "/k08", "/k09", "/k10");
    }

    @Test
    void localRefsCompileAndValidate() {
        String localRef = "{ \"type\": \"object\", \"properties\": {"
                + " \"a\": { \"$ref\": \"#/$defs/positive\" } },"
                + " \"$defs\": { \"positive\": { \"type\": \"integer\", \"minimum\": 1 } } }";
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(59, localRef);
        assertThat(parser.parse(utf8("{\"a\": 1}"), ParseOptions.DEFAULT)).isInstanceOf(Result.Value.class);
        assertThat(parser.parse(utf8("{\"a\": -1}"), ParseOptions.DEFAULT)).isInstanceOf(Result.Problems.class);
    }

    @Test
    void remoteRefAtValidationFailsClosedAsDataAndNeverFetches() {
        try (SacrificialServer remote = SacrificialServer.start()) {
            String remoteRef = "{ \"type\": \"object\", \"properties\": { "
                    + "\"a\": { \"$ref\": \"" + remote.baseUrl() + "/remote.json\" } } }";
            PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(58, remoteRef);
            Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8("{\"a\": 1}"), ParseOptions.DEFAULT);
            assertThat(result).isInstanceOf(Result.Problems.class);
            List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
            assertThat(problems).hasSize(1);
            assertThat(problems.get(0).code()).isEqualTo("schema");
            assertThat(problems.get(0).message()).isEqualTo("schema could not be applied");
            assertThat(remote.hitCount()).isZero();
        }
    }

    // --- exit gate: strict-parse violations --------------------------------------------------------------

    @Test
    void malformedDocumentIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(61, JSON_OBJECT);
        assertParseProblem(parser.parse(utf8("not json {"), ParseOptions.DEFAULT));
    }

    @Test
    void emptyBufferIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(62, JSON_OBJECT);
        assertParseProblem(parser.parse(ByteBuffer.wrap(new byte[0]), ParseOptions.DEFAULT));
    }

    @Test
    void whitespaceOnlyBufferIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(63, JSON_OBJECT);
        assertParseProblem(parser.parse(utf8("   \n  "), ParseOptions.DEFAULT));
    }

    @Test
    void trailingGarbageIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(64, JSON_OBJECT);
        assertParseProblem(parser.parse(utf8("{\"a\": 1} garbage"), ParseOptions.DEFAULT));
    }

    @Test
    void concatenatedDocumentsAreAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(65, JSON_OBJECT);
        assertParseProblem(parser.parse(utf8("{\"a\": 1}{\"a\": 2}"), ParseOptions.DEFAULT));
    }

    @Test
    void duplicateObjectKeysAreAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(66, JSON_OBJECT);
        assertParseProblem(parser.parse(utf8("{\"role\":\"admin\",\"role\":\"user\"}"), ParseOptions.DEFAULT));
    }

    @Test
    void nonUtf8PayloadIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(67, JSON_OBJECT);
        byte[] utf16 = "{\"a\": 1}".getBytes(StandardCharsets.UTF_16LE); // no BOM: ambiguous with UTF-8
        assertParseProblem(parser.parse(ByteBuffer.wrap(utf16), ParseOptions.DEFAULT));
    }

    @Test
    void overDeepNestingIsAStaticParseProblem() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(68, "{ \"type\": \"object\" }");
        String deep = "[".repeat(300) + "]".repeat(300);
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(utf8(deep), ParseOptions.DEFAULT);
        assertParseProblem(result);
    }

    @Test
    void parseProblemsNeverLeakDecoderText() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(69, JSON_OBJECT);
        // UD malformed UTF-8 sequence, deliberately carrying recognizable bytes
        byte[] payload = new byte[]{ '{', '"', 'a', '"', ':', (byte) 0xC3, (byte) 0x28, '}' };
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(ByteBuffer.wrap(payload), ParseOptions.DEFAULT);
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(1);
        assertThat(problems.get(0).message()).isEqualTo("payload is not valid UTF-8");
        assertThat(problems.get(0).message()).doesNotContain("\\u");
    }

    // --- contract ------------------------------------------------------------------------------------

    @Test
    void neverProducesClear() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(70, JSON_OBJECT);
        for (String payload : List.of("{\"a\": 1}", "{\"b\": 1}", "not json {", "")) {
            assertThat(parser.parse(utf8(payload), ParseOptions.DEFAULT))
                    .isNotInstanceOf(Result.Clear.class);
        }
    }

    @Test
    void bufferPositionIsRespected() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(71, JSON_OBJECT);
        byte[] withPadding = ("xx{\"a\": 1}yy").getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(withPadding, 2, 8); // remaining: {"a": 1}
        Result<com.fasterxml.jackson.databind.JsonNode> result = parser.parse(buffer, ParseOptions.DEFAULT);
        assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void nullArgumentsAreRejected() {
        PayloadParser<com.fasterxml.jackson.databind.JsonNode> parser = parserFor(72, JSON_OBJECT);
        assertThatThrownBy(() -> parser.parse(null, ParseOptions.DEFAULT)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> parser.parse(utf8("{}"), null)).isInstanceOf(NullPointerException.class);
    }

    private static void assertParseProblem(Result<com.fasterxml.jackson.databind.JsonNode> result) {
        assertThat(result).isInstanceOf(Result.Problems.class);
        List<ValidationProblem> problems = ((Result.Problems<com.fasterxml.jackson.databind.JsonNode>) result).problems();
        assertThat(problems).hasSize(1);
        ValidationProblem problem = problems.get(0);
        assertThat(problem.code()).isEqualTo("parse");
        assertThat(problem.locator()).isEqualTo("/");
        assertThat(problem.message()).isIn("payload is not valid JSON", "payload is not valid UTF-8");
    }
}
