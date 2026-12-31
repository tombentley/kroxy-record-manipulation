/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.Error;
import com.networknt.schema.Schema;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadValidatingParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

/**
 * The compiled artifact for registry-served {@code JSON} schemas: one object owning parse and check — the
 * {@link PayloadParser} a {@code SchemaCompiler} produces, consumed by the pipeline as the head of a
 * payload-scope step. Validation <em>is</em> parsing; there is no separate conformance class.
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li><b>Strict parse, shared with the codec.</b> The document must be UTF-8 (one leading BOM tolerated), is
 *       parsed with trailing tokens and duplicate keys rejected and floats materialised as {@link
 *       java.math.BigDecimal}, on the same strict mapper the {@code JsonCodec} uses — the two cannot drift
 *       (see {@code FeatureConfigurations}, including the pinned {@code StreamReadConstraints}). A payload that
 *       does not parse yields {@code Result.Problems} with a single {@code ValidationProblem("parse", "/",
 *       <static description>)} — the message never carries decoder text.</li>
 *   <li><b>Validation.</b> The payload is validated against the compiled {@code Schema}. {@code $schema} selects
 *       the dialect at compile time (absent ⇒ 2020-12; unrecognised ⇒ compilation fails); remote {@code $ref}s
 *       are never fetched — the default loader refuses every external resource, and a schema that cannot be
 *       applied yields {@code ValidationProblem("schema", "/", "schema could not be applied")} rather than
 *       throwing. {@code options.maxProblems() == 1} asks the validator for fail-fast; otherwise problems are
 *       sorted by {@code (locator, code)} and truncated to {@code options.maxProblems()}.</li>
 *   <li><b>Problem shape.</b> {@code code} is the keyword of the failing constraint (e.g. {@code type},
 *       {@code required}, {@code pattern}) — schema vocabulary, never a metrics label. {@code locator} is the
 *       RFC 6901 path from the validator (the root renders as the empty string; property names appear, never
 *       values — the documented residual, bounded and escaped by {@link ValidationProblem}). {@code message} is
 *       synthesized — {@code "violates '<keyword>'"} — never the validator's own message text, which embeds
 *       payload content.</li>
 *   <li><b>Never throws for a bad payload, never {@code Clear}.</b> Any exception or {@code StackOverflowError}
 *       escaping the decoder, the parser or the validator maps to the bounded static problem for that stage
 *       ({@code "parse"} or {@code "schema"}); the bytes never reach an exception.</li>
 *   <li><b>Thread-safety.</b> The compiled schema is effectively immutable; {@code parse} carries no per-call
 *       state and may be called concurrently.</li>
 * </ul>
 *
 * <p>{@code ParseOptions#formatLimits} carries nothing this artifact honours — the JSON flavor declares no
 * format-limit keys.</p>
 */
public final class JsonSchemaParser implements PayloadValidatingParser<JsonNode> {

    private static final ObjectMapper MAPPER = FeatureConfigurations.strictMapper(null, null);

    private final Schema schema;

    /**
     * Creates the artifact for a compiled schema. Called by {@code JsonSchemaCompiler#compile}; not for
     * direct construction (the ctor is package-private).
     * @param schema the compiled schema (never null)
     */
    JsonSchemaParser(Schema schema) {
        this.schema = Objects.requireNonNull(schema, "schema must not be null");
    }

    /**
     * The raw schema document this artifact compiled — the schema text as a {@link JsonNode} tree, for
     * consumers that need to reason over the schema itself rather than validate against it (e.g. the
     * best-effort pinned-type warnings of the JSON domain-validation plugin). The returned node is the
     * compiled schema's own tree; treat it as read-only.
     * @return the schema document (never null)
     */
    public JsonNode schemaDocument() {
        return schema.getSchemaNode();
    }

    @Override
    public Result<JsonNode> parse(ByteBuffer buffer, ParseOptions options) {
        Objects.requireNonNull(buffer, "buffer must not be null");
        Objects.requireNonNull(options, "options must not be null");
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);

        final String document;
        try {
            document = FeatureConfigurations.decodeUtf8(bytes);
        }
        catch (IllegalArgumentException e) {
            return parseFailure("payload is not valid UTF-8");
        }

        final JsonNode tree;
        try {
            tree = MAPPER.readTree(document);
        }
        catch (JacksonException | RuntimeException | StackOverflowError e) {
            // malformed document, trailing tokens, duplicate keys, constraint violations (too deep, too long…)
            return parseFailure("payload is not valid JSON");
        }
        if (tree == null || tree.isMissingNode()) {
            // readTree reports empty or all-whitespace input as a MissingNode rather than throwing
            return parseFailure("payload is not valid JSON");
        }
        return validate(tree, options);
    }

    /**
     * Validates an already-parsed tree against the compiled schema — the same check {@link #parse(ByteBuffer, ParseOptions)}
     * runs after parsing, exposed so a caller that carries the tree (e.g. a payload pipeline that parsed it once
     * at its head) does not pay a second parse. The returned tree is the argument, untouched.
     *
     * @param tree the parsed tree (never null)
     * @param options the parse options (never null; only {@code maxProblems} is consulted)
     * @return the validation outcome; never {@code Result.Clear}
     */
    public Result<JsonNode> validate(JsonNode tree, ParseOptions options) {
        Objects.requireNonNull(tree, "tree must not be null");
        Objects.requireNonNull(options, "options must not be null");
        final JsonNode treeChecked = tree;

        final List<Error> errors;
        try {
            errors = schema.validate(treeChecked, ctx -> ctx.setFailFast(options.maxProblems() == 1));
        }
        catch (RuntimeException | StackOverflowError e) {
            // the schema could not be applied (e.g. a remote $ref the loader refuses). Fail closed, as data —
            // a schema fault, never a payload fault: static message, nothing from the validator relayed.
            return Result.problems(List.of(new ValidationProblem("schema", "/", "schema could not be applied")));
        }

        if (errors.isEmpty()) {
            return Result.value(treeChecked);
        }
        List<ValidationProblem> problems = errors.stream()
                .map(JsonSchemaParser::toProblem)
                .sorted(Comparator.comparing(ValidationProblem::locator).thenComparing(ValidationProblem::code))
                .limit(options.maxProblems())
                .toList();
        return Result.problems(problems);
    }

    private static ValidationProblem toProblem(Error error) {
        String keyword = error.getKeyword();
        if (keyword == null || keyword.isEmpty()) {
            keyword = "schema";
        }
        String locator = error.getInstanceLocation() == null ? "" : error.getInstanceLocation().toString();
        return new ValidationProblem(keyword, locator, "violates '" + keyword + "'");
    }

    private static Result<JsonNode> parseFailure(String message) {
        return Result.problems(List.of(new ValidationProblem("parse", "/", message)));
    }
}
