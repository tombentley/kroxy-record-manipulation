/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonDomainValidationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;

/**
 * Unframed-mode behaviour: the mode is decided by {@code service} presence and nothing else; unframed members are
 * strict JSON, malformed members and framed bytes fail closed, and no registry is consulted. The carried-entry
 * coherence cases (a tree carrying an identity) are exercised here with hand-built members — no registry is
 * started; framed members are exercised in {@code JsonDomainValidationFramedTest}.
 */
class JsonDomainValidationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode text(String token) {
        return MAPPER.getNodeFactory().textNode(token);
    }

    private static JsonNode tokenList(String... tokens) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String token : tokens) {
            array.add(token);
        }
        return array;
    }

    private static JsonDomainValidationConfig.SubCheck check(String kind, String cel, String message) {
        return new JsonDomainValidationConfig.SubCheck(text(kind), cel, message);
    }

    private static JsonDomainValidationConfig.SubCheck check(List<String> kinds, String cel, String message) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String kind : kinds) {
            array.add(kind);
        }
        return new JsonDomainValidationConfig.SubCheck(array, cel, message);
    }

    private static JsonDomainValidationConfig.Validation entry(String path, Long minMatches, JsonDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, null, checks);
    }

    private static JsonDomainValidationConfig.Validation entry(String path, String code, Long minMatches, JsonDomainValidationConfig.SubCheck... checks) {
        return entry(path, code, minMatches, null, checks);
    }

    private static JsonDomainValidationConfig.Validation entry(String path, Long minMatches, Long maxMatches, JsonDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, maxMatches, checks);
    }

    private static JsonDomainValidationConfig.Validation entry(String path, String code, Long minMatches, Long maxMatches,
                                                               JsonDomainValidationConfig.SubCheck... checks) {
        return new JsonDomainValidationConfig.Validation(path, code, minMatches, maxMatches, List.of(checks));
    }

    private static PayloadTransform unframed(JsonDomainValidationConfig.Validation... entries) {
        return new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, List.of(entries)), bareContext());
    }

    private static PayloadInitializationContext bareContext() {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service named '" + instanceName + "' in this test");
            }
        };
    }

    private static Payload present(String json) {
        return Payload.ofBytes(ByteBuffer.wrap(json.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    private static Result<Payload> outcome(PayloadTransform transform, Payload member) throws Exception {
        return transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
    }

    private static Throwable unwrap(Throwable error) {
        Throwable t = error;
        while ((t instanceof CompletionException || t instanceof ExecutionException) && t.getCause() != null) {
            t = t.getCause();
        }
        return t;
    }

    private static Throwable failure(PayloadTransform transform, Payload member) {
        try {
            Result<Payload> result = outcome(transform, member);
            Assertions.fail("expected the transform to fail, but it completed with " + result);
            throw new IllegalStateException();
        }
        catch (Exception e) {
            return unwrap(e);
        }
    }

    private static ValidationException validationFailure(PayloadTransform transform, Payload member) {
        Throwable t = failure(transform, member);
        Assertions.assertThat(t).isInstanceOf(ValidationException.class);
        return (ValidationException) t;
    }

    // -------------------------------------------------------------------------
    // success paths
    // -------------------------------------------------------------------------

    @Test
    void validRecordPassesAndIsReturnedReferenceIdentical() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.address.postcode", 1L, check("string", "value.matches('^[A-Za-z]{1,2}[0-9]')", "postcode is not a GB format")));
        Payload member = present("{\"address\": {\"postcode\": \"SW1A 1AA\"}}");

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void entryWithNoMatchesAndMinMatchesZeroPassesReferenceIdentical() throws Exception {
        PayloadTransform transform = unframed(
                entry("$..missing", 0L, check("string", "value.matches('.*')", "anything")));

        Payload member = present("{\"postcode\": \"SW1A 1AA\"}");
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void tombstonePassesReferenceIdenticalWithoutInspection() throws Exception {
        PayloadTransform transform = unframed(
                entry("$", 1L, check("string", "false", "should never fire — the member is absent")));

        Result<Payload> result = outcome(transform, Payload.Null.INSTANCE);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
    }

    @Test
    void presentButNullIsAnOrdinaryMatchAndCountsTowardMultiplicity() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.postcode", 1L, check("null", "true", "null accepted by config")));

        Result<Payload> result = outcome(transform, present("{\"postcode\": null}"));

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void nonAdmittingNodeClassIsSkippedSilentlyAndStillCountsTowardMultiplicity() throws Exception {
        // an IntNode at $.count: no problem from the string sub-check (fail-open) — the position still counts
        PayloadTransform checkOnly = unframed(
                entry("$.count", 1L, check("string", "value.matches('^[0-9]+$')", "count must be digits")));

        Result<Payload> passing = outcome(checkOnly, present("{\"count\": 42}"));
        Assertions.assertThat(passing).isInstanceOf(Result.Value.class);

        // but maxMatches: 0 counts the non-admitting node and rejects the member
        PayloadTransform absenceAsserted = unframed(
                entry("$.count", null, 0L, 0L, check("string", "true", "count must not match more than zero times")));
        Assertions.assertThat(failure(absenceAsserted, present("{\"count\": 42}")))
                .isInstanceOf(ValidationException.class);
    }

    @Test
    void kindIntOverStringNodeIsSkippedSilently() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.n", 1L, check("int", "value > 0", "n must be positive")));

        Result<Payload> result = outcome(transform, present("{\"n\": \"forty-two\"}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void minMatchesOneWithExactlyOneNonAdmittingPositionPassesWithNothingChecked() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.count", 1L, check("string", "false", "never admitted for an int node")));

        Result<Payload> result = outcome(transform, present("{\"count\": 42}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void minMatchesOneWithAbsentPositionFailsWithLocatorEmpty() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.address.postcode", 1L, check("string", "true", "postcode is required")));

        ValidationException failure = validationFailure(transform, present("{\"address\": {}}"));

        Assertions.assertThat(failure.problems()).singleElement().satisfies(problem -> {
            Assertions.assertThat(problem.code()).isEqualTo("domain-validation");
            Assertions.assertThat(problem.locator()).isEmpty();
            Assertions.assertThat(problem.message()).isEqualTo("postcode is required");
        });
    }

    @Test
    void cardinalityProblemUsesTheEntriesCodeAndTheFirstSubChecksMessage() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.phones[*]", "phones-max", 0L, 2L, check("string", "true", "too many phones")));

        ValidationException failure = validationFailure(transform,
                present("{\"phones\": [\"a\", \"b\", \"c\"]}"));

        Assertions.assertThat(failure.problems()).singleElement().satisfies(problem -> {
            Assertions.assertThat(problem.code()).isEqualTo("phones-max");
            Assertions.assertThat(problem.message()).isEqualTo("too many phones");
            Assertions.assertThat(problem.locator()).isEmpty();
        });
    }

    @Test
    void minMatchesZeroAcceptsAbsence() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.phones[*]", 0L, check("string", "false", "unreachable when absent")));

        Result<Payload> result = outcome(transform, present("{}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void maxMatchesZeroAssertsAbsence() throws Exception {
        PayloadTransform transform = unframed(
                entry("$..fax", null, 0L, 0L, check("string", "true", "fax must never appear")));

        Result<Payload> absent = outcome(transform, present("{\"phones\": [\"a\"]}"));
        Assertions.assertThat(absent).isInstanceOf(Result.Value.class);

        ValidationException presentFax = validationFailure(transform, present("{\"fax\": \"+441632960000\"}"));
        Assertions.assertThat(presentFax.problems()).singleElement().satisfies(problem -> {
            Assertions.assertThat(problem.locator()).isEmpty();
            Assertions.assertThat(problem.code()).isEqualTo("domain-validation");
        });
    }

    @Test
    void deepScanChecksEveryOccurrence() throws Exception {
        PayloadTransform transform = unframed(
                entry("$..postcode", 0L, check("string", "value.matches('^SW')", "postcode must be a SW code")));

        ValidationException failure = validationFailure(transform,
                present("{\"a\": {\"postcode\": \"M1 1AA\"}, \"b\": {\"postcode\": \"E1 6AN\"}}"));

        Assertions.assertThat(failure.problems())
                .extracting(ValidationProblem::locator)
                .containsExactly("/a/postcode", "/b/postcode");
    }

    @Test
    void wildcardChecksEveryElement() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.items[*].sku", 0L, check("string", "value.matches('^[A-Z]+$')", "sku must be upper-case")));

        ValidationException failure = validationFailure(transform,
                present("{\"items\": [{\"sku\": \"ABC\"}, {\"sku\": \"def\"}, {\"sku\": \"GHI\"}]}"));

        Assertions.assertThat(failure.problems())
                .extracting(ValidationProblem::locator)
                .containsExactly("/items/1/sku");
    }

    @Test
    void crossFieldInvariantOverThisPassesAndFails() throws Exception {
        // in the untyped environment `this` is dyn; a bare dyn >= dyn has no CEL overload — convert explicitly
        PayloadTransform transform = unframed(
                entry("$", 1L, check("map", "int(this['end']) >= int(this['start'])", "end must not be before start")));

        Result<Payload> good = outcome(transform, present("{\"start\": 1, \"end\": 5}"));
        Assertions.assertThat(good).isInstanceOf(Result.Value.class);

        ValidationException bad = validationFailure(transform, present("{\"start\": 5, \"end\": 1}"));
        Assertions.assertThat(bad.problems()).singleElement()
                .satisfies(problem -> Assertions.assertThat(problem.locator()).isEmpty());
    }

    @Test
    void hostileValueNeverReachesTheFailureMessage() throws Exception {
        String secret = "hunter2-SECRET-PAYLOAD-BYTES";
        PayloadTransform transform = unframed(
                entry("$.password", 1L, check("string", "value.matches('^[a-z]+$')", "password must be lower-case")));

        ValidationException failure = validationFailure(transform, present("{\"password\": \"" + secret + "\"}"));

        Assertions.assertThat(failure.getMessage())
                .doesNotContain(secret)
                .doesNotContain("SECRET-PAYLOAD-BYTES")
                .contains("password must be lower-case");
        Assertions.assertThat(failure.problems().get(0).message()).isEqualTo("password must be lower-case");
    }

    @Test
    void problemsAreCappedAtTen() throws Exception {
        StringBuilder items = new StringBuilder("{\"items\": [");
        for (int i = 0; i < 15; i++) {
            if (i > 0) {
                items.append(',');
            }
            items.append("\"BAD" + i + "\"");
        }
        items.append("]}");
        PayloadTransform transform = unframed(
                entry("$.items[*]", 0L, check("string", "value.matches('^[a-z]+$')", "item must be lower-case")));

        ValidationException failure = validationFailure(transform, present(items.toString()));

        Assertions.assertThat(failure.problems()).hasSize(10);
    }

    @Test
    void cardinalityProblemIsReportedBeforeCheckFailures() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.items[*]", "count", 0L, 1L, check("string", "value.matches('^[a-z]+$')", "item must be lower-case")),
                entry("$.other", "other", 1L, check("string", "value.matches('^[a-z]+$')", "other must be lower-case")));

        ValidationException failure = validationFailure(transform,
                present("{\"items\": [\"AA\", \"BB\"], \"other\": \"CC\"}"));

        // cardinality problems first (configuration order), then check failures (encounter order);
        // when maxMatches fails, every matched element is still checked
        Assertions.assertThat(failure.problems()).extracting(ValidationProblem::locator)
                .containsExactly("", "/items/0", "/items/1", "/other");
        Assertions.assertThat(failure.problems()).extracting(ValidationProblem::code)
                .containsExactly("count", "count", "count", "other");
    }

    @Test
    void whenMinFailsNoCheckProblemsAreReported() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.missing", 1L, check("string", "false", "never evaluated — nothing matched")));

        ValidationException failure = validationFailure(transform, present("{}"));

        Assertions.assertThat(failure.problems()).singleElement()
                .satisfies(problem -> Assertions.assertThat(problem.message()).isEqualTo("never evaluated — nothing matched"));
    }

    @Test
    void whenMaxFailsEveryElementIsStillChecked() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.items[*]", 0L, 1L, check("string", "value.matches('^[a-z]+$')", "item must be lower-case")));

        ValidationException failure = validationFailure(transform, present("{\"items\": [\"AA\", \"BB\"]}"));

        // one cardinality problem (locator "") + one check failure per matched element
        Assertions.assertThat(failure.problems())
                .extracting(ValidationProblem::locator)
                .containsExactly("", "/items/0", "/items/1");
    }

    @Test
    void intKindAndUintKindAdmitIntegersAndSkipDecimals() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.n", 1L, check("int", "value >= 0", "int must be non-negative")),
                entry("$.n", "uint-entry", 1L, check("uint", "true", "uint accepted")));

        Result<Payload> result = outcome(transform, present("{\"n\": 42}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);

        // a decimal is admitted by neither — skipped silently, still counts toward minMatches
        Result<Payload> decimal = outcome(transform, present("{\"n\": 4.5}"));
        Assertions.assertThat(decimal).isInstanceOf(Result.Value.class);
    }

    @Test
    void bigUintBeyondInt64IsExactInCel() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.n", 1L, check("uint", "value == 9223372036854775808u", "n must be 2^63")));

        Result<Payload> result = outcome(transform, present("{\"n\": 9223372036854775808}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void decimalBeyondDoubleRangeParsesAndChecksExactlyAtTheModelLevel() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.n", 1L, check("double", "value >= 0.0", "n must be non-negative")));

        Result<Payload> result = outcome(transform, present("{\"n\": 1e400}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void minMatchesAndMaxMatchesAreBoundCheckedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", null, 1L, 0L, check("string", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", -1L, check("string", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void minMatchesGreaterThanMaxMatchesIsRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", null, 2L, 1L, check("string", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void overlappingSubCheckKindSetsAreRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L,
                check("string", "true", "m"),
                check(List.of("string", "int"), "true", "m2"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("disjoint");
    }

    @Test
    void twoCatchAllSubChecksAreRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L,
                check("any", "true", "m"),
                check("any", "true", "m2"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void kindOutsideTheClosedSetIsRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("uuid", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("kind");
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("duration", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void missingKindIsRejectedAtStartup() {
        var validation = new JsonDomainValidationConfig.Validation("$.x", null, 0L, null,
                List.of(new JsonDomainValidationConfig.SubCheck(null, "true", "m")));
        Assertions.assertThatThrownBy(() -> new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, List.of(validation)),
                bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("kind");
    }

    @Test
    void emptyChecksListIsRejectedAtStartup() {
        var validation = new JsonDomainValidationConfig.Validation("$.x", null, 0L, null, List.of());
        Assertions.assertThatThrownBy(() -> new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, List.of(validation)),
                bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("checks");
    }

    @Test
    void missingValidationsIsRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, null),
                bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("validations");
    }

    @Test
    void emptyValidationsListIsRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, List.of()),
                bareContext()))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("validations");
    }

    @Test
    void pathThatDoesNotCompileIsRejectedAtStartup() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.[unterminated", 0L, check("string", "true", "m"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("validations[0]");
    }

    @Test
    void celSyntaxErrorFailsAtInitNotAtRecordTime() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("string", "value ==== 'x'", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void celArityErrorFailsAtInitNotAtRecordTime() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("string", "value.matches()", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void celUndefinedFunctionFailsAtInitNotAtRecordTime() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("string", "bogusFunction(value)", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void celMisspelledVariableFailsAtInitNotAtRecordTime() {
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L, check("string", "valu.matches('x')", "m"))))
                .isInstanceOf(PluginConfigurationException.class);
    }

    @Test
    void celRuntimeErrorAtRecordTimeIsAFailingCheckNotAnException() throws Exception {
        // a dynamically-unprovable predicate compiles (dyn) but fails at evaluation — division by zero is
        // not statically decidable, so this compiles and errors per record — mapped to a failing check with
        // the sub-check's static message, never to a thrown exception
        PayloadTransform transform = unframed(
                entry("$.x", 1L, check("int", "value / (value - value) > 0", "x must satisfy the predicate")));

        ValidationException failure = validationFailure(transform, present("{\"x\": 42}"));
        Assertions.assertThat(failure.problems().get(0).message()).isEqualTo("x must satisfy the predicate");
    }

    @Test
    void codeDefaultsToDomainValidation() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.x", 1L, check("string", "false", "m")));

        ValidationException failure = validationFailure(transform, present("{\"x\": \"y\"}"));
        Assertions.assertThat(failure.problems().get(0).code()).isEqualTo("domain-validation");
    }

    @Test
    void singleEntryCompilesAllSubChecksAtInit() {
        // every sub-check's compilation failure is reported in one pass, naming the sub-check index
        Assertions.assertThatThrownBy(() -> unframed(entry("$.x", 0L,
                check("string", "true", "ok"),
                check("int", "value ==== 1", "broken"))))
                .isInstanceOf(PluginConfigurationException.class)
                .hasMessageContaining("1");
    }

    @Test
    void emptyMemberFailsClosed() {
        PayloadTransform transform = unframed(
                entry("$.x", 0L, check("string", "true", "m")));

        Throwable t = failure(transform, Payload.Empty.INSTANCE);
        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void framedBytesInUnframedModeFailAsMalformedJson() {
        byte[] framed = ByteBuffer.allocate(2 + 4 + 2)
                .put((byte) 0x00).putInt(7).put(new byte[]{ '{', '}' }).array();
        Payload member = Payload.ofBytes(ByteBuffer.wrap(framed));
        PayloadTransform transform = unframed(
                entry("$.x", 0L, check("string", "true", "m")));

        Throwable t = failure(transform, member);
        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void malformedJsonFailsClosed() {
        PayloadTransform transform = unframed(
                entry("$.x", 0L, check("string", "true", "m")));

        Throwable t = failure(transform, present("{ not json"));
        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(((SchemaConformanceException) t).problems()).singleElement().satisfies(
                problem -> Assertions.assertThat(problem.code()).isEqualTo("parse"));
    }

    @Test
    void duplicateKeysAreRejectedByTheStrictCodec() {
        PayloadTransform transform = unframed(
                entry("$.a", 0L, check("int", "true", "m")));

        Throwable t = failure(transform, present("{\"a\": 1, \"a\": 2}"));
        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void locationInFailureUsesRfc6901Escaping() throws Exception {
        PayloadTransform transform = unframed(
                entry("$['a/b~c']", 0L, check("string", "false", "m")));

        ValidationException failure = validationFailure(transform, present("{\"a/b~c\": \"x\"}"));
        Assertions.assertThat(failure.problems().get(0).locator()).isEqualTo("/a~1b~0c");
    }

    @Test
    void kindScalarAndKindListBindEquivalently() throws Exception {
        PayloadTransform scalar = unframed(entry("$.n", 1L, check("string", "value.size() > 0", "m")));
        Result<Payload> result = outcome(scalar, present("{\"n\": \"abc\"}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);

        PayloadTransform list = unframed(entry("$.n", 1L, check(List.of("string"), "value.size() > 0", "m")));
        Result<Payload> resultList = outcome(list, present("{\"n\": \"abc\"}"));
        Assertions.assertThat(resultList).isInstanceOf(Result.Value.class);
    }

    @Test
    void kindListAdmitsMultipleMaterialisations() throws Exception {
        PayloadTransform transform = unframed(
                entry("$.n", 1L, check(List.of("int", "string"), "true", "m")));

        Result<Payload> asInt = outcome(transform, present("{\"n\": 42}"));
        Assertions.assertThat(asInt).isInstanceOf(Result.Value.class);
        Result<Payload> asString = outcome(transform, present("{\"n\": \"x\"}"));
        Assertions.assertThat(asString).isInstanceOf(Result.Value.class);
        // a boolean is admitted by neither — skipped silently, but still counts toward minMatches
        Result<Payload> asBool = outcome(transform, present("{\"n\": true}"));
        Assertions.assertThat(asBool).isInstanceOf(Result.Value.class);
    }

    @Test
    void locationEscapesAndIsBounded() throws Exception {
        String longKey = "k".repeat(1000);
        PayloadTransform transform = unframed(
                entry("$['" + longKey + "']", 0L, check("string", "false", "m")));

        ValidationException failure = validationFailure(transform, present("{\"" + longKey + "\": \"x\"}"));
        Assertions.assertThat(failure.problems().get(0).locator()).hasSizeLessThanOrEqualTo(257);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // carried-entry coherence — hand-built identity-carrying trees, no registry
    // ─────────────────────────────────────────────────────────────────────────

    private static JsonNode tree(String json) {
        try {
            return MAPPER.readTree(json);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static SchemaEntry jsonEntry(int schemaId) {
        return SchemaEntry.of(new ContentId(schemaId), "JSON", Map.of(), Map.of());
    }

    private static Payload resolvedTree(JsonNode tree, io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId id,
                                        String rawType, Object resolved) {
        return Payload.Tree.of(new JsonCodec(), tree, null, id, rawType, resolved);
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    void aTreeCarryingANonJsonNodeFailsPermanently() {
        Payload member = Payload.Tree.of((PayloadCodec) new JsonCodec(), new Object());
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("JsonNode");
    }

    @Test
    void aCoherentResolvedMemberIsChecked() throws Exception {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "JSON", jsonEntry(1));

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void aSchemalessTreeMemberWithoutAnyIdentityIsChecked() throws Exception {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = Payload.Tree.of(new JsonCodec(), tree("{\"a\": \"x\"}"));

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void aLowercaseRawTypeWithoutAResolvedSchemaIsChecked() throws Exception {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), null, "json", null);

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void aMemberCarryingAForeignRawTypeWithoutAResolvedSchemaFailsPermanently() {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "AVRO", null);

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
        Assertions.assertThat(t.getMessage()).contains("checks JSON members only");
    }

    @Test
    void anIncoherentSchemaIdAndEntryPairFailsPermanently() {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "JSON", jsonEntry(2));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("incoherent");
    }

    @Test
    void aCarriedRawTypeDisagreeingWithTheEntryFailsPermanently() {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "AVRO", jsonEntry(1));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("incoherent");
    }

    @Test
    void aCarriedEntryOfAForeignRawTypeFailsPermanently() {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "AVRO",
                SchemaEntry.of(new ContentId(1), "AVRO", Map.of(), Map.of()));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
        Assertions.assertThat(t.getMessage()).contains("checks JSON members only");
    }

    @Test
    void aForeignResolvedSchemaFailsPermanently() {
        PayloadTransform transform = unframed(entry("$.a", 1L, check("string", "true", "m")));
        Payload member = resolvedTree(tree("{\"a\": \"x\"}"), new ContentId(1), "JSON", "not-an-entry");

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("SchemaEntry");
    }
}
