/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.validation;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.EncoderFactory;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.config.AvroDomainValidationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;

/**
 * Framed-mode behaviour, end to end against an in-process registry: records are produced with the Confluent
 * wire framing, parsed by the strict artifact, walked, converted and checked — and the artefact cache, the
 * exhaustiveness gates and the poison policy are exercised for real.
 */
class AvroDomainValidationFramedTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String INTS_SCHEMA = """
            {"type":"record","name":"Ints","fields":[
              {"name":"a","type":"int"},
              {"name":"b","type":"int"},
              {"name":"total","type":"int"},
              {"name":"color","type":{"type":"enum","name":"Colors","symbols":["RED","GREEN"]}},
              {"name":"pan","type":{"type":"fixed","name":"Pan","size":8}},
              {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}
            ]}""";

    private static final String UNION_SCHEMA = """
            {"type":"record","name":"U","fields":[
              {"name":"opt","type":["null","string"],"default":null}
            ]}""";

    private static final String ATTRS_SCHEMA = """
            {"type":"record","name":"M","fields":[
              {"name":"attrs","type":{"type":"map","values":"string"}}
            ]}""";

    private static final String ITEMS_SCHEMA = """
            {"type":"record","name":"Arr","fields":[
              {"name":"items","type":{"type":"array","items":"int"}}
            ]}""";

    private static final String TIME_SCHEMA = """
            {"type":"record","name":"T","fields":[
              {"name":"when","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"floor","type":{"type":"long","logicalType":"timestamp-millis"}}
            ]}""";

    private static final String STRING_SCHEMA = """
            {"type":"record","name":"Str","fields":[
              {"name":"s","type":"string"}
            ]}""";

    private static final String DUP_SCHEMA = """
            {"type":"record","name":"D","fields":[
              {"name":"m","type":{"type":"map","values":"string"}}
            ]}""";

    private static final String NOPE_SCHEMA = """
            {"type":"record","name":"N","fields":[
              {"name":"nope","type":"string"}
            ]}""";

    private static final String CAP_SCHEMA = elevenIntFields();

    private static String elevenIntFields() {
        StringBuilder fields = new StringBuilder();
        for (int i = 0; i <= 10; i++) {
            if (i > 0) {
                fields.append(',');
            }
            fields.append("{\"name\":\"n").append(i).append("\",\"type\":\"int\"}");
        }
        return "{\"type\":\"record\",\"name\":\"Cap\",\"fields\":[" + fields + "]}";
    }

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of(new AvroSchemaCompiler())));
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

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

    private static AvroDomainValidationConfig.SubCheck check(String kind, String cel, String message) {
        return new AvroDomainValidationConfig.SubCheck(text(kind), cel, message);
    }

    private static AvroDomainValidationConfig.SubCheck check(List<String> kinds, String cel, String message) {
        var array = MAPPER.getNodeFactory().arrayNode();
        for (String kind : kinds) {
            array.add(kind);
        }
        return new AvroDomainValidationConfig.SubCheck(array, cel, message);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, Long minMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, null, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, String code, Long minMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, code, minMatches, null, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, Long minMatches, Long maxMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return entry(path, null, minMatches, maxMatches, checks);
    }

    private static AvroDomainValidationConfig.Validation entry(String path, String code, Long minMatches, Long maxMatches,
                                                               AvroDomainValidationConfig.SubCheck... checks) {
        return new AvroDomainValidationConfig.Validation(path, code, minMatches, maxMatches, List.of(checks));
    }

    private PayloadTransform framed(AvroDomainValidationConfig.Validation... entries) {
        return framed(null, entries);
    }

    private PayloadTransform framed(String treeType, AvroDomainValidationConfig.Validation... entries) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "' in this test");
                }
                return serviceClass.cast(client);
            }
        };
        return new AvroDomainValidation().configure(
                new AvroDomainValidationConfig(treeType, List.of(entries)), context);
    }

    private static Schema parse(String schema) {
        return new Schema.Parser().parse(schema);
    }

    private static GenericRecord recordOf(String schema, Object... kv) {
        Schema parsed = parse(schema);
        GenericRecord record = new GenericData.Record(parsed);
        for (int i = 0; i < kv.length; i += 2) {
            record.put((String) kv[i], kv[i + 1]);
        }
        return record;
    }

    private static byte[] encode(String schema, GenericRecord record) {
        try {
            Schema parsed = parse(schema);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(parsed);
            org.apache.avro.io.BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The entry the resolving step would have fetched and compiled, fetched from the in-process registry. */
    private io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry carriedEntry(int schemaId) {
        try {
            return client.schemaForIdAsync(schemaId).toCompletableFuture().join();
        }
        catch (java.util.concurrent.CompletionException e) {
            throw new IllegalStateException("the fixture registry could not serve schema id " + schemaId, e);
        }
    }

    /** Builds a payload in the shape the read step produces, decoding the fixture bytes with the schema. */
    private Payload resolvedBytes(int schemaId, String schema, byte[] payload) {
        Schema parsed = new Schema.Parser().parse(schema);
        try {
            Object datum = new org.apache.avro.generic.GenericDatumReader<>(parsed)
                    .read(null, org.apache.avro.io.DecoderFactory.get().binaryDecoder(payload, null));
            return Payload.Tree.of(
                    new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ConfluentAvroGenericCodec(
                            schemaId, parsed),
                    datum, ByteBuffer.wrap(frame(schemaId, payload)),
                    new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "AVRO",
                    carriedEntry(schemaId));
        }
        catch (java.io.IOException | RuntimeException e) {
            throw new IllegalStateException("the fixture bytes do not decode for the schema", e);
        }
    }

    private static byte[] frame(int schemaId, byte[] payload) {
        byte[] framed = new byte[5 + payload.length];
        framed[0] = 0x00;
        ByteBuffer.wrap(framed).putInt(1, schemaId);
        System.arraycopy(payload, 0, framed, 5, payload.length);
        return framed;
    }

    /** Builds a payload in the shape the resolving head and the read step produce: tree-backed, tagged (ShellCodec, id), carrying the identity triple. */
    private Payload resolvedRecord(int schemaId, String schema, GenericRecord record) {
        Schema parsed = new Schema.Parser().parse(schema);
        return Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.ConfluentAvroGenericCodec(
                        schemaId, parsed),
                record, ByteBuffer.wrap(frame(schemaId, encode(schema, record))),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "AVRO",
                carriedEntry(schemaId));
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

    @Test
    void validFramedRecordPassesAndIsReturnedReferenceIdentical() throws Exception {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "value >= 0", "a must be non-negative")));
        GenericRecord record = fullIntsRecord(7, 3, 10);

        Payload member = resolvedRecord(1, INTS_SCHEMA, record);
        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
        // the registry is consulted once per (id, flavor) cache fill, not per record
        Assertions.assertThat(registry.requestCount()).isEqualTo(1);
        // a second record under the same id does not fetch again
        outcome(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(8, 4, 12)));
        Assertions.assertThat(registry.requestCount()).isEqualTo(1);
    }

    private static GenericRecord fullIntsRecord(int a, int b, int total) {
        Schema schema = parse(INTS_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("a", a);
        record.put("b", b);
        record.put("total", total);
        record.put("color", new org.apache.avro.generic.GenericData.EnumSymbol(schema.getField("color").schema(), "RED"));
        byte[] pan = { 1, 2, 3, 4, 5, 6, 7, 8 };
        record.put("pan", new org.apache.avro.generic.GenericData.Fixed(schema.getField("pan").schema(), pan));
        record.put("price", ByteBuffer.wrap(BigDecimal.valueOf(1000, 2).unscaledValue().toByteArray()));
        return record;
    }

    @Test
    void domainViolationFailsAsValidationExceptionWithLocatorAndStaticMessage() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", "a-must-be-large", 1L, check("int", "value >= 100", "a must be at least 100")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(5, 3, 8)));

        Assertions.assertThat(t).isInstanceOf(ValidationException.class);
        Assertions.assertThat(t).isNotInstanceOf(SchemaConformanceException.class);
        ValidationProblem problem = ((ValidationException) t).problems().get(0);
        Assertions.assertThat(problem.code()).isEqualTo("a-must-be-large");
        Assertions.assertThat(problem.locator()).isEqualTo("/a");
        // hostile payload values cannot leak into the message — it is the sub-check's static message, verbatim
        Assertions.assertThat(problem.message()).isEqualTo("a must be at least 100");
    }

    @Test
    void zeroCandidatePoisonsTheArtifactPermanentlyAndADifferentArtifactIsUnaffected() {
        registry.register(1, INTS_SCHEMA, "AVRO"); // no 'nope' position
        registry.register(2, NOPE_SCHEMA, "AVRO"); // has 'nope'
        PayloadTransform transform = framed(
                entry("$.nope", 1L, check("string", "true", "nope must exist")));

        Throwable first = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(5, 3, 8)));
        Assertions.assertThat(first).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(first.getMessage()).contains("$.nope");

        Throwable second = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(6, 4, 10)));
        // the poison is cached: every later record under this artifact fails identically
        Assertions.assertThat(second.getMessage()).isEqualTo(first.getMessage());

        // a different artifact — the same config against a schema that has the position — is unaffected
        GenericRecord withNope = recordOf(NOPE_SCHEMA, "nope", new org.apache.avro.util.Utf8("x"));
        try {
            outcome(transform, resolvedRecord(2, NOPE_SCHEMA, withNope));
        }
        catch (Exception e) {
            Assertions.fail("expected the second artifact to pass, but it failed", unwrap(e));
        }
    }

    @Test
    void uncoveredCandidateFailsArtifactBuildNamingTheCandidate() {
        registry.register(1, UNION_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.opt", 1L, check("string", "true", "opt must be a string")));

        Throwable t = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", null)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("NULL");
        Assertions.assertThat(t.getMessage()).contains("admitted by no sub-check");
    }

    @Test
    void enumPositionRequiresAnAdmittingSubCheck() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        // the only materialisation of an enum is its symbol string — a double-only entry cannot admit it
        PayloadTransform transform = framed(
                entry("$.color", 1L, check("double", "true", "color must be a double")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(5, 3, 8)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("STRING");
    }

    @Test
    void unreachableSubCheckIsReportedAtArtifactBuildNamingTheSubCheck() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.color", 1L, check("int", "true", "color must be an int")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(5, 3, 8)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("admitted by no candidate");
    }

    @Test
    void uncoveredCandidateAndUnreachableSubCheckAreReportedInTheSamePass() {
        registry.register(1, UNION_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.opt", 1L, check("int", "true", "opt must be an int")));

        Throwable t = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", null)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage())
                .contains("NULL")
                .contains("STRING")
                .contains("admitted by no candidate");
    }

    @Test
    void unreachableNullSubCheckAgainstABareIntFailsArtifactBuildNamingTheSubCheck() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("null", "true", "a must not be null")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(5, 3, 8)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage())
                .contains("null")
                .contains("admitted by no candidate");
    }

    @Test
    void kindAnyIsAcceptedAndLogsAWarningPerArtifactBuild() {
        registry.register(1, UNION_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.opt", 1L, check("any", "true", "anything goes")));

        // the first record passes (check: true) — the warning fires at artifact build, whatever the outcome
        List<String> logs = capturedWarnings(() -> outcome(transform,
                resolvedRecord(1, UNION_SCHEMA, recordOf(UNION_SCHEMA, "opt", null))));

        Assertions.assertThat(logs).anyMatch(line -> line.contains("kind: any"));
        // ... and it is logged once per artifact build, not per record
        List<String> logsSecond = capturedWarnings(() -> outcome(transform,
                resolvedRecord(1, UNION_SCHEMA, recordOf(UNION_SCHEMA, "opt", null))));
        Assertions.assertThat(logsSecond).noneMatch(line -> line.contains("kind: any"));
    }

    @Test
    void specificSubCheckWinsOverTheCatchAllAndTheCatchAllTakesTheRest() {
        registry.register(1, UNION_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.opt", 1L,
                        check("string", "false", "string-specific"),
                        check("any", "false", "catch-all")));

        Throwable stringBranch = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", new org.apache.avro.util.Utf8("x"))));
        Assertions.assertThat(((ValidationException) stringBranch).problems().get(0).message())
                .isEqualTo("string-specific");

        Throwable nullBranch = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", null)));
        Assertions.assertThat(((ValidationException) nullBranch).problems().get(0).message())
                .isEqualTo("catch-all");
    }

    @Test
    void unionBranchesAreCheckedIndependently() {
        registry.register(1, UNION_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.opt", 1L,
                        check("string", "value == 'yes'", "opt must be yes"),
                        check("null", "false", "opt must not be null")));

        // conforming string branch
        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", new org.apache.avro.util.Utf8("yes")))))
                .doesNotThrowAnyException();
        // violating string branch
        Throwable stringBranch = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", new org.apache.avro.util.Utf8("no"))));
        Assertions.assertThat(((ValidationException) stringBranch).problems().get(0).message())
                .isEqualTo("opt must be yes");
        Assertions.assertThat(((ValidationException) stringBranch).problems().get(0).locator()).isEqualTo("/opt");
        // null branch: the explicit null sub-check fails it
        Throwable nullBranch = failure(transform, resolvedRecord(1, UNION_SCHEMA,
                recordOf(UNION_SCHEMA, "opt", null)));
        Assertions.assertThat(((ValidationException) nullBranch).problems().get(0).message())
                .isEqualTo("opt must not be null");
    }

    @Test
    void minMatchesOneRejectsAnAbsentRequiredMapKey() {
        registry.register(1, ATTRS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.attrs.needed", "needed-key", 1L, check("string", "true", "the needed key must be present")));

        GenericRecord absent = recordOf(ATTRS_SCHEMA, "attrs", Map.of());
        Throwable t = failure(transform, resolvedRecord(1, ATTRS_SCHEMA, absent));
        Assertions.assertThat(t).isInstanceOf(ValidationException.class);
        ValidationProblem problem = ((ValidationException) t).problems().get(0);
        Assertions.assertThat(problem.code()).isEqualTo("needed-key");
        Assertions.assertThat(problem.locator()).isEmpty(); // the document as a whole — there is no position
        Assertions.assertThat(problem.message()).isEqualTo("the needed key must be present");

        GenericRecord present = recordOf(ATTRS_SCHEMA, "attrs", Map.of("needed", "x"));
        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, ATTRS_SCHEMA, present)))
                .doesNotThrowAnyException();
    }

    @Test
    void maxMatchesZeroAssertsAbsence() {
        registry.register(1, ATTRS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.attrs.banned", 0L, 0L, check("string", "false", "banned key must not be present")));

        GenericRecord absent = recordOf(ATTRS_SCHEMA, "attrs", Map.of());
        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, ATTRS_SCHEMA, absent)))
                .doesNotThrowAnyException();

        GenericRecord present = recordOf(ATTRS_SCHEMA, "attrs", Map.of("banned", "x"));
        Throwable t = failure(transform, resolvedRecord(1, ATTRS_SCHEMA, present));
        Assertions.assertThat(((ValidationException) t).problems().get(0).locator()).isEmpty();
    }

    @Test
    void maxMatchesStillChecksEveryElementAfterAMaximumFailure() {
        registry.register(1, ITEMS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.items[*]", "too-many", 0L, 1L, check("int", "value < 100", "must be under 100")));

        GenericRecord record = recordOf(ITEMS_SCHEMA, "items", List.of(100, 200));
        Throwable t = failure(transform, resolvedRecord(1, ITEMS_SCHEMA, record));

        List<ValidationProblem> problems = ((ValidationException) t).problems();
        // one cardinality failure first (locator ""), then both matched elements are checked
        Assertions.assertThat(problems).extracting(ValidationProblem::locator)
                .containsExactly("", "/items/0", "/items/1");
        Assertions.assertThat(problems.get(0).code()).isEqualTo("too-many");
    }

    @Test
    void crossFieldInvariantEvaluatesOverTheDocument() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.total", "splits-sum", 1L,
                        check("int", "this['a'] + this['b'] == this['total']", "splits must sum to the total")));

        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(2, 3, 5))))
                .doesNotThrowAnyException();

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(2, 3, 6)));
        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("splits must sum to the total");
    }

    @Test
    void enumPositionChecksSymbols() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.color", "red-only", 1L, check("string", "value == 'RED'", "only RED is allowed")));

        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(1, 1, 2))))
                .doesNotThrowAnyException();

        Schema schema = parse(INTS_SCHEMA);
        GenericRecord record = fullIntsRecord(1, 1, 2);
        record.put("color", new org.apache.avro.generic.GenericData.EnumSymbol(schema.getField("color").schema(), "GREEN"));
        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, record));
        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("only RED is allowed");
    }

    @Test
    void decimalPositionWithScaleTwoChecksBounds() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.price", 1L, check("double", "value >= 0.0 && value <= 100.0", "price out of range")));

        GenericRecord cheap = fullIntsRecord(1, 1, 2);
        cheap.put("price", ByteBuffer.wrap(BigDecimal.valueOf(1999, 2).unscaledValue().toByteArray()));
        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, INTS_SCHEMA, cheap)))
                .doesNotThrowAnyException();

        GenericRecord pricey = fullIntsRecord(1, 1, 2);
        pricey.put("price", ByteBuffer.wrap(BigDecimal.valueOf(15000, 2).unscaledValue().toByteArray()));
        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, pricey));
        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("price out of range");
    }

    @Test
    void timestampPositionsRoundTripAndCompare() throws Exception {
        registry.register(1, TIME_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.when", "floor", 1L, check("timestamp", "this['floor'] <= value", "when must not precede its floor")));

        GenericRecord conforming = recordOf(TIME_SCHEMA, "when", 1735689600000L, "floor", 1700000000000L);
        outcome(transform, resolvedRecord(1, TIME_SCHEMA, conforming));

        GenericRecord violating = recordOf(TIME_SCHEMA, "when", 1600000000000L, "floor", 1700000000000L);
        Throwable t = failure(transform, resolvedRecord(1, TIME_SCHEMA, violating));
        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("when must not precede its floor");
    }

    @Test
    void fixedPositionChecksByteSize() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.pan", 1L, check("bytes", "size(value) == 8", "pan must be 8 bytes")));

        Assertions.assertThatCode(() -> outcome(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(1, 1, 2))))
                .doesNotThrowAnyException();

        PayloadTransform impossible = framed(
                entry("$.pan", 1L, check("bytes", "size(value) == 7", "pan must be 7 bytes")));
        Throwable t = failure(impossible, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(1, 1, 2)));
        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("pan must be 7 bytes");
    }

    @Test
    void invalidUtf8InAStringPositionFailsPermanentlyWithLocatorAndTypeNeverBytes() {
        registry.register(1, STRING_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.s", 1L, check("string", "true", "s must be a string")));

        // hand-encoded: field s is a string carrying the bytes 61 C0 28 — 'a', overlong leading byte, stray continuation
        byte[] payload = { 0x06, 0x61, (byte) 0xC0, 0x28 };

        Throwable t = failure(transform, resolvedBytes(1, STRING_SCHEMA, payload));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t).isNotInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(t).isNotInstanceOf(ValidationException.class);
        Assertions.assertThat(t.getMessage()).contains("/s").contains("string");
        Assertions.assertThat(t.getMessage()).doesNotContain("�");
    }

    @Test
    void duplicateMapKeysOnTheWireAreLastWins() throws Exception {
        registry.register(1, DUP_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.m.k", 1L, check("string", "value == 'v2'", "the last duplicate key wins")));

        // map {k: v1, k: v2} with both keys on the wire — the reader keeps the last
        byte[] payload = {
                0x04, // map block count 2
                0x02, 0x6B, 0x04, 0x76, 0x31, // k -> v1
                0x02, 0x6B, 0x04, 0x76, 0x32, // k -> v2
                0x00 // block end
        };

        outcome(transform, resolvedBytes(1, DUP_SCHEMA, payload));
    }

    @Test
    void aForeignPayloadThatDoesNotParseFailsAsNonConformance() {
        // a tree-backed payload with a registry id that is not one of ours — forces the fallback
        // artifact parse, which fails closed on the bytes
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "true", "m")));

        Payload member = Payload.Tree.of(new GarbageAvroCodec(), new Object(),
                ByteBuffer.wrap(new byte[]{ 0x06, 0x7F }),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(1), "AVRO", carriedEntry(1));

        Throwable t = failure(transform, member);

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    /** A tree-backed codec that is not ours: forged tag, garbage bytes, and not a {@code FramedCodec}. */
    private static final class GarbageAvroCodec
            implements io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec<Object> {

        private final io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag tag = new io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag(
                GarbageAvroCodec.class, 1L);

        @Override
        public io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag tag() {
            return tag;
        }

        @Override
        public Object read(ByteBuffer bytes) {
            throw new IllegalArgumentException("never read in these tests");
        }

        @Override
        public ByteBuffer write(Object tree) {
            return ByteBuffer.wrap(new byte[]{ 0x06, 0x7F });
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
        }
    }

    @Test
    void anEntryWhoseAvroFlavorIsPoisonedAtFetchTimeFailsPermanently() {
        // the registry serves the id, the document parses as JSON, but the AVRO flavor cannot compile —
        // the failure is recorded on the entry's flavor and rides the payload; the first member surfaces it
        registry.register(6, "{\"type\":\"bogus\"}", "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "true", "m")));

        Throwable t = failure(transform, resolvedRecord(6, INTS_SCHEMA, fullIntsRecord(1, 2, 3)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void framedMemberFailsClosedWhenTheRegistryServesTheWrongRawType() {
        registry.register(1, INTS_SCHEMA, "JSON"); // the registry says this id is JSON
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "true", "m")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(1, 2, 3)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("AVRO");
    }

    @Test
    void emptyMemberFailsClosed() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "true", "m")));

        Throwable t = failure(transform, Payload.ofBytes(ByteBuffer.wrap(new byte[0])));

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void nullMemberPassesReferenceIdenticalWithoutInspection() throws Exception {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.a", 1L, check("int", "false", "never reached")));

        Result<Payload> result = outcome(transform, Payload.Null.INSTANCE);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(Payload.Null.INSTANCE);
        // no registry interaction for an absent member
        Assertions.assertThat(registry.requestCount()).isZero();
    }

    @Test
    void matchCountingIsCappedAtTenProblems() {
        registry.register(1, CAP_SCHEMA, "AVRO");
        PayloadTransform transform = framed(
                entry("$.*", 0L, check("int", "value < 1000", "must be small")));

        GenericRecord record = new GenericData.Record(parse(CAP_SCHEMA));
        for (int i = 0; i <= 10; i++) {
            record.put("n" + i, 5000);
        }
        Throwable t = failure(transform, resolvedRecord(1, CAP_SCHEMA, record));

        Assertions.assertThat(((ValidationException) t).problems()).hasSize(10);
    }

    @Test
    void unsupportedTreeTypePinFailsTheFirstMemberNamingThePin() {
        registry.register(1, INTS_SCHEMA, "AVRO");
        PayloadTransform transform = framed("avro-weird",
                entry("$.a", 1L, check("int", "true", "m")));

        Throwable t = failure(transform, resolvedRecord(1, INTS_SCHEMA, fullIntsRecord(1, 2, 3)));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
        Assertions.assertThat(t.getMessage()).contains("avro-weird");
    }

    // -----------------------------------------------------------------------------
    // log capture
    // -----------------------------------------------------------------------------

    private static List<String> capturedWarnings(ThrowingRunnable action) {
        return capturedLogs(org.apache.logging.log4j.Level.WARN, AvroDomainValidation.class, () -> {
            try {
                action.run();
            }
            catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    /** A runnable that may throw — test helpers that call the async transform. */
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static List<String> capturedLogs(org.apache.logging.log4j.Level level, Class<?> loggerFor,
                                             Runnable action) {
        org.apache.logging.log4j.core.Logger logger = (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
                .getLogger(loggerFor);
        TestAppender appender = new TestAppender();
        appender.start();
        logger.addAppender(appender);
        org.apache.logging.log4j.Level previousLevel = logger.getLevel();
        logger.setLevel(level);
        try {
            action.run();
        }
        finally {
            logger.setLevel(previousLevel != null ? previousLevel : org.apache.logging.log4j.Level.ERROR);
            logger.removeAppender(appender);
            appender.stop();
        }
        return appender.messages();
    }

    /** A tiny in-test appender capturing formatted messages. */
    private static final class TestAppender extends org.apache.logging.log4j.core.appender.AbstractAppender {
        private final List<String> messages = new java.util.concurrent.CopyOnWriteArrayList<>();

        private TestAppender() {
            super("test", null, null);
        }

        @Override
        public void append(org.apache.logging.log4j.core.LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }

        List<String> messages() {
            return List.copyOf(messages);
        }
    }
}
