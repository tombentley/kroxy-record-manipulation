/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.validation;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonDomainValidationConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;

/**
 * Framed-mode behaviour: the member is Confluent-framed JSON; the registry is consulted for the schema (used
 * only for the best-effort warning), the payload is parsed with the strict codec, and no conformance is
 * re-checked — conformance is the previous step's job.
 */
class JsonDomainValidationFramedTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String ORDER_SCHEMA = """
            {"type":"object",
             "properties":{"address":{"type":"object",
                                     "properties":{"postcode":{"type":"string"}},
                                     "required":["postcode"]}},
             "required":["address"]}""";

    private static final String OPEN_SCHEMA = "{\"type\":\"object\",\"additionalProperties\":true}";

    private static final String INT_SCHEMA = "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"integer\"}},\"additionalProperties\":true}";

    private static final String NUMBER_SCHEMA = "{\"type\":\"object\",\"properties\":{\"n\":{\"type\":\"number\"}},\"additionalProperties\":true}";

    private MockRegistry registry;
    private SchemaRegistryClient client;

    @BeforeEach
    void setUp() {
        registry = MockRegistry.start();
        client = new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30),
                SchemaCompilers.of(List.of(new JsonSchemaCompiler())));
    }

    @AfterEach
    void tearDown() {
        client.close();
        registry.close();
    }

    private static JsonNode text(String token) {
        return MAPPER.getNodeFactory().textNode(token);
    }

    private static JsonDomainValidationConfig.SubCheck check(String kind, String cel, String message) {
        return new JsonDomainValidationConfig.SubCheck(text(kind), cel, message);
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

    private PayloadTransform framed(JsonDomainValidationConfig.Validation... entries) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("no service is named in this suite anymore");
            }
        };
        return new JsonDomainValidation().configure(
                new JsonDomainValidationConfig(null, null, List.of(entries)), context);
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

    /** Builds a payload in the shape the resolving head and the read step produce: tree-backed, tagged (ShellCodec, id). */
    private Payload resolvedMember(int schemaId, String json) {
        byte[] payload = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] framed = new byte[5 + payload.length];
        framed[0] = 0x00;
        ByteBuffer.wrap(framed).putInt(1, schemaId);
        System.arraycopy(payload, 0, framed, 5, payload.length);
        final JsonNode tree;
        try {
            tree = MAPPER.readTree(json);
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ConfluentJsonCodec(schemaId),
                tree, ByteBuffer.wrap(framed),
                new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(schemaId), "JSON",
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
    void validFramedMemberPassesAndIsReturnedReferenceIdentical() throws Exception {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "value.matches('^SW')", "postcode must be SW")));
        Payload member = resolvedMember(1, "{\"address\": {\"postcode\": \"SW1A 1AA\"}}");

        Result<Payload> result = outcome(transform, member);

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
        Assertions.assertThat(((Result.Value<Payload>) result).root()).isSameAs(member);
    }

    @Test
    void framedDomainViolationFailsAsValidationExceptionNotConformance() throws Exception {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "value.matches('^SW')", "postcode must be SW")));

        Throwable t = failure(transform, resolvedMember(1, "{\"address\": {\"postcode\": \"E1 6AN\"}}"));

        Assertions.assertThat(t).isInstanceOf(ValidationException.class);
        Assertions.assertThat(t).isNotInstanceOf(SchemaConformanceException.class);
        Assertions.assertThat(((ValidationException) t).problems()).singleElement().satisfies(problem -> {
            Assertions.assertThat(problem.locator()).isEqualTo("/address/postcode");
            Assertions.assertThat(problem.message()).isEqualTo("postcode must be SW");
        });
    }

    @Test
    void unframedBytesAreCheckedAsStrictJson() throws Exception {
        // an unframed member is in scope for this plugin — parsed here, once (the schemaless use case)
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "value.matches('^SW')", "postcode must be SW")));

        Result<Payload> result = outcome(transform, Payload.ofBytes(ByteBuffer.wrap(
                "{\"address\": {\"postcode\": \"SW1A 1AA\"}}".getBytes(java.nio.charset.StandardCharsets.UTF_8))));

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void unframedBytesBreakingARuleFailAsValidationException() {
        // a rule that fires on unframed bytes fails the member exactly as on a resolved tree — type distinguishes it
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "value.matches('^SW')", "postcode must be SW")));

        Throwable t = failure(transform, Payload.ofBytes(ByteBuffer.wrap(
                "{\"address\": {\"postcode\": \"E1 6AN\"}}".getBytes(java.nio.charset.StandardCharsets.UTF_8))));

        Assertions.assertThat(t).isInstanceOf(ValidationException.class);
    }

    @Test
    void unframedBytesThatAreNotJsonFailAsNonConformance() {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "true", "m")));

        Throwable t = failure(transform, Payload.ofBytes(ByteBuffer.wrap(
                "this is not JSON".getBytes(java.nio.charset.StandardCharsets.UTF_8))));

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void anEntryWhoseJsonFlavorIsPoisonedAtFetchTimeStillValidatesTheMemberHere() throws Exception {
        // the checks are untyped (node-class dispatch) and the tree rides the member — a poisoned JSON
        // artifact cannot be consulted anyway. Conformance is SchemaValidation's job; this step passes.
        registry.registerRaw(6, 200, "{\"schemaType\":\"JSON\",\"schema\":\"{\\\"type\\\":\\\"bogus\\\"}\"}");
        PayloadTransform transform = framed(
                entry("$.x", 0L, check("string", "true", "m")));

        Result<Payload> result = outcome(transform, resolvedMember(6, "{\"x\": \"y\"}"));

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void emptyMemberInFramedModeFailsAsConformance() {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.x", 0L, check("string", "true", "m")));

        Throwable t = failure(transform, Payload.Empty.INSTANCE);

        Assertions.assertThat(t).isInstanceOf(SchemaConformanceException.class);
    }

    @Test
    void avroTypedSchemaFailsPermanentlyAtRecordTime() {
        registry.register(7, "{\"type\":\"record\",\"name\":\"r\",\"fields\":[]}", "AVRO");
        PayloadTransform transform = framed(
                entry("$.x", 0L, check("string", "true", "m")));

        Throwable t = failure(transform, resolvedMember(7, "{\"x\": \"y\"}"));

        Assertions.assertThat(t).isInstanceOf(PermanentTransformException.class);
    }

    @Test
    void nonConformingPayloadIsNotReCheckedByThisPlugin() throws Exception {
        // the payload {"address": {"postcode": 123}} breaks the schema (postcode must be a string) but is
        // well-formed JSON; SchemaValidation is the step that rejects it — this plugin runs the
        // domain checks only. With no domain rule on the string kind firing, the member passes.
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 1L, check("string", "true", "m")));

        Result<Payload> result = outcome(transform,
                resolvedMember(1, "{\"address\": {\"postcode\": 123}}"));

        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void pinnedStringPositionWithIntOnlyEntryLogsWarningAndDoesNotPoison() throws Exception {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", "gb-postcode", 1L, check("int", "true", "int only")));

        List<String> logs = capturedWarnings(() -> {
            try {
                outcome(transform, resolvedMember(1, "{\"address\": {\"postcode\": \"SW1A 1AA\"}}"));
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        // the int-only sub-check is unreachable for a string-pinned position — a warning, never an error
        Assertions.assertThat(logs).anyMatch(line -> line.contains("gb-postcode")
                && line.contains("$.address.postcode")
                && line.contains("sub-check at index 0"));
        Assertions.assertThat(logs).anyMatch(line -> line.contains("STRING"));

        // and the artifact is not poisoned: the record passes (the string node skips the int filter)
        Result<Payload> result = outcome(transform, resolvedMember(1, "{\"address\": {\"postcode\": \"SW1A 1AA\"}}"));
        Assertions.assertThat(result).isInstanceOf(Result.Value.class);
    }

    @Test
    void openSchemaWithAdditionalPropertiesLogsNoWarning() throws Exception {
        registry.register(2, OPEN_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.whatever", 0L, check("int", "true", "m")));

        List<String> logs = capturedWarnings(() -> {
            try {
                outcome(transform, resolvedMember(2, "{\"whatever\": \"a string value\"}"));
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Assertions.assertThat(logs).noneMatch(line -> line.contains("framed schema"));
    }

    @Test
    void integerPinnedPositionWithIntEntryLogsNoWarning() throws Exception {
        registry.register(3, INT_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.n", 1L, check("int", "true", "m")));

        List<String> logs = capturedWarnings(() -> {
            try {
                outcome(transform, resolvedMember(3, "{\"n\": 42}"));
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Assertions.assertThat(logs).noneMatch(line -> line.contains("framed schema"));
    }

    @Test
    void integerEntryWithNumberPinnedPositionLogsDecimalUncoveredWarning() throws Exception {
        registry.register(4, NUMBER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.n", 0L, check("int", "true", "int only")));

        List<String> logs = capturedWarnings(() -> {
            try {
                outcome(transform, resolvedMember(4, "{\"n\": 4.5}"));
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Assertions.assertThat(logs).anyMatch(line -> line.contains("DECIMAL"));
    }

    @Test
    void catchAllSubCheckSuppressesTheUncoveredWarningButNotReachability() throws Exception {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 0L,
                        check("int", "true", "int only"),
                        check("any", "true", "catch-all")));

        List<String> logs = capturedWarnings(() -> {
            try {
                outcome(transform, resolvedMember(1, "{\"address\": {\"postcode\": \"SW1A 1AA\"}}"));
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        // no uncovered branch (the catch-all admits everything); the int sub-check is still unreachable
        Assertions.assertThat(logs).noneMatch(line -> line.contains("no sub-check of the entry"));
        Assertions.assertThat(logs).anyMatch(line -> line.contains("sub-check at index 0")
                && line.contains("admitted by no position"));
    }

    @Test
    void anySubCheckLogsAConfigTimeWarning() {
        registry.register(1, ORDER_SCHEMA);

        List<String> logs = capturedConfigTimeWarnings(() -> framed(
                entry("$.x", 0L, check("any", "true", "m"))));

        Assertions.assertThat(logs).anyMatch(line -> line.contains("kind: any"));
    }

    @Test
    void catchAllIsTheFallbackAndSpecificSubChecksWinOverIt() throws Exception {
        registry.register(1, ORDER_SCHEMA);
        PayloadTransform transform = framed(
                entry("$.address.postcode", 0L,
                        check("string", "false", "string-specific"),
                        check("any", "false", "catch-all")));

        Throwable t = failure(transform, resolvedMember(1, "{\"address\": {\"postcode\": \"SW1A 1AA\"}}"));

        Assertions.assertThat(((ValidationException) t).problems().get(0).message())
                .isEqualTo("string-specific");
    }

    // -------------------------------------------------------------------------
    // log capture
    // -------------------------------------------------------------------------

    private static List<String> capturedWarnings(Runnable action) {
        return capturedLogs(org.apache.logging.log4j.Level.WARN, JsonDomainValidation.class, action);
    }

    private static List<String> capturedConfigTimeWarnings(Runnable action) {
        return capturedLogs(org.apache.logging.log4j.Level.WARN, JsonDomainValidation.class, action);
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
