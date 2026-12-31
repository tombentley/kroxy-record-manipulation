/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.ConfluentJsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;

/**
 * The best-effort dead-mask warning: a selector that enumerates zero candidate positions against the schema
 * document the artifact compiled logs one WARN per schema id per plugin instance — never an error, never
 * poisoning, never per-record. Schemaless members are never analysed; a schemaless pipeline and an open
 * (undecidable) schema both stay silent.
 */
class JsonRedactionDeadMaskTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String CLOSED_SCHEMA = """
            {"type":"object",
             "properties":{"card":{"type":"object",
                                   "properties":{"number":{"type":"string"}},
                                   "additionalProperties":false}},
             "additionalProperties":false}""";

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

    private PayloadTransform masked(JsonRedactionConfig.Mask... entries) {
        PayloadInitializationContext context = new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                throw new PluginConfigurationException("the masking step never consults a service in this test");
            }
        };
        return new JsonRedaction().configure(new JsonRedactionConfig(List.of(entries)), context);
    }

    private static JsonNode json(String literal) {
        try {
            return MAPPER.readTree(literal);
        }
        catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static JsonRedactionConfig.Mask mask(String path, String withJson) {
        return new JsonRedactionConfig.Mask(path, json(withJson));
    }

    /** The entry the resolving step would have fetched and compiled, fetched from the in-process registry. */
    private SchemaEntry carriedEntry(int schemaId) {
        try {
            return client.schemaForIdAsync(schemaId).toCompletableFuture().join();
        }
        catch (CompletionException e) {
            throw new IllegalStateException("the fixture registry could not serve schema id " + schemaId, e);
        }
    }

    /** The member a deframing head + ReadJson produce: Confluent-framed, tree-backed, identity riding. */
    private Payload resolvedMember(int schemaId, String document) {
        byte[] payload = document.getBytes(StandardCharsets.UTF_8);
        byte[] framed = new byte[5 + payload.length];
        framed[0] = 0x00;
        ByteBuffer.wrap(framed).putInt(1, schemaId);
        System.arraycopy(payload, 0, framed, 5, payload.length);
        return Payload.Tree.of(new ConfluentJsonCodec(schemaId), json(document), ByteBuffer.wrap(framed),
                new ContentId(schemaId), "JSON", carriedEntry(schemaId));
    }

    private static void apply(PayloadTransform transform, Payload member) {
        try {
            transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aDeadPathAgainstAClosedSchemaLogsOneWarnAndTheMemberIsMasked() {
        registry.register(51, CLOSED_SCHEMA);
        PayloadTransform transform = masked(mask("$.card.cvv", "\"000\""), mask("$.card.number", "\"***\""));

        Payload member = resolvedMember(51, "{\"card\": {\"number\": \"1234\"}}");
        Payload second = resolvedMember(51, "{\"card\": {\"number\": \"5678\"}}");

        List<String> logs = capturedWarnings(() -> {
            apply(transform, member);
            apply(transform, second);
        });

        // the live sibling mask fires; the dead one warns exactly once across both members
        List<String> dead = logs.stream()
                .filter(line -> line.contains("masks[0]") && line.contains("$.card.cvv"))
                .toList();
        Assertions.assertThat(dead).hasSize(1);
        Assertions.assertThat(dead.get(0)).contains("schema id ContentId(51)");
        Assertions.assertThat(logs).noneMatch(line -> line.contains("masks[1]"));
        // the record is never failed for the dead mask — the live mask still splices
        Assertions.assertThat(maskedTree(transform, resolvedMember(51, "{\"card\": {\"number\": \"1234\"}}"))
                .at("/card/number").asText()).isEqualTo("***");
    }

    @Test
    void anOpenSchemaNeverWarns() {
        // no additionalProperties anywhere — the open world defeats the dead-mask answer
        registry.register(52, """
                {"type":"object","properties":{"card":{"type":"object","properties":{"number":{"type":"string"}}}}}""");
        PayloadTransform transform = masked(mask("$.card.cvv", "\"000\""));

        Payload member = resolvedMember(52, "{\"card\": {\"number\": \"1234\"}}");
        List<String> logs = capturedWarnings(() -> apply(transform, member));

        Assertions.assertThat(logs).isEmpty();
    }

    @Test
    void aLivePathAgainstAClosedSchemaNeverWarns() {
        registry.register(53, CLOSED_SCHEMA);
        PayloadTransform transform = masked(mask("$.card.number", "\"***\""));

        Payload member = resolvedMember(53, "{\"card\": {\"number\": \"1234\"}}");
        List<String> logs = capturedWarnings(() -> apply(transform, member));

        Assertions.assertThat(logs).isEmpty();
    }

    @Test
    void anAnyOfBranchPinningTheSelectionKeepsTheWarningSilent() {
        registry.register(54, """
                {"type":"object",
                 "properties":{"n":{"anyOf":[{"type":"string"},{"type":"object","properties":{"cvv":{"type":"string"}},"additionalProperties":false}]}},
                 "additionalProperties":false}""");
        PayloadTransform transform = masked(mask("$.n.cvv", "\"000\""));

        Payload member = resolvedMember(54, "{\"n\": {\"cvv\": \"999\"}}");
        List<String> logs = capturedWarnings(() -> apply(transform, member));

        Assertions.assertThat(logs).isEmpty();
    }

    @Test
    void anUnresolvableRefInTheSchemaKeepsTheWarningSilentAndTheMemberIsMasked() {
        registry.register(55, """
                {"type":"object",
                 "properties":{"card":{"$ref":"#/$defs/nope"}},
                 "additionalProperties":false}""");
        PayloadTransform transform = masked(mask("$.card.cvv", "\"000\""));

        Payload member = resolvedMember(55, "{\"card\": {\"cvv\": \"999\"}}");
        List<String> logs = capturedWarnings(() -> apply(transform, member));

        // an unresolvable ref over-approximates to candidate — never a warning, never a failure
        Assertions.assertThat(logs).isEmpty();
        Assertions.assertThat(maskedTree(transform, resolvedMember(55, "{\"card\": {\"cvv\": \"999\"}}"))
                .at("/card/cvv").asText()).isEqualTo("000");
    }

    @Test
    void aSchemalessMemberIsNeverAnalysed() {
        // no entry at all — there is no schema document to consult; the analysis must not run
        PayloadTransform transform = masked(mask("$.card.cvv", "\"000\""));
        Payload schemaless = Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec(),
                json("{\"card\": {\"cvv\": \"999\"}}"), null, null, "JSON", null);

        List<String> logs = capturedWarnings(() -> apply(transform, schemaless));

        Assertions.assertThat(logs).isEmpty();
    }

    @Test
    void aHandBuiltEntryWithoutAnArtifactSkipsTheWarningSilentlyButMasks() {
        // an identity triple with no compiled artifact rides the member — there is nothing to analyse
        PayloadTransform transform = masked(mask("$.card.cvv", "\"000\""));
        Payload member = Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec(),
                json("{\"card\": {\"cvv\": \"999\"}}"), null, new ContentId(42), "JSON",
                SchemaEntry.of(new ContentId(42), "JSON", java.util.Map.of(), java.util.Map.of()));

        List<String> logs = capturedWarnings(() -> apply(transform, member));

        Assertions.assertThat(logs).isEmpty();
        Assertions.assertThat(maskedTree(transform, Payload.Tree.of(
                new io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec(),
                json("{\"card\": {\"cvv\": \"999\"}}"), null, new ContentId(42), "JSON",
                SchemaEntry.of(new ContentId(42), "JSON", java.util.Map.of(), java.util.Map.of())))
                .at("/card/cvv").asText()).isEqualTo("000");
    }

    @Test
    void theWarnOnceLruIsBounded() {
        // 260 distinct schema ids (cap is 256) — each dead-path member warns on first sight, and the
        // schema 1 entry is evicted by the sweep, so re-applying it warns again
        PayloadTransform transform = masked(mask("$.nope", "\"000\""));
        for (int id = 1; id <= 260; id++) {
            registry.register(9000 + id, """
                    {"type":"object","properties":{},"additionalProperties":false,"description":"s%d"}""".formatted(id));
        }

        List<String> logs = capturedWarnings(() -> {
            for (int id = 1; id <= 260; id++) {
                apply(transform, resolvedMember(9000 + id, "{\"a\": 1}"));
            }
        });
        Assertions.assertThat(logs).filteredOn(line -> line.contains("masks[0]")).hasSize(260);

        List<String> again = capturedWarnings(() -> apply(transform, resolvedMember(9001, "{\"a\": 1}")));
        Assertions.assertThat(again).filteredOn(line -> line.contains("ContentId(9001)")).hasSize(1);

        // a recently seen id is still cached — no repeat warning
        List<String> fresh = capturedWarnings(() -> apply(transform, resolvedMember(9260, "{\"a\": 1}")));
        Assertions.assertThat(fresh).isEmpty();
    }

    private static JsonNode maskedTree(PayloadTransform transform, Payload member) {
        try {
            Result<Payload> result = transform.apply(member, PayloadContext.simple()).toCompletableFuture().get();
            Assertions.assertThat(result).isInstanceOf(Result.Value.class);
            Payload out = ((Result.Value<Payload>) result).root();
            Assertions.assertThat(out).isInstanceOf(Payload.Tree.class);
            return ((Payload.Tree) out).tree() instanceof JsonNode node ? node : null;
        }
        catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // log capture
    // ─────────────────────────────────────────────────────────────────────────

    private static List<String> capturedWarnings(Runnable action) {
        return capturedLogs(org.apache.logging.log4j.Level.WARN, JsonRedaction.class, action);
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
