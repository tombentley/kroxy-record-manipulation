/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The JSON arm of the read stage: parses one JSON member from bytes to a Jackson {@code JsonNode} tree, exactly
 * once per member, and carries the identity end-to-end where one exists. Where {@code SchemaResolution} attaches
 * the identity at the head of the pipeline, this step does the one thing it exists for — the parse. Validation
 * belongs to {@code SchemaValidation}; this step is a strict Jackson reader, nothing more — it never touches the
 * schema, let alone the validating artifact.
 *
 * <p>Two shapes are accepted:</p>
 * <ul>
 *   <li><b>Schemaless</b> — {@code Payload.Bytes}: parse the member as RFC 8259 JSON and go. No schema, no
 *   registry, no framing: the new capability the fused head could not express. The tree carries no identity.</li>
 *   <li><b>Schemaful</b> — {@code Payload.SchemaTagged} of raw type JSON (case-insensitive), with the resolved
 *   schema riding it (built-in resolvers attach a {@code SchemaEntry}). The <em>validating artifact is never
 *   read</em> — the raw type is dispatched on, the bytes are parsed, and the entry rides the tree back out
 *   verbatim.</li>
 * </ul>
 *
 * <p>The full case-split of the member:</p>
 * <ul>
 *   <li>{@code Payload.Null} passes through reference-identical, uninspected;</li>
 *   <li>{@code Payload.Empty} — zero bytes is not JSON — fails permanently;</li>
 *   <li>{@code Payload.Bytes} — the schemaless parse;</li>
 *   <li>{@code Payload.SchemaTagged} of a foreign raw type, one carrying an id without its entry, or carrying a
 *       non-{@code SchemaEntry} resolved schema — fails permanently naming it;</li>
 *   <li>{@code Payload.Tree} — already decoded — fails permanently naming the case (this step belongs right
 *       behind the resolving step, or at the head of a schemaless pipeline).</li>
 * </ul>
 *
 * <p>Parsing is strict, on the shared strict mapper: UTF-8 only (a single leading BOM is tolerated), no
 * trailing content after the root value, no duplicate object keys, floating-point numbers read as
 * {@link java.math.BigDecimal}, and the pinned {@code StreamReadConstraints} (nesting depth, document length,
 * string/number/name lengths) — see {@code FeatureConfigurations}. Proxy Users relax or adjust the mapper with
 * two override maps, keyed by the Jackson enum constant names — {@code readFeatures} names a
 * {@code JsonReadFeature}, {@code deserializationFeatures} a {@code DeserializationFeature} — e.g.
 * {@code readFeatures: { ALLOW_JAVA_COMMENTS: true } } for a peer that emits comments. An unknown name fails
 * configuration naming the valid ones; the constraints have no feature switch and are never relaxed.</p>
 *
 * <p>The output is a {@code Payload.Tree} tagged for the member's framing — the Confluent shell (magic byte)
 * for an in-band member, the header shell for an out-of-band (header-carried) identity, or the bare codec for an
 * unframed member — retaining the original member bytes verbatim (framing included), so an unedited member
 * re-emits byte-identically without re-encoding. For a schemaful member the identity triple
 * ({@code schemaId()}, {@code rawSchemaType()}, {@code resolvedSchema()}) rides the tree end-to-end, exactly as
 * it rode the input. One tree per member across the chain: every later step reaches the carried tree through tag
 * equality and never re-parses.</p>
 *
 * <p>An empty document — zero bytes, or all-whitespace — and any other parse failure are ordinary
 * non-conformance: permanent, with a static problem (code + locator, never payload content or Jackson's
 * message text). A mismatch between the configured overrides and the bytes on the wire is ordinary
 * non-conformance too, permanently.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: ReadJson
 *             config:
 *               readFeatures: { ALLOW_JAVA_COMMENTS: true }    # optional; JsonReadFeature by enum-constant name
 *               deserializationFeatures: { ... }                # optional; DeserializationFeature by enum-constant name
 * }</pre>
 * <p>In a framed or configured-schema pipeline this step belongs right behind {@code SchemaResolution} — the
 * member arrives as a {@code SchemaTagged} and the identity rides the tree out. In an unframed schemaless
 * pipeline it belongs at the head — the member arrives as {@code Bytes}.</p>
 *
 * <p>Failure messages carry code + locator only, never payload content. The configured transform is thread-safe.</p>
 */
@Plugin(configType = ReadJson.Config.class)
public final class ReadJson implements PayloadTransformService<ReadJson.Config> {

    private static final int MAX_RAW_TYPE_IN_MESSAGE = 64;

    /**
     * Configuration for the plugin.
     * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied on top of
     *        the strict defaults — e.g. {@code ALLOW_JAVA_COMMENTS: true} to cope with a peer that emits comments
     * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name —
     *        e.g. {@code FAIL_ON_READING_DUP_TREE_KEY: false} to cope with a peer that emits duplicate keys
     */
    public record Config(@JsonProperty @Nullable Map<String, Boolean> readFeatures,
                         @JsonProperty @Nullable Map<String, Boolean> deserializationFeatures) {

        public Config {
            // snapshot and reject null keys/values at binding time, as the codec's callers do
            readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
            deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
        }
    }

    /**
     * Creates the plugin.
     */
    public ReadJson() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        final ObjectMapper mapper;
        try {
            mapper = FeatureConfigurations.strictMapper(config.readFeatures(), config.deserializationFeatures());
        }
        catch (IllegalArgumentException e) {
            // an unknown feature name — the message names the parameter and the valid keys
            throw new PluginConfigurationException(e.getMessage(), e);
        }
        // the bare codec is member-independent; one instance, shared by every member of this configuration —
        // no mapper is ever built per member
        JsonCodec bareCodec = new JsonCodec(config.readFeatures(), config.deserializationFeatures());
        return new ReadTransform(mapper, bareCodec);
    }

    private static final class ReadTransform implements PayloadTransform {

        private final ObjectMapper mapper;
        private final JsonCodec bareCodec;

        private ReadTransform(ObjectMapper mapper, JsonCodec bareCodec) {
            this.mapper = mapper;
            this.bareCodec = bareCodec;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no parse
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not JSON; fail closed
                return CompletableFuture.failedFuture(conformanceProblem());
            }
            if (member instanceof Payload.Bytes bytes) {
                try {
                    return CompletableFuture.completedFuture(readSchemaless(bytes));
                }
                catch (PermanentTransformException e) {
                    return CompletableFuture.failedFuture(e);
                }
                catch (RuntimeException | StackOverflowError e) {
                    // a defect or a broken plugin — a permanent failure with a static message, never payload text
                    return CompletableFuture.failedFuture(new PermanentTransformException(
                            "payload failed to decode (the parser threw)", e));
                }
            }
            if (!(member instanceof Payload.SchemaTagged tagged)) {
                return CompletableFuture.failedFuture(notReadable(member));
            }
            try {
                return CompletableFuture.completedFuture(readSchemaful(tagged));
            }
            catch (PermanentTransformException e) {
                // includes SchemaConformanceException
                return CompletableFuture.failedFuture(e);
            }
            catch (RuntimeException | StackOverflowError e) {
                // a defect or a broken plugin — a permanent failure with a static message, never payload text
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "payload failed to decode (the parser threw)", e));
            }
        }

        private static PermanentTransformException notReadable(Payload member) {
            return new PermanentTransformException(
                    "member arrives as a " + member.getClass().getSimpleName() + " payload — ReadJson decodes "
                            + "Bytes (schemaless) or SchemaTagged members; in a framed or configured-schema "
                            + "pipeline it belongs right behind the resolving step");
        }

        private Result<Payload> readSchemaless(Payload.Bytes member) {
            ByteBuffer memberBytes = member.bytes();
            JsonNode tree = parse(memberBytes);
            return Result.value(Payload.Tree.of(bareCodec, tree, memberBytes, null, null, null));
        }

        private Result<Payload> readSchemaful(Payload.SchemaTagged member) {
            String rawType = member.rawSchemaType();
            if (rawType == null) {
                throw new PermanentTransformException(
                        "member carries no raw schema type — the resolving step attached an id without one; "
                                + "prepend SchemaResolution (manipulation-frame) to the pipeline");
            }
            if (!"JSON".equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException(
                        "raw schema type '" + bounded(rawType) + "' is not JSON; ReadJson reads JSON members only");
            }
            Object resolved = member.resolvedSchema();
            if (resolved == null) {
                throw new PermanentTransformException(
                        "member carries a schema id but no resolved schema — the resolving step attached an id "
                                + "without its entry; prepend SchemaResolution (manipulation-frame) to the pipeline");
            }
            if (!(resolved instanceof SchemaEntry entry)) {
                throw new PermanentTransformException(
                        "member carries a resolved schema of type " + resolved.getClass().getSimpleName()
                                + ", not a manipulation SchemaEntry — this reader carries the identity a "
                                + "built-in resolver attaches");
            }
            ByteBuffer payloadBytes = member.payloadBytes();
            if (payloadBytes.remaining() == 0) {
                // a frame carrying no payload is syntactically valid; the reader rejects it — zero bytes is not JSON
                throw conformanceProblem();
            }
            JsonNode tree = parse(payloadBytes);
            PayloadCodec<JsonNode> shell = shellFor(member, entry);
            // the original member bytes (framing included) are retained — an unedited member re-emits verbatim
            ByteBuffer memberBytes = member.memberBytes();
            Payload payload = Payload.Tree.of(shell, tree, memberBytes,
                    entry.schemaId(), entry.rawSchemaType(), entry);
            return Result.value(payload);
        }

        private JsonNode parse(ByteBuffer payloadBytes) {
            byte[] remaining = new byte[payloadBytes.remaining()];
            payloadBytes.duplicate().get(remaining);
            final String document;
            try {
                // strict UTF-8, a single leading BOM tolerated — never any decoder text in the failure
                document = FeatureConfigurations.decodeUtf8(remaining);
            }
            catch (IllegalArgumentException e) {
                throw conformanceProblem();
            }
            try {
                JsonNode tree = mapper.readTree(document);
                if (tree == null || tree.isMissingNode()) {
                    // readTree reports empty or all-whitespace input as a MissingNode rather than throwing
                    throw conformanceProblem();
                }
                return tree;
            }
            catch (SchemaConformanceException e) {
                throw e;
            }
            catch (IOException | RuntimeException | StackOverflowError e) {
                // non-conformance is data: a static problem, never the parser's message text
                throw conformanceProblem();
            }
        }

        private PayloadCodec<JsonNode> shellFor(Payload.SchemaTagged member, SchemaEntry entry) {
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing != null) {
                // the identity travels out-of-band — the header shell re-encodes the member; the header is
                // left to the bridge's write-back
                String header = framing.header();
                if (header == null) {
                    throw new PermanentTransformException(
                            "framing descriptor '" + bounded(framing.family()) + "' carries no header; "
                                    + "this reader supports the header framing and the confluent magic-byte framing only");
                }
                long id = registryId(entry.schemaId());
                return new HeaderJsonCodec(id, header, framing.idBytes());
            }
            // in-band framing or none: the difference between the member's and the payload's remaining bytes
            // is the framing prefix — 0 for an unframed member, {@code ConfluentFraming.HEADER_BYTES} for the
            // magic-byte family
            ByteBuffer memberBytes = member.memberBytes();
            int prefix = memberBytes.remaining() - member.payloadBytes().remaining();
            if (prefix == 0) {
                // unframed member (a configured schema, or a resolving step without a frame) — the bare codec;
                // one member-independent instance, shared across the configuration
                return bareCodec;
            }
            if (prefix == ConfluentFraming.HEADER_BYTES && memberBytes.duplicate().get() == 0x00) {
                long id = registryId(entry.schemaId());
                return new ConfluentJsonCodec(id);
            }
            throw new PermanentTransformException(
                    "member carries an in-band framing of " + prefix + " byte(s); this reader supports the "
                            + "confluent magic-byte framing (" + ConfluentFraming.HEADER_BYTES
                            + " bytes) and the header framing only");
        }

        private static SchemaConformanceException conformanceProblem() {
            return new SchemaConformanceException(List.of(
                    new ValidationProblem("decode", "/", "payload failed to decode")));
        }

        private static long registryId(SchemaId schemaId) {
            if (schemaId instanceof ContentId contentId) {
                return contentId.value();
            }
            if (schemaId instanceof GlobalId32 globalId) {
                return globalId.value();
            }
            String simple = schemaId == null ? "null" : schemaId.getClass().getSimpleName();
            throw new PermanentTransformException(
                    "the member carries a non-registry schema identity (" + simple
                            + "); a framed member's shell tags registry content ids");
        }

        private static String bounded(String token) {
            String trimmed = token.trim();
            return trimmed.length() <= MAX_RAW_TYPE_IN_MESSAGE
                    ? trimmed
                    : trimmed.substring(0, MAX_RAW_TYPE_IN_MESSAGE);
        }
    }
}
