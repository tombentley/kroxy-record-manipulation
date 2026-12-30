/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.io.DecoderFactory;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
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
 * The Avro arm of the read stage: decodes one {@code AVRO} member from bytes to a generic datum tree, exactly
 * once per member, and carries the identity end-to-end. Where {@code SchemaResolution} attaches the identity
 * at the head of the pipeline, this step does the one thing it exists for — the parse. Validation belongs to
 * {@code SchemaValidation}; this step is a strict, bounded decoder, nothing more.
 *
 * <p>This step expects a member a resolving step has already seen: a {@code SchemaTagged} of raw type AVRO,
 * with the compiled entry riding it (built-in resolvers attach both). A member that is not one of those fails
 * permanently with a message naming the missing step or the foreign type:</p>
 * <ul>
 *   <li>{@code Payload.Null} passes through reference-identical, uninspected;</li>
 *   <li>{@code Payload.Empty} — zero bytes is not a conformant payload for any schema — fails permanently;</li>
 *   <li>{@code Payload.Bytes} — a resolving step is not configured — fails permanently naming it;</li>
 *   <li>{@code Payload.SchemaTagged} of a foreign raw type, or one carrying an id without its entry — fails
 *       permanently naming it;</li>
 *   <li>{@code Payload.Tree} — already decoded — fails permanently naming the case (this step belongs right
 *       behind the resolving step).</li>
 * </ul>
 *
 * <p>The wire encoding is a reader concern, configured here — never on the resolver (a resolver attaches the
 * identity; it does not parse):</p>
 * <ul>
 *   <li>{@code encoding: binary} (the default) decodes through the bounded validating artifact read — the
 *       pre-flight walk is always on for the binary encoding and {@code avroMaxDecodedItems} bounds the total
 *       number of array/map elements a payload may declare across all blocks of all arrays and maps (default
 *       {@code 1000000}; {@code 0} disables, for trusted topics). Bytes left over after the datum fail as
 *       ordinary non-conformance. A payload that declares more repetitions than the bound fails before any
 *       allocation exists. The walk is a binary-decoder concept and does not apply to the JSON encoding.</li>
 *   <li>{@code encoding: json} decodes through Avro's JSON decoder ({@code GenericDatumReader} over
 *       {@code DecoderFactory.get().jsonDecoder}), the encoding Avro defines for JSON payloads written against
 *       a schema — not interchangeable with JSON Schema documents. No item-count bound exists for the JSON
 *       encoding; values are materialised as the reader encounters them. A bare {@code "null"}-typed schema
 *       fails closed rather than producing a null datum, exactly as on the binary path.</li>
 * </ul>
 * A mismatch between the configured encoding and the bytes on the wire fails as ordinary non-conformance,
 * permanently — never as a temporary or a registry failure.
 *
 * <p>The output is a {@code Payload.Tree} tagged with the shell for the member's framing — the Confluent shell
 * (magic byte) for an in-band member, the header shell for an out-of-band (header-carried) identity, or the
 * framing-free inner codec for an unframed member — retaining the original member bytes verbatim (framing
 * included), so an unedited member re-emits byte-identically without re-encoding. The identity triple
 * ({@code schemaId()}, {@code rawSchemaType()}, {@code resolvedSchema()}) rides the tree end-to-end, as it rode
 * the input. One tree per member across the chain: every later step reaches the carried tree through tag
 * equality and never re-parses.</p>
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
 *           - plugin: SchemaResolution
 *             config: { framing: confluent, service: registry }
 *           - plugin: ReadAvro
 *             config:
 *               encoding: binary           # optional; binary (default) | json
 *               avroMaxDecodedItems: 1000000 # optional; binary only; 0 disables
 * }</pre>
 * <p>{@code avroMaxDecodedItems} is honoured only by the binary encoding — configuring it with
 * {@code encoding: json} fails configuration, because the JSON encoding has no declared-items bound to apply.
 * The built-in Avro compiler's artifact always honours {@code avro.maxDeclaredItems}; a member whose AVRO
 * entry carries no {@code avro-generic} flavor — none compiled, or one that failed at fetch time — fails
 * permanently at record time.</p>
 *
 * <p>Failure messages carry code + locator only, never payload content or schema text. The configured transform
 * is thread-safe.</p>
 */
@Plugin(configType = ReadAvro.Config.class)
public final class ReadAvro implements PayloadTransformService<ReadAvro.Config> {

    /** Bound on declared array/map elements a binary Avro payload may carry (default {@code 1_000_000}; {@code 0} disables). */
    private static final long DEFAULT_AVRO_MAX_ITEMS = 1_000_000;

    /** The format-limit key the built-in Avro artifact honours for the declared-items budget. */
    private static final String AVRO_MAX_DECLARED_ITEMS_LIMIT = "avro.maxDeclaredItems";

    /** The format-limit key the built-in Avro artifact honours for the pre-flight walk toggle (always on here). */
    private static final String AVRO_PRE_FLIGHT_WALK_LIMIT = "avro.preFlightWalk";

    private static final int MAX_RAW_TYPE_IN_MESSAGE = 64;

    /**
     * Configuration for the plugin.
     * @param encoding the wire encoding of the member — {@code binary} (the default) or {@code json}; names what
     *        the bytes are, not what they should become
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements a binary payload may
     *        declare (default {@code 1000000}; {@code 0} disables the bound). Rejected when {@code encoding} is
     *        {@code json}, which has no declared-items bound. The walk itself allocates nothing; the bound is
     *        what stops a tiny payload declaring an unbounded number of zero-byte elements
     */
    public record Config(@JsonProperty @Nullable String encoding,
                         @JsonProperty @Nullable Integer avroMaxDecodedItems) {

        /** Normalises and validates the members at binding time. */
        public Config {
            encoding = normaliseEncoding(encoding);
            if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
            }
            if (avroMaxDecodedItems != null && "json".equals(encoding)) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems is only meaningful for encoding: binary — the JSON encoding has no "
                                + "declared-items bound for the limit to apply to");
            }
        }

        private static @Nullable String normaliseEncoding(@Nullable String encoding) {
            if (encoding == null) {
                return null;
            }
            String token = encoding.trim().toLowerCase(java.util.Locale.ROOT);
            if (token.isEmpty()) {
                throw new PluginConfigurationException("encoding must not be blank; expected 'binary' or 'json'");
            }
            if (!"binary".equals(token) && !"json".equals(token)) {
                throw new PluginConfigurationException(
                        "encoding '" + encoding + "' is not supported; expected 'binary' or 'json' (for Avro JSON)");
            }
            return token;
        }
    }

    /**
     * Creates the plugin.
     */
    public ReadAvro() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        String encoding = config.encoding() != null ? config.encoding() : "binary";
        long maxItems = config.avroMaxDecodedItems() != null
                ? config.avroMaxDecodedItems().longValue()
                : DEFAULT_AVRO_MAX_ITEMS;
        return new ReadTransform(encoding, maxItems);
    }

    private static final class ReadTransform implements PayloadTransform {

        private final String encoding;
        private final long avroMaxItems;

        private ReadTransform(String encoding, long avroMaxItems) {
            this.encoding = encoding;
            this.avroMaxItems = avroMaxItems;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no parse
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a conformant payload for any schema; fail closed
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("empty", "/", "zero bytes is not a conformant payload"))));
            }
            if (!(member instanceof Payload.SchemaTagged tagged)) {
                return CompletableFuture.failedFuture(notSchemaTagged(member));
            }
            try {
                return CompletableFuture.completedFuture(read(tagged));
            }
            catch (PermanentTransformException e) {
                // includes SchemaConformanceException and the entry's fetch-time RegistryContentException
                return CompletableFuture.failedFuture(e);
            }
            catch (RuntimeException | StackOverflowError e) {
                // a defect or a broken plugin — a permanent failure with a static message, never payload text
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "payload failed to decode (schema compiler's parser threw)", e));
            }
        }

        private static PermanentTransformException notSchemaTagged(Payload member) {
            if (member instanceof Payload.Bytes) {
                return new PermanentTransformException(
                        "member carries no schema identity — a resolving step is not configured; prepend "
                                + "SchemaResolution (manipulation-frame) to the pipeline");
            }
            return new PermanentTransformException(
                    "member arrives as a " + member.getClass().getSimpleName() + " payload — ReadAvro decodes "
                            + "SchemaTagged members and belongs right behind the resolving step");
        }

        private Result<Payload> read(Payload.SchemaTagged member) {
            String rawType = member.rawSchemaType();
            if (rawType == null) {
                throw new PermanentTransformException(
                        "member carries no raw schema type — the resolving step attached an id without one; "
                                + "prepend SchemaResolution (manipulation-frame) to the pipeline");
            }
            if (!"AVRO".equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException(
                        "raw schema type '" + bounded(rawType) + "' is not AVRO; ReadAvro reads AVRO members only");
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
                                + ", not a manipulation SchemaEntry — this reader reads the artifact the built-in "
                                + "AVRO compiler produces");
            }
            ByteBuffer payloadBytes = member.payloadBytes();
            // the built-in AVRO flavor; a missing or fetch-time-failed avro-generic artifact is permanent, fail closed
            AvroSchemaParser artifact = entry.compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE);
            final Object tree;
            if ("binary".equals(encoding)) {
                tree = parseBinary(artifact, payloadBytes);
            }
            else {
                tree = parseJson(artifact, payloadBytes);
            }
            Schema schema = artifact.schema();
            PayloadCodec<Object> shell = shellFor(member, entry, schema);
            // the original member bytes (framing included) are retained — an unedited member re-emits verbatim
            ByteBuffer memberBytes = member.memberBytes();
            Payload payload = Payload.Tree.of(shell, tree, memberBytes,
                    entry.schemaId(), entry.rawSchemaType(), entry);
            return Result.value(payload);
        }

        private Object parseBinary(AvroSchemaParser artifact, ByteBuffer payloadBytes) {
            Map<String, Long> limits = Map.of(AVRO_MAX_DECLARED_ITEMS_LIMIT, avroMaxItems,
                    AVRO_PRE_FLIGHT_WALK_LIMIT, 1L);
            Result<Object> parsed = artifact.parse(payloadBytes, new ParseOptions(1, limits));
            return unpack(parsed);
        }

        private Object parseJson(AvroSchemaParser artifact, ByteBuffer payloadBytes) {
            byte[] bytes = new byte[payloadBytes.remaining()];
            payloadBytes.duplicate().get(bytes);
            String document = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            try {
                Object root = new GenericDatumReader<>(artifact.schema())
                        .read(null, DecoderFactory.get().jsonDecoder(artifact.schema(), document));
                if (root == null) {
                    // a bare "null"-typed schema parses to a null datum, which Result.Value cannot carry
                    throw decodeProblem();
                }
                return root;
            }
            catch (SchemaConformanceException e) {
                throw e; // the null-root case above
            }
            catch (java.io.IOException | RuntimeException | StackOverflowError e) {
                // non-conformance is data: a static problem, never the decoder's message text
                throw decodeProblem();
            }
        }

        private static Object unpack(Result<Object> parsed) {
            if (parsed instanceof Result.Problems<?> problems) {
                // non-conformance is data — permanent, never cached, never attributed to the schema id
                throw new SchemaConformanceException(problems.problems());
            }
            if (!(parsed instanceof Result.Value<?> value)) {
                throw new PermanentTransformException(
                        "the AVRO artifact returned a result a parser never produces");
            }
            return value.root();
        }

        private static SchemaConformanceException decodeProblem() {
            return new SchemaConformanceException(List.of(
                    new ValidationProblem("decode", "/", "payload failed to decode")));
        }

        private PayloadCodec<Object> shellFor(Payload.SchemaTagged member, SchemaEntry entry, Schema schema) {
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
                return "json".equals(encoding)
                        ? new HeaderAvroJsonCodec(id, schema, header, framing.idBytes())
                        : new HeaderAvroGenericCodec(id, schema, header, framing.idBytes());
            }
            // in-band framing or none: the difference between the member's and the payload's remaining bytes
            // is the framing prefix — 0 for an unframed member, {@code ConfluentFraming.HEADER_BYTES} for the
            // magic-byte family
            ByteBuffer memberBytes = member.memberBytes();
            int prefix = memberBytes.remaining() - member.payloadBytes().remaining();
            if (prefix == 0) {
                // unframed member (a configured schema, or a resolving step without a frame) — the bare codec
                return "json".equals(encoding) ? new AvroJsonCodec(schema) : new AvroGenericCodec(schema);
            }
            if (prefix == ConfluentFraming.HEADER_BYTES && memberBytes.duplicate().get() == 0x00) {
                long id = registryId(entry.schemaId());
                return "json".equals(encoding)
                        ? new ConfluentAvroJsonCodec(id, schema)
                        : new ConfluentAvroGenericCodec(id, schema);
            }
            throw new PermanentTransformException(
                    "member carries an in-band framing of " + prefix + " byte(s); this reader supports the "
                            + "confluent magic-byte framing (" + ConfluentFraming.HEADER_BYTES
                            + " bytes) and the header framing only");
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
