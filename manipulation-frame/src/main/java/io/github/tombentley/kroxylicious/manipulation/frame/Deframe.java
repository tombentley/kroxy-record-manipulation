/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.avro.Schema;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

/**
 * Strips the framing at the head of a payload pipeline, once: reads the frame (a magic byte and big-endian int32
 * schema id for {@code framing: confluent}; a signed big-endian integer in a record header for
 * {@code framing: header}), fetches the registry-compiled schema (coalesced, compile at fetch, poison-cached —
 * exactly as every framed plugin did inline), parses the payload through a bounded artifact, and returns a
 * tree-backed payload tagged {@code (ShellCodec, schema id)} and carrying the fetched entry as its resolved
 * schema — the payload <em>is</em> the raw member, decoded, with its identity in the tag and the triple
 * {@code (schemaId, rawSchemaType, resolvedSchema)} riding the payload. Every step behind this one is
 * framing-free.
 *
 * <p>The typical use is an {@code INTO_CLUSTER} manipulation whose terminal {@code onError} policy is
 * {@code respond} or {@code fail}: a record that fails framing or conformance never lands. The typical nesting
 * is {@code Deframe → SchemaRegistryValidate → …} inside one {@code ApplyTo}; nothing about the step requires a
 * following validation step — a screening-free {@code Deframe → SomeMask} pipeline deframes just as well.</p>
 *
 * <p>Failure semantics are the framed plugins' semantics, hoisted to the head: framing absent or malformed ⇒
 * permanent (a record problem — the {@code PermanentTransformException} the wire framing throws, carrying the
 * framing expectation); an id the registry does not know ⇒ permanent (negative-cached, poisoned entries
 * fail forever); a registry transport failure (unreachable, timeout, 5xx) ⇒
 * {@linkplain io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException temporary}
 * (retriable); a payload that does not conform to its schema ⇒
 * {@linkplain io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException permanent}.
 * An absent member ({@code Payload.Null}) passes through reference-identical; an empty member is not conformant
 * for any schema — zero bytes fails permanently.</p>
 *
 * <p>Decoding at the head always runs through a bounded registry-compiled artifact — the pre-flight walk is on
 * and cannot be disabled here; {@code avroMaxDecodedItems} bounds declared array/map elements (default
 * {@code 1000000}; {@code 0} disables, for trusted topics). The JSON artifact is not consulted at the head;
 * strict Jackson parsing does the work and throws no unbounded allocation at the perimeter. A payload is
 * therefore parsed exactly once per member by this step; behind the head, tag reuse hands the carried tree to
 * every decoding step without re-parsing.</p>
 *
 * <p>The framing itself is re-emitted at the boundary by the payload's carried codec: an unedited member's
 * bytes go back on the wire verbatim (the original buffer is retained — even a whitespace-differently-formatted
 * JSON member keeps its exact bytes); an edited member re-encodes once through the same shell, which wraps its
 * output back in the framing. For {@code framing: header} the framing lives in a record header, not in the
 * member's bytes: the member's bytes are exactly the payload, and the header itself is left on the wire
 * untouched by this step — the record-scope bridge rewrites the header at the write-back when (and only when)
 * the carried identity changed (or leaves it absent if some step removed it). Header occurrences are read
 * first-wins: the first occurrence of the configured header carries the id; duplicates are left on the wire
 * (all occurrences are rewritten at the boundary with the carried id, so the wire stays consistent).</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Deframe
 *       config:
 *         service: registry           # required; name of the SchemaRegistryClientFactory named service
 *         framing: confluent          # required; confluent | header
 *         idHeader: __value_schema_id # required for framing: header; rejected for framing: confluent
 *         idBytes: 4                  # optional; 4 (default) | 8 (Apicurio-native header ids); header only
 *         treeType: avro-generic      # optional; pin the flavor; absent: the single loaded compiler per raw type
 *         avroMaxDecodedItems: 1000000 # optional; bound on declared array/map elements (0 disables)
 * }</pre>
 * <p>Ids carried in a header are signed big-endian integers of {@code idBytes} width and are sign-extended where
 * narrower than a long; they must fit a signed 32-bit int to be resolvable by the registry client — an 8-byte id
 * beyond int32 fails permanently naming the header. Confluent Platform 8.1.1+'s 16-byte schema GUID headers are a
 * different framing family and are deliberately not served here (the registry resolves those through a different
 * API).</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = Deframe.Config.class)
public final class Deframe implements PayloadTransformService<Deframe.Config> {

    /** Bound on declared array/map elements an Avro payload may carry (default {@code 1_000_000}; {@code 0} disables). */
    private static final long DEFAULT_AVRO_MAX_ITEMS = 1_000_000;

    /**
     * Configuration for the plugin.
     * @param service the name of the {@code SchemaRegistryClientFactory} named service (required)
     * @param framing the framing family — {@code confluent} or {@code header} (required)
     * @param idHeader the header carrying the schema id — required for {@code framing: header}, rejected for
     *        {@code framing: confluent}
     * @param idBytes the identity width for {@code framing: header} — {@code 4} (default) or {@code 8}; rejected
     *        for {@code framing: confluent} (the magic-byte id is always 4 bytes)
     * @param treeType optional tree-type token pinning the flavor (matched case-insensitively, e.g.
     *        {@code avro-generic}, {@code jackson2}); absent: exactly one loaded compiler per raw type required
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements an {@code AVRO} payload may
     *        declare at the head (default {@code 1000000}; {@code 0} disables). The walk itself allocates nothing;
     *        the bound is what stops a tiny payload declaring an unbounded number of zero-byte elements
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String framing,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String idHeader,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer idBytes,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String treeType,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer avroMaxDecodedItems) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (service != null) {
                service = service.trim();
                if (service.isEmpty()) {
                    throw new PluginConfigurationException("service must not be blank");
                }
            }
            if (framing != null) {
                framing = framing.trim().toLowerCase(java.util.Locale.ROOT);
                if (framing.isEmpty()) {
                    throw new PluginConfigurationException("framing must be configured, 'confluent' or 'header'");
                }
            }
            if (idHeader != null) {
                idHeader = idHeader.trim();
                if (idHeader.isEmpty()) {
                    throw new PluginConfigurationException("idHeader must not be blank");
                }
            }
            if (idBytes != null && idBytes != HeaderFraming.INT32_BYTES && idBytes != HeaderFraming.INT64_BYTES) {
                throw new PluginConfigurationException(
                        "idBytes must be 4 (Confluent-style) or 8 (Apicurio-native-style); was " + idBytes);
            }
            if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
            }
            treeType = FramingSupport.treeTypeToken(treeType);
        }
    }

    /**
     * Creates the plugin.
     */
    public Deframe() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        if (config.service() == null) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service to resolve ids against");
        }
        if (config.framing() == null) {
            throw new PluginConfigurationException(
                    "framing must be configured, 'confluent' (magic byte) or 'header' (id in a record header)");
        }
        String family = FramingSupport.framingToken(config.framing());
        String idHeader = requireIdHeader(family, config.idHeader());
        int idBytes = requireIdBytes(family, config.idBytes());
        long avroMaxItems = config.avroMaxDecodedItems() != null
                ? config.avroMaxDecodedItems().longValue()
                : DEFAULT_AVRO_MAX_ITEMS;

        final SchemaRegistryClient client;
        try {
            client = context.serviceClient(SchemaRegistryClient.class, config.service());
        }
        catch (PluginConfigurationException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "could not obtain the schema registry service '" + config.service() + "': " + e, e);
        }
        if (client == null) {
            throw new PluginConfigurationException(
                    "the schema registry service '" + config.service() + "' resolved to null");
        }
        List<SchemaCompiler> loaded = client.compilers().all();
        FramingSupport.requireAnyCompilers(loaded);
        FramingSupport.checkPinAtStartup(config.treeType(), loaded);
        return new DeframeTransform(client, family, idHeader, idBytes, config.treeType(), avroMaxItems);
    }

    private static @edu.umd.cs.findbugs.annotations.Nullable String requireIdHeader(String family,
                                                                                    @edu.umd.cs.findbugs.annotations.Nullable String idHeader) {
        if (FramingSupport.HEADER.equals(family)) {
            if (idHeader == null) {
                throw new PluginConfigurationException(
                        "idHeader must be configured for framing: header (e.g. __value_schema_id for a value, "
                                + "__key_schema_id for a key); Deframe does not guess which member it serves");
            }
            return idHeader;
        }
        if (idHeader != null) {
            throw new PluginConfigurationException(
                    "idHeader is only meaningful for framing: header; the confluent framing carries the schema id "
                            + "inside the member's bytes");
        }
        return null;
    }

    private static int requireIdBytes(String family, Integer idBytes) {
        if (FramingSupport.HEADER.equals(family)) {
            return idBytes == null ? HeaderFraming.INT32_BYTES : idBytes;
        }
        if (idBytes != null) {
            throw new PluginConfigurationException(
                    "idBytes is only meaningful for framing: header; the confluent framing carries a signed int32 id");
        }
        return HeaderFraming.INT32_BYTES;
    }

    private static final class DeframeTransform implements PayloadTransform {

        private final SchemaRegistryClient client;
        private final String family;
        private final String idHeader;
        private final int idBytes;
        /** The pinned flavor token, or null for single-loaded-compiler-per-raw-type. */
        @edu.umd.cs.findbugs.annotations.Nullable
        private final String treeTypePin;
        private final long avroMaxItems;
        /** Bounded cache of per-(shell class, id) shells; creation is a cheap wrapper, kept to flatten tag allocation. */
        private final FramingSupport.ShellLru shells = new FramingSupport.ShellLru();

        private DeframeTransform(SchemaRegistryClient client, String family, String idHeader, int idBytes,
                                 @edu.umd.cs.findbugs.annotations.Nullable String treeTypePin, long avroMaxItems) {
            this.client = client;
            this.family = family;
            this.idHeader = idHeader;
            this.idBytes = idBytes;
            this.treeTypePin = treeTypePin;
            this.avroMaxItems = avroMaxItems;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no framing, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a conformant payload for any schema; fail closed
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("empty", "/", "zero bytes is not a conformant payload"))));
            }
            // byte-carrying member: the bytes are valid only for the duration of this invocation and must not
            // escape to another thread, so the frame is read synchronously and the fetch is awaited on the
            // returned stage — records referencing one uncached id are coalesced onto a single fetch
            final long schemaId;
            final int prefix;
            if (FramingSupport.CONFLUENT.equals(family)) {
                final ConfluentFraming.Frame frame;
                try {
                    frame = ConfluentFraming.require(member.bytes());
                }
                catch (PermanentTransformException e) {
                    // framing absence is a payload problem, not a registry problem
                    return CompletableFuture.failedFuture(e);
                }
                schemaId = frame.schemaId();
                prefix = ConfluentFraming.HEADER_BYTES;
            }
            else {
                HeaderView header = firstOccurrence(context.headers(), idHeader);
                if (header == null) {
                    return CompletableFuture.failedFuture(new PermanentTransformException(
                            "header '" + idHeader + "' is absent; the framing carries the record's schema id in it"));
                }
                try {
                    schemaId = HeaderFraming.read(header.value(), idHeader, idBytes);
                }
                catch (PermanentTransformException e) {
                    return CompletableFuture.failedFuture(e);
                }
                prefix = 0;
            }
            if (schemaId < Integer.MIN_VALUE || schemaId > Integer.MAX_VALUE) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "schema id " + schemaId + " does not fit a signed 32-bit content id; the registry client "
                                + "resolves int ids"));
            }
            ByteBuffer memberBytes = member.bytes();
            ByteBuffer unframed = FramingSupport.unframed(memberBytes, prefix);
            long id = schemaId;
            return client.schemaForIdAsync((int) id).thenApply(entry -> deframed(entry, unframed, member, memberBytes, id));
        }

        /** The first occurrence of the header wins (duplicates are left on the wire, rewritten at the boundary). */
        private static @edu.umd.cs.findbugs.annotations.Nullable HeaderView firstOccurrence(List<HeaderView> headers,
                                                                                            String name) {
            for (HeaderView header : headers) {
                if (header.name().equals(name)) {
                    return header;
                }
            }
            return null;
        }

        private Result<Payload> deframed(SchemaEntry entry, ByteBuffer unframed, Payload member,
                                         ByteBuffer memberBytes, long schemaId) {
            String rawType = entry.rawSchemaType();
            if (FramingSupport.RAW_AVRO.equals(rawType.trim().toUpperCase(java.util.Locale.ROOT))) {
                return deframedAvro(entry, unframed, memberBytes, schemaId);
            }
            if (FramingSupport.RAW_JSON.equals(rawType.trim().toUpperCase(java.util.Locale.ROOT))) {
                return deframedJson(entry, member, memberBytes, schemaId);
            }
            throw new PermanentTransformException("no framing shell for raw schema type '" + rawType + "'");
        }

        private Result<Payload> deframedAvro(SchemaEntry entry, ByteBuffer unframed, ByteBuffer memberBytes,
                                             long schemaId) {
            String rawType = entry.rawSchemaType();
            TreeType flavor = selectFlavor(entry, rawType);
            AvroSchemaParser artifact = entry.compiledAs(AvroSchemaParser.class, flavor);
            Map<String, Long> limits = Map.of("avro.maxDeclaredItems", avroMaxItems, "avro.preFlightWalk", 1L);
            Result<Object> parsed = artifact.parse(unframed, new ParseOptions(1, limits));
            if (parsed instanceof Result.Problems<?> problems) {
                // non-conformance is data — a permanent failure, never poisoning any registry cache entry
                throw new SchemaConformanceException(problems.problems());
            }
            if (!(parsed instanceof Result.Value<?> value)) {
                throw new PermanentTransformException("the AVRO artifact returned a result a parser never produces");
            }
            Schema schema = artifact.schema();
            PayloadCodec<Object> shell = shellObject(schemaId, FramingSupport.RAW_AVRO, "binary", schema);
            Payload payload = Payload.Tree.of(shell, value.root(), memberBytes,
                    entry.schemaId(), entry.rawSchemaType(), entry);
            return Result.value(payload);
        }

        private Result<Payload> deframedJson(SchemaEntry entry, Payload member, ByteBuffer memberBytes,
                                             long schemaId) {
            String rawType = entry.rawSchemaType();
            selectFlavor(entry, rawType); // fail closed on an ambiguous/unpinnable JSON raw type, same as AVRO
            PayloadCodec<JsonNode> shell = shellJson(schemaId);
            final JsonNode tree;
            try {
                tree = shell.read(member.bytes());
            }
            catch (RuntimeException e) {
                throw new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "payload is not JSON")));
            }
            Payload payload = Payload.Tree.of(shell, tree, memberBytes,
                    entry.schemaId(), entry.rawSchemaType(), entry);
            return Result.value(payload);
        }

        @SuppressWarnings("unchecked")
        private PayloadCodec<Object> shellObject(long schemaId, String rawType, String encoding, Schema schema) {
            return (PayloadCodec<Object>) FramingSupport.shellCached(shells, family, rawType, encoding,
                    schemaId, idHeader, idBytes, schema);
        }

        @SuppressWarnings("unchecked")
        private PayloadCodec<JsonNode> shellJson(long schemaId) {
            return (PayloadCodec<JsonNode>) FramingSupport.shellCached(shells, family, FramingSupport.RAW_JSON,
                    "strict", schemaId, idHeader, idBytes, null);
        }

        private TreeType selectFlavor(SchemaEntry entry, String rawType) {
            List<SchemaCompiler> loaded = client.compilers().forRawType(rawType);
            return FramingSupport.selectTreeType(treeTypePin, loaded, rawType);
        }
    }
}
