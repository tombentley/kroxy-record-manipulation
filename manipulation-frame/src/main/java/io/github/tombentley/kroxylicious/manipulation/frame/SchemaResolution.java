/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.HeaderFraming;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.FileSchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The resolve head of a payload pipeline: attaches the schema identity to every member, once, at the head —
 * and does <em>no</em> parsing. The member bytes pass through verbatim (framed mode: stripped of the framing
 * prefix); the fetched (or configure-time-compiled) entry rides the payload as its resolved schema, so every
 * step behind this one — the readers, the validators, the writers — never touches the registry.
 *
 * <p>Two configuration shapes, exactly one required:</p>
 * <ul>
 *   <li><b>Framed/registry</b> — {@code framing: confluent | header} (+ {@code service:} and, for
 *   {@code header}, {@code idHeader}/{@code idBytes}). Per member: read the id from the frame (magic byte) or
 *   the header (first occurrence wins), fetch the compiled entry (coalesced, compile at fetch, poison- and
 *   negative-cached, exactly as before), attach it. A malformed/absent frame ⇒ permanent, the same
 *   {@code PermanentTransformException} semantics as before; an unknown id ⇒ permanent (negative-cached); a
 *   registry transport failure ⇒ temporary (retriable).</li>
 *   <li><b>Configured schema</b> — {@code schema:} block, no framing anywhere. Two sources, exactly one:
 *     <ul>
 *       <li>{@code file:} (+ {@code rawType:} + {@code compiler:}) — the file is read and compiled at
 *       <em>configure time</em>; identity is {@link FileSchemaId} (a content hash of the document, never the
 *       path). Any fault — missing, unreadable, oversize, unknown compiler, raw-type/compiler mismatch,
 *       uncompilable — fails startup; local files admit no excuse.</li>
 *       <li>{@code service:} (+ {@code contentId:}) — a registry reference, probed at configure time: a
 *       permanent fault (unknown id, broken or uncompilable schema) fails configuration; a transport fault
 *       (unreachable, 5xx, probe timeout) degrades to record-time fetch with a warning, so a registry outage
 *       at proxy startup never stops the proxy. At record time the entry is resolved by id, coalesced and
 *       cached by the shared client — one fetch per id per cache lifetime, like every framed member.</li>
 *     </ul>
 *   Members produce a pre-parse {@code Payload.SchemaTagged} with the configured schema attached; the wire
 *   bytes pass through verbatim. No registry is named anywhere in the file mode; in the reference mode the
 *   registry is named once, here, at the head — never on any downstream step.</li>
 * </ul>
 *
 * <p>Both shapes case-split {@link Payload.Null} through reference-identical and fail {@link Payload.Empty}
 * permanently. A member that already carries an identity (a {@code SchemaTagged} or {@code Tree} — a resolving
 * step configured ahead of this one) fails permanently naming the case: this step belongs at the head of the
 * pipeline. The step only ever accepts the member as it arrives from the wire — {@code Payload.Bytes}.</p>
 *
 * <p>For the in-band ({@code confluent}) framing the framing re-emits through the carried codec at the boundary
 * and no descriptor rides the payload ({@code framing() == null}). For the out-of-band ({@code header}) framing a
 * descriptor rides the payload — the header name, the identity width and the wire encoding — so the boundary's
 * header rewrite re-emits the carried id uniformly across duplicate occurrences, never re-injecting a removed
 * header; the header itself is left on the wire untouched by this step.</p>
 *
 * <p>A member's wire encoding (Avro binary vs Avro JSON, above all) is a reader concern — configure it on the
 * reader step (e.g. {@code ReadAvro{encoding}}), not here; members pass through verbatim. Framed members carry
 * their encoding from the framing family (Avro binary, JSON strict), as before.</p>
 *
 * <p>Failure semantics are unchanged from the fused head: framing absent/malformed ⇒ permanent; an id the
 * registry does not know ⇒ permanent; a registry transport failure ⇒ temporary; an empty member ⇒ permanent
 * (not conformant for any schema); a member that already carries an identity ⇒ permanent (mis-wired pipeline).
 * File-mode conformance is the compiler's compile verdict, not a parse — there is nothing to parse yet. Failure
 * messages carry code + locator only, never payload content or schema text.</p>
 *
 * <p>Configuration (framed — the common case):</p>
 * <pre>{@code
 * - plugin: SchemaResolution
 *   config:
 *     framing: confluent           # required; confluent | header
 *     service: registry            # required; name of the SchemaRegistryClientFactory named service
 *     idHeader: __value_schema_id  # required for framing: header; rejected for framing: confluent
 *     idBytes: 4                   # optional; 4 (default) | 8 (Apicurio-native header ids); header only
 * }</pre>
 * <p>Configuration (configured schema — no framing anywhere):</p>
 * <pre>{@code
 * # schema from a file — compiled at configure time, a registryless pipeline:
 *     schema: { file: /etc/kroxylicious/orders.avsc, rawType: AVRO, compiler: AvroSchemaCompiler, encoding: binary }
 * # schema by registry reference — probed at configure time, resolved by id at record time:
 *     schema: { service: registry, contentId: 1234 }
 * }</pre>
 * <p>Ids carried in a header are signed big-endian integers of {@code idBytes} width and are sign-extended
 * where narrower than a long; they must fit a signed 32-bit int to be resolvable by the registry client — an
 * 8-byte id beyond int32 fails permanently naming the header. The file-mode schema document is bounded
 * (at most {@value #MAX_SCHEMA_FILE_BYTES} bytes, read once at configure time).</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = SchemaResolution.Config.class)
public final class SchemaResolution implements PayloadTransformService<SchemaResolution.Config> {

    /** Bound on the size of a configured schema file — read once, at configure time; local files admit no excuse. */
    static final long MAX_SCHEMA_FILE_BYTES = 8L * 1024 * 1024;

    /** Bound on the wait for the configure-time probe of a registry reference. */
    private static final long PROBE_TIMEOUT_SECONDS = 60;

    private static final Logger LOG = LoggerFactory.getLogger(SchemaResolution.class);

    private static final java.util.regex.Pattern RAW_SCHEMA_TYPE = java.util.regex.Pattern.compile("[A-Za-z0-9._-]+");

    /**
     * Configuration for the plugin.
     * @param framing the framing family — {@code confluent} or {@code header}; required for the framed shape,
     *        forbidden together with {@code schema}
     * @param service the name of the {@code SchemaRegistryClientFactory} named service the frames resolve
     *        against — required for the framed shape, forbidden together with {@code schema}
     * @param idHeader the header carrying the schema id — required for {@code framing: header}, rejected for
     *        {@code framing: confluent} and for the configured shape
     * @param idBytes the identity width for {@code framing: header} — {@code 4} (default) or {@code 8}; rejected
     *        for {@code framing: confluent} and for the configured shape
     * @param schema the configured-schema shape — exactly one of {@code framing} or {@code schema} is required
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String framing,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String idHeader,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer idBytes,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Schema schema) {

        /**
         * The configured-schema shape — a schema attached by configuration rather than read from a frame.
         * Exactly one source is required: {@code file} (+ {@code rawType} + {@code compiler}), or
         * {@code service} + {@code contentId}.
         * @param file the path of the schema document — read once at configure time (never at record time)
         * @param rawType the raw schema type token for the file's document (e.g. {@code AVRO}, {@code JSON});
         *        required for {@code file}, forbidden with {@code service}
         * @param compiler the plugin implementation name of the schema compiler for the document
         *        (e.g. {@code AvroSchemaCompiler}, {@code JsonSchemaCompiler}) — required for {@code file},
         *        forbidden with {@code service}
         * @param service the name of the {@code SchemaRegistryClientFactory} named service the reference resolves
         *        against — required with {@code contentId}, forbidden with {@code file}
         * @param contentId the registry content id to resolve — required with {@code service}, forbidden with
         *        {@code file}
         */
        public record Schema(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String file,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String rawType,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String compiler,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer contentId) {

            /** Normalises and validates the members at binding time. */
            public Schema {
                file = blankToNull(file, "file");
                rawType = normaliseRawType(rawType);
                compiler = blankToNull(compiler, "compiler");
                service = blankToNull(service, "schema.service");
                if (contentId != null && contentId < 0) {
                    throw new PluginConfigurationException(
                            "contentId must not be negative; was " + contentId);
                }
                boolean fileSource = file != null;
                boolean refSource = service != null || contentId != null;
                if (fileSource && refSource) {
                    throw new PluginConfigurationException(
                            "schema: exactly one source is required — 'file' (+ rawType + compiler) or "
                                    + "'service' + 'contentId'; not both");
                }
                if (!fileSource && !refSource) {
                    throw new PluginConfigurationException(
                            "schema: exactly one source is required — 'file' (+ rawType + compiler) or "
                                    + "'service' + 'contentId'");
                }
                if (fileSource) {
                    if (rawType == null) {
                        throw new PluginConfigurationException(
                                "schema.file requires rawType (e.g. AVRO or JSON) — the file compiler cannot guess it");
                    }
                    if (compiler == null) {
                        throw new PluginConfigurationException(
                                "schema.file requires compiler — the plugin implementation name of the schema "
                                        + "compiler for this document (e.g. AvroSchemaCompiler, JsonSchemaCompiler)");
                    }
                }
                else {
                    // the registry-reference source
                    if (service == null || contentId == null) {
                        throw new PluginConfigurationException(
                                "schema: 'service' and 'contentId' are required together — a registry reference "
                                        + "resolves one id of one registry");
                    }
                    if (rawType != null) {
                        throw new PluginConfigurationException(
                                "schema.rawType is only meaningful with schema.file — a registry reference takes "
                                        + "the raw type from the registry's response");
                    }
                    if (compiler != null) {
                        throw new PluginConfigurationException(
                                "schema.compiler is only meaningful with schema.file — a registry reference compiles "
                                        + "with the compilers the named registry service has loaded");
                    }
                }
            }

            private static @edu.umd.cs.findbugs.annotations.Nullable String blankToNull(
                                                                                        @edu.umd.cs.findbugs.annotations.Nullable String value, String what) {
                if (value == null) {
                    return null;
                }
                String trimmed = value.trim();
                if (trimmed.isEmpty()) {
                    throw new PluginConfigurationException(what + " must not be blank");
                }
                return trimmed;
            }

            private static @edu.umd.cs.findbugs.annotations.Nullable String normaliseRawType(
                                                                                             @edu.umd.cs.findbugs.annotations.Nullable String rawType) {
                if (rawType == null) {
                    return null;
                }
                String trimmed = rawType.trim();
                if (trimmed.isEmpty()) {
                    throw new PluginConfigurationException("schema.rawType must not be blank");
                }
                if (!RAW_SCHEMA_TYPE.matcher(trimmed).matches()) {
                    throw new PluginConfigurationException(
                            "schema.rawType must be a printable open token (letters, digits, '.', '-', '_'), was: '"
                                    + trimmed + "'");
                }
                return trimmed;
            }
        }

        /** Normalises and validates the members at binding time. */
        public Config {
            framing = blankToNull(framing, "framing");
            service = blankToNull(service, "service");
            idHeader = blankToNull(idHeader, "idHeader");
            if (idBytes != null && idBytes != HeaderFraming.INT32_BYTES && idBytes != HeaderFraming.INT64_BYTES) {
                throw new PluginConfigurationException(
                        "idBytes must be 4 (Confluent-style) or 8 (Apicurio-native-style); was " + idBytes);
            }
            if (framing != null) {
                framing = framing.toLowerCase(java.util.Locale.ROOT);
            }
            boolean framedShape = framing != null;
            if (framedShape && schema != null) {
                throw new PluginConfigurationException(
                        "framing and schema are mutually exclusive — a framed member's identity travels in its "
                                + "frame; a configured schema attaches by configuration. Pick one shape");
            }
            if (!framedShape && schema == null) {
                throw new PluginConfigurationException(
                        "exactly one shape is required — 'framing' (+ service) for framed members, or 'schema' "
                                + "for a schema attached by configuration");
            }
            if (schema != null) {
                if (service != null) {
                    throw new PluginConfigurationException(
                            "service is only meaningful for a framed configuration — the configured-schema shape "
                                    + "names its registry inside 'schema' (schema.service)");
                }
                if (idHeader != null || idBytes != null) {
                    throw new PluginConfigurationException(
                            "idHeader/idBytes are only meaningful for framing: header — a configured schema has no frame");
                }
            }
        }

        private static @edu.umd.cs.findbugs.annotations.Nullable String blankToNull(
                                                                                    @edu.umd.cs.findbugs.annotations.Nullable String value, String what) {
            if (value == null) {
                return null;
            }
            String trimmed = value.trim();
            if (trimmed.isEmpty()) {
                throw new PluginConfigurationException(what + " must not be blank");
            }
            return trimmed;
        }
    }

    /**
     * Creates the plugin.
     */
    public SchemaResolution() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        if (config.schema() != null) {
            return configureConfiguredShape(config.schema(), context);
        }
        String family = FramingSupport.framingToken(config.framing());
        String idHeader = FramingSupport.requireIdHeader(family, config.idHeader());
        int idBytes = FramingSupport.requireIdBytes(family, config.idBytes());
        SchemaRegistryClient client = obtainClient(context, config.service(),
                "the framed configuration resolves ids against it");
        FramingSupport.requireAnyCompilers(client.compilers().all());
        return new FramedTransform(client, family, idHeader, idBytes);
    }

    private static SchemaRegistryClient obtainClient(PayloadInitializationContext context,
                                                     @edu.umd.cs.findbugs.annotations.Nullable String service,
                                                     String why) {
        if (service == null) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service " + why);
        }
        final SchemaRegistryClient client;
        try {
            client = context.serviceClient(SchemaRegistryClient.class, service);
        }
        catch (PluginConfigurationException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "could not obtain the schema registry service '" + service + "': " + e, e);
        }
        if (client == null) {
            throw new PluginConfigurationException(
                    "the schema registry service '" + service + "' resolved to null");
        }
        return client;
    }

    // --- the configured-schema shape ---

    private static PayloadTransform configureConfiguredShape(Config.Schema schema, PayloadInitializationContext context) {
        if (schema.file() != null) {
            return configureFileShape(schema, context);
        }
        return configureRegistryRefShape(schema, context);
    }

    @SuppressFBWarnings("RCN_REDUNDANT_NULLCHECK_OF_NONNULL_VALUE") // compilers can and do return null at runtime; fail with a legible message, not an NPE deep inside configure
    private static PayloadTransform configureFileShape(Config.Schema schema, PayloadInitializationContext context) {
        String path = schema.file();
        byte[] document = readSchemaFile(path);
        String sha256Hex = sha256Hex(document);
        String rawType = schema.rawType();
        SchemaId id = new FileSchemaId(rawType, sha256Hex);
        String compilerName = schema.compiler();
        final SchemaCompiler compiler;
        try {
            compiler = context.pluginInstance(SchemaCompiler.class, compilerName);
        }
        catch (PluginConfigurationException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "schema: unknown compiler '" + compilerName + "' — name a loaded schema compiler's plugin "
                            + "implementation (e.g. AvroSchemaCompiler, JsonSchemaCompiler)",
                    e);
        }
        if (compiler == null) {
            throw new PluginConfigurationException(
                    "schema: unknown compiler '" + compilerName + "' — name a loaded schema compiler's plugin "
                            + "implementation (e.g. AvroSchemaCompiler, JsonSchemaCompiler)");
        }
        String compilerType = compiler.rawSchemaType();
        if (compilerType == null || !compilerType.trim().equalsIgnoreCase(rawType)) {
            throw new PluginConfigurationException(
                    "schema: compiler '" + compilerName + "' is of raw type '" + compilerType
                            + "', not '" + rawType + "' — the file and its compiler must agree on the raw type");
        }
        final Object artifact;
        String schemaText = new String(document, StandardCharsets.UTF_8);
        try {
            artifact = compiler.compile(id, schemaText);
        }
        catch (RuntimeException | StackOverflowError e) {
            // a local file the Proxy User named is trusted, but it must still compile — fail startup, never the first record
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is not compilable as raw type " + rawType + " by compiler '"
                            + compilerName + "': " + e.getMessage(),
                    e);
        }
        Objects.requireNonNull(artifact, "the schema compiler returned a null artifact");
        SchemaEntry entry = SchemaEntry.of(id, rawType, Map.of(compiler.treeType(), artifact), Map.of());
        return new ConfiguredTransform(entry);
    }

    private static PayloadTransform configureRegistryRefShape(Config.Schema schema, PayloadInitializationContext context) {
        String service = schema.service();
        int contentId = schema.contentId();
        SchemaRegistryClient client = obtainClient(context, service,
                "the configured registry reference resolves contentId " + contentId + " against it");
        FramingSupport.requireAnyCompilers(client.compilers().all());
        // configure-time probe: a permanent fault fails startup; a transport fault degrades to record-time fetch
        probe(client, service, contentId);
        return new RegistryRefTransform(client, contentId);
    }

    private static void probe(SchemaRegistryClient client, String service, int contentId) {
        final CompletableFuture<SchemaEntry> stage;
        try {
            stage = client.schemaForIdAsync(contentId);
        }
        catch (RuntimeException e) {
            // the client itself refused — treat as transport: the registry may be blipping at startup
            LOG.warn("schema: registry reference contentId {} in service '{}' could not be probed at configure time "
                    + "({}); degrading to record-time fetch", contentId, service, e.toString());
            return;
        }
        try {
            stage.toCompletableFuture().get(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        catch (java.util.concurrent.ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof TemporaryTransformException) {
                LOG.warn("schema: registry reference contentId {} in service '{}' is not resolvable at configure time "
                        + "({}); degrading to record-time fetch — the registry may be unavailable at startup",
                        contentId, service, cause.toString());
                return;
            }
            // permanent (unknown id, uncompilable schema, …) or typeless — either way the proxy must not start half-configured
            String detail = cause == null ? String.valueOf(e) : cause.getMessage();
            throw new PluginConfigurationException(
                    "schema: registry reference contentId " + contentId + " in service '" + service
                            + "' is not resolvable: " + detail,
                    cause instanceof RuntimeException runtime ? runtime : e);
        }
        catch (java.util.concurrent.TimeoutException e) {
            LOG.warn("schema: registry reference contentId {} in service '{}' did not answer the configure-time "
                    + "probe within {}s; degrading to record-time fetch",
                    contentId, service, PROBE_TIMEOUT_SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PluginConfigurationException(
                    "schema: interrupted while probing registry reference contentId " + contentId
                            + " in service '" + service + "'",
                    e);
        }
    }

    private static byte[] readSchemaFile(String path) {
        final Path file;
        final BasicFileAttributes attrs;
        try {
            file = Path.of(path);
            attrs = Files.readAttributes(file, BasicFileAttributes.class);
        }
        catch (java.io.IOException | RuntimeException e) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is not readable: " + e.getMessage(), e);
        }
        if (!attrs.isRegularFile()) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is not a regular file");
        }
        if (attrs.size() > MAX_SCHEMA_FILE_BYTES) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is larger than the " + MAX_SCHEMA_FILE_BYTES
                            + "-byte bound for a configured schema document");
        }
        final byte[] bytes;
        try (var in = Files.newInputStream(file)) {
            bytes = in.readNBytes((int) MAX_SCHEMA_FILE_BYTES + 1);
        }
        catch (java.io.IOException | RuntimeException e) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is not readable: " + e.getMessage(), e);
        }
        if (bytes.length > MAX_SCHEMA_FILE_BYTES) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is larger than the " + MAX_SCHEMA_FILE_BYTES
                            + "-byte bound for a configured schema document");
        }
        if (bytes.length == 0) {
            throw new PluginConfigurationException(
                    "schema: file '" + path + "' is empty — a zero-byte schema document compiles to nothing");
        }
        return bytes;
    }

    private static String sha256Hex(byte[] bytes) {
        final MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("the JVM provides SHA-256", e);
        }
        byte[] hash = digest.digest(bytes);
        StringBuilder hex = new StringBuilder(hash.length * 2);
        for (byte b : hash) {
            // Character.forDigit with radix 16 yields lower-case hex
            hex.append(Character.forDigit((b >>> 4) & 0xF, 16));
            hex.append(Character.forDigit(b & 0xF, 16));
        }
        return hex.toString();
    }

    // --- the transforms ---

    /**
     * The shared case-split: {@code Null} passes reference-identical; {@code Empty} fails permanently;
     * anything already carrying an identity — a {@code SchemaTagged} or a {@code Tree} — fails permanently
     * naming the case, because this step belongs at the head of the pipeline. Returns {@code null} for a
     * wire-shape member ({@code Payload.Bytes}) that should proceed.
     */
    private static @edu.umd.cs.findbugs.annotations.Nullable CompletionStage<Result<Payload>> nonWireMember(Payload member) {
        if (member instanceof Payload.Null) {
            return CompletableFuture.completedFuture(Result.value(member));
        }
        if (member instanceof Payload.Empty) {
            return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                    new ValidationProblem("empty", "/", "zero bytes is not a conformant payload"))));
        }
        if (member instanceof Payload.Bytes) {
            return null;
        }
        return CompletableFuture.failedFuture(new PermanentTransformException(
                "member arrives as a resolved payload (" + member.getClass().getSimpleName()
                        + ") — SchemaResolution attaches the identity and belongs at the head of the pipeline; "
                        + "an already-resolved member means another resolving step is configured ahead of this one"));
    }

    /** Shared tail every shape funnels through — attach, never parse. */
    private static Result<Payload> tagged(SchemaEntry entry, ByteBuffer payloadBytes, ByteBuffer memberBytes,
                                          @edu.umd.cs.findbugs.annotations.Nullable Framing framing) {
        return Result.value(Payload.SchemaTagged.of(entry.schemaId(), entry.rawSchemaType(), entry,
                payloadBytes, memberBytes, framing));
    }

    private static final class FramedTransform implements PayloadTransform {

        private final SchemaRegistryClient client;
        private final String family;
        @edu.umd.cs.findbugs.annotations.Nullable
        private final String idHeader;
        private final int idBytes;

        private FramedTransform(SchemaRegistryClient client, String family,
                                @edu.umd.cs.findbugs.annotations.Nullable String idHeader, int idBytes) {
            this.client = client;
            this.family = family;
            this.idHeader = idHeader;
            this.idBytes = idBytes;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            CompletionStage<Result<Payload>> nonWire = nonWireMember(member);
            if (nonWire != null) {
                return nonWire;
            }
            // wire-shape member: read the frame synchronously (the bytes are valid for the duration of this
            // invocation only), then the fetch is awaited on the returned stage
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
                String headerName = Objects.requireNonNull(idHeader); // non-null for the header family by configuration check
                HeaderView header = FramingSupport.firstOccurrence(context.headers(), headerName);
                if (header == null) {
                    return CompletableFuture.failedFuture(new PermanentTransformException(
                            "header '" + headerName + "' is absent; the framing carries the record's schema id in it"));
                }
                try {
                    schemaId = HeaderFraming.read(header.value(), headerName, idBytes);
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
            return client.schemaForIdAsync((int) id).thenApply(entry -> tagged(entry, unframed, memberBytes,
                    FramingSupport.HEADER.equals(family)
                            ? new HeaderFrameDescriptor(Objects.requireNonNull(idHeader), idBytes,
                                    FramingSupport.defaultEncoding(entry.rawSchemaType()))
                            : null));
        }
    }

    private static final class ConfiguredTransform implements PayloadTransform {

        private final SchemaEntry entry;

        private ConfiguredTransform(SchemaEntry entry) {
            this.entry = entry;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            CompletionStage<Result<Payload>> nonWire = nonWireMember(member);
            if (nonWire != null) {
                return nonWire;
            }
            ByteBuffer memberBytes = member.bytes();
            // configured wire bytes pass through verbatim — payloadBytes == memberBytes, no framing, ever
            return CompletableFuture.completedFuture(tagged(entry, memberBytes, memberBytes, null));
        }
    }

    private static final class RegistryRefTransform implements PayloadTransform {

        private final SchemaRegistryClient client;
        private final int contentId;

        private RegistryRefTransform(SchemaRegistryClient client, int contentId) {
            this.client = client;
            this.contentId = contentId;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            CompletionStage<Result<Payload>> nonWire = nonWireMember(member);
            if (nonWire != null) {
                return nonWire;
            }
            ByteBuffer memberBytes = member.bytes();
            return client.schemaForIdAsync(contentId).thenApply(
                    entry -> tagged(entry, memberBytes, memberBytes, null));
        }
    }
}
