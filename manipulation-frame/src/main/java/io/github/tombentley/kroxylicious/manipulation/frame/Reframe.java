/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.avro.Schema;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;

/**
 * The explicit re-framing capability: re-tags a deframed member for a target schema id, under the same family and
 * (optionally a different) encoding. Where {@link Deframe} is the head of the pipeline, {@code Reframe} is the one
 * step that changes the member's <em>target</em> — everything else behind the head is framing-free and identity-
 * preserving. The typical use is a registry migration ("this topic is validating against the new schema now") or
 * an encoding migration (an Avro member produced as binary, needed as Avro JSON downstream).
 *
 * <p>What changes and what does not: the payload's carried identity becomes {@code targetId} (or the carried id
 * when {@code targetId} is absent), and the boundary re-encode wraps the output in the framing for the new id —
 * for {@code framing: header} the record header is rewritten at the write-back with the new encoded id (or left
 * absent if some step removed it), exactly as for a deframed-but-unedited member whose id changed. The datum is
 * not converted; {@code AVRO} and {@code JSON} members are not bridged (see the module non-goals), and changing
 * the schema's <em>content</em> with the same encoding is what {@code targetId} is for.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Reframe
 *       config:
 *         service: registry   # required; the registry the target id lives in — usually the same one
 *         targetId: 1234      # optional; absent = keep the carried id
 *         encoding: binary    # optional; Avro: binary | json; JSON Schema: strict (the default — absent)
 * }</pre>
 * <p>Incoherent configurations fail startup where possible (unknown {@code encoding} token, unknown pinned
 * {@code treeType}), otherwise at record time with a permanent failure naming the problem — registry failures
 * keep the usual split: an id the registry does not know is permanent; a registry transport failure is temporary
 * (retriable). A member that carries no framing descriptor (not produced by {@code Deframe}) fails permanently
 * naming the missing step. A {@code targetId} equal to the carried id with the same encoding is a passthrough:
 * the member transits reference-identical.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = Reframe.Config.class)
public final class Reframe implements PayloadTransformService<Reframe.Config> {

    /**
     * Configuration for the plugin.
     * @param service the name of the {@code SchemaRegistryClientFactory} named service the target id lives in
     *        (required)
     * @param targetId optional target schema id; absent = keep the carried id
     * @param encoding optional encoding token — {@code binary} or {@code json} for AVRO, {@code strict} for JSON
     *        Schema; absent = keep the carried member's encoding
     * @param treeType optional tree-type token pinning the flavor of the target artifact (matched
     *        case-insensitively, e.g. {@code avro-generic}, {@code jackson2}); absent: exactly one loaded compiler
     *        per raw type required
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long targetId,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String encoding,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String treeType) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (service != null) {
                service = service.trim();
                if (service.isEmpty()) {
                    throw new PluginConfigurationException("service must not be blank");
                }
            }
            if (targetId != null && targetId < 0) {
                throw new PluginConfigurationException("targetId must not be negative; was " + targetId);
            }
            encoding = FramingSupport.encodingToken(encoding);
            treeType = FramingSupport.treeTypeToken(treeType);
        }
    }

    /**
     * Creates the plugin.
     */
    public Reframe() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        if (config.service() == null) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service the target id lives in");
        }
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
        List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers().all();
        FramingSupport.requireAnyCompilers(loaded);
        FramingSupport.checkPinAtStartup(config.treeType(), loaded);
        return new ReframeTransform(client, config);
    }

    private static final class ReframeTransform implements PayloadTransform {

        private final SchemaRegistryClient client;
        private final Config config;
        /** Bounded cache of per-(family, raw type, encoding, id) shells; keeps tag allocation flat on the record path. */
        private final FramingSupport.ShellLru shells = new FramingSupport.ShellLru();

        private ReframeTransform(SchemaRegistryClient client, Config config) {
            this.client = client;
            this.config = config;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null || member instanceof Payload.Empty) {
                // absent is absent; zero bytes is not ours to reject — Deframe/Validate enforce conformance
                return CompletableFuture.completedFuture(Result.value(member));
            }
            // byte-carrying member that carries a framing descriptor: a deframed member produced by Deframe
            // (or an equivalent resolving step) ahead of this one
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carriedId0 = member.schemaId();
            @edu.umd.cs.findbugs.annotations.Nullable
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (carriedId0 == null || framing == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no framing descriptor; re-framing requires a deframed member (prepend Deframe)"));
            }
            final int carriedId;
            if (carriedId0 instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId contentId) {
                carriedId = contentId.value();
            }
            else if (carriedId0 instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32 globalId) {
                carriedId = globalId.value();
            }
            else {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "the member carries a non-registry schema identity (" + carriedId0.getClass().getSimpleName()
                                + "); Reframe re-frames registry content ids only"));
            }
            long targetId = config.targetId() != null ? config.targetId() : carriedId;
            if (targetId > Integer.MAX_VALUE || targetId < Integer.MIN_VALUE) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "targetId " + targetId + " does not fit a signed 32-bit content id; the registry client "
                                + "resolves int ids"));
            }
            String carriedEncoding = framing.encoding();
            String carriedRawType = rawTypeOf(carriedEncoding);
            if (carriedRawType == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "cannot infer the carried format from framing encoding '" + carriedEncoding
                                + "'; expected binary, json or strict"));
            }
            String encoding = config.encoding() != null ? config.encoding() : carriedEncoding;
            // the target entry is always fetched; the carried entry is fetched too when they differ and the
            // carried schema is needed to build the read shell (AVRO) — usually a cache hit, coalesced at the client
            long carriedIdLong = carriedId;
            CompletableFuture<SchemaEntry> targetFetch = client.schemaForIdAsync((int) targetId);
            CompletableFuture<SchemaEntry> carriedFetch = FramingSupport.RAW_AVRO.equals(carriedRawType) && targetId != carriedIdLong
                    ? client.schemaForIdAsync(carriedId)
                    : targetFetch;
            return carriedFetch.thenCombine(targetFetch, (carried, target) -> reframe(carried, target, carriedIdLong, targetId, carriedEncoding, carriedRawType, encoding,
                    member, context));
        }

        private Result<Payload> reframe(SchemaEntry carried, SchemaEntry target, long carriedId, long targetId,
                                        String carriedEncoding, String carriedRawType, String encoding,
                                        Payload member, PayloadContext context) {
            String targetRawType = target.rawSchemaType();
            String rawType = targetRawType.trim().toUpperCase(java.util.Locale.ROOT);
            if (!FramingSupport.RAW_AVRO.equals(rawType) && !FramingSupport.RAW_JSON.equals(rawType)) {
                throw new PermanentTransformException(
                        "no framing shell for raw schema type '" + targetRawType + "'");
            }
            if (!rawType.equals(carriedRawType)) {
                throw new PermanentTransformException(
                        "re-framing from " + carriedRawType + " to " + rawType
                                + " is not supported; the datum is not converted");
            }
            if (!FramingSupport.encodingSupported(rawType, encoding)) {
                throw new PermanentTransformException(
                        "encoding '" + encoding + "' is not supported for " + rawType
                                + " (expected " + (FramingSupport.RAW_AVRO.equals(rawType) ? "binary or json" : "strict") + ")");
            }
            if (targetId == carriedId && encoding.equals(carriedEncoding)) {
                // a no-op re-frame: same id, same encoding — the member transits reference-identical
                return Result.value(member);
            }
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            String family = framing.family();
            String headerName = framing.header();
            int idBytes = framing.idBytes();
            boolean avro = FramingSupport.RAW_AVRO.equals(rawType);
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers().forRawType(targetRawType);
            TreeType flavor = FramingSupport.selectTreeType(config.treeType(), loaded, targetRawType);
            Schema targetSchema = avro ? target.compiledAs(AvroSchemaParser.class, flavor).schema() : null;
            Schema carriedSchema = avro ? carried.compiledAs(AvroSchemaParser.class, flavor).schema() : null;
            PayloadCodec<Object> targetShell = (PayloadCodec<Object>) FramingSupport.shellCached(
                    shells, family, rawType, encoding, targetId, headerName, idBytes, targetSchema);
            PayloadCodec<Object> carriedShell = (PayloadCodec<Object>) FramingSupport.shellCached(
                    shells, family, rawType, carriedEncoding, carriedId, headerName, idBytes, carriedSchema);
            // read the tree through a carried-compatible shell: tag reuse returns the carried tree without
            // re-parsing; a new target id re-encodes + parses once through it
            Object tree = context.read(member, carriedShell);
            // the target entry rides the payload from here on — resolved, typed and carried as one unit
            Payload payload = Payload.Tree.of(targetShell, tree, null,
                    target.schemaId(), target.rawSchemaType(), target);
            return Result.value(payload);
        }

        private @edu.umd.cs.findbugs.annotations.Nullable String rawTypeOf(String encoding) {
            return switch (encoding) {
                case "binary", "json" -> FramingSupport.RAW_AVRO;
                case "strict" -> FramingSupport.RAW_JSON;
                default -> null;
            };
        }
    }
}
