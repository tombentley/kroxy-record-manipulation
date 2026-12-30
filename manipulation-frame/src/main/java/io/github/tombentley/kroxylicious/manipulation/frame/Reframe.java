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
 * The slim re-framing capability: re-tags a member a resolving step has seen, for a target schema id, under the
 * same framing family and (optionally) a different encoding. Where {@code SchemaResolution} is the head of the
 * pipeline, {@code Reframe} is the one step that changes what a member is <em>targeting</em> — everything behind
 * the head is framing-free and identity-preserving. The typical use is a registry migration ("this topic
 * validates against the id the schema was pre-registered under") or, rarely, an encoding migration when a
 * per-format writer is not at hand.
 *
 * <p>What changes and what does not: the payload's carried identity becomes the target id (or the carried id
 * when {@code targetId} is absent), and the boundary re-frames for the new id — for {@code framing: header} the
 * record header is rewritten at the write-back with the new encoded id (or left absent if some step removed it),
 * exactly as for an unedited member whose id changed. The datum itself is never converted; {@code AVRO} and
 * {@code JSON} members are not bridged, and switching the schema's <em>content</em> is what {@code targetId}
 * exists for.</p>
 *
 * <p>Two modes, selected by whether {@code targetService} is configured:</p>
 * <ul>
 *   <li><b>No registry I/O (default)</b> — {@code targetService} absent. The member is re-tagged in place: the
 *   carried entry rides on under the new id, and the datum is not re-read. This is the shape of a registry
 *   migration against a pre-registered, content-identical schema — the operator asserts the target id refers to
 *   the same schema document, and the proxy takes that on trust exactly as it takes the rest of the
 *   configuration. No registry is named anywhere, so this mode works for a registryless pipeline whose only
 *   registry coupling is the framing itself.</li>
 *   <li><b>Adopt the target entry</b> — {@code targetService: <name>}. At record time the target entry is
 *   resolved by id from the named registry (coalesced, cached and negative-cached by the shared client, exactly
 *   as at the head), and the member re-tags with it — id <em>and</em> entry together, so the carried pair is
 *   never torn. The member is re-encoded from its tree under the target schema at the boundary; the target must
 *   therefore be able to encode the carried datum (in practice: content-identical, or an evolution both
 *   directions of which encode the datum) — an incompatible target fails permanently. An id the target registry
 *   does not know is permanent; a transport failure is temporary, retriable. This mode is the sanctioned
 *   exception to "the registry is only named on the head": it exists for the migration case, it is explicit in
 *   the configuration, and it never re-registers anything (registration is an operator/CI concern, not a
 *   record-time one).</li>
 * </ul>
 *
 * <p>The target id binds as a JSON number and is deliberately not narrowed at binding time. The <em>carried</em>
 * member's framing decides what can be minted: the in-scope framing families carry signed 32-bit registry
 * content ids on the wire (magic-byte int32; header ids of 4 bytes, and of 8 bytes sign-extended from a signed
 * int32 — wider ids fail permanently at the resolving head, and no id type for them exists), and the typed
 * identity this module mints is a signed 32-bit {@code ContentId}/{@code GlobalId32}. A {@code targetId} outside
 * the signed 32-bit range fails permanently at record time, naming the range — the binding itself is left wide
 * so a wider id type can land without a configuration-surface change.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue
 *     via:
 *       plugin: Reframe
 *       config:
 *         targetId: 1234        # optional; absent = keep the carried id
 *         encoding: binary      # optional; Avro: binary | json; JSON Schema: strict; absent = keep the carried encoding
 *         targetService: registry  # optional; absent = no registry I/O — the carried entry rides under the new id
 * }</pre>
 * <p>Failure semantics, case by case: a member that carries no schema identity fails permanently naming the
 * resolving step. A pre-parse member (a {@code SchemaTagged} ahead of the read step) fails permanently naming
 * the missing read step — this step never parses. A resolved but unframed member fails permanently naming that
 * there is no framing to re-emit and that encoding changes on unframed members are the writers' job
 * ({@code WriteAvro}/{@code WriteJson}). A member whose framing family this step does not know, or whose carried
 * id is not a registry content id (e.g. a file-configured schema), fails permanently naming it — re-framing
 * re-targets registry content ids only. A {@code targetId} equal to the carried id with the carried encoding is a
 * passthrough: the member transits reference-identical (when {@code targetService} is configured the target
 * entry is fetched first — an unknown target id fails permanently rather than silently passing through). A
 * member of raw type {@code AVRO} whose target entry's raw type differs re-frames never: cross-format
 * re-framing is not supported — the datum is not converted. All of these fail permanently naming the problem.
 * The configured transform is thread-safe.</p>
 */
@Plugin(configType = Reframe.Config.class)
public final class Reframe implements PayloadTransformService<Reframe.Config> {

    /**
     * Configuration for the plugin.
     * @param targetId the target schema id (a JSON number; must fit a signed 32-bit int — see the class
     *        javadoc for why the binding is not narrowed); absent = keep the carried id
     * @param encoding the target encoding — {@code binary} or {@code json} for AVRO, {@code strict} for JSON
     *        Schema; absent = keep the carried encoding
     * @param targetService the name of the {@code SchemaRegistryClientFactory} named service the target id
     *        lives in; absent = no registry I/O — the carried entry rides on under the new id
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long targetId,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String encoding,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String targetService) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (targetService != null) {
                targetService = targetService.trim();
                if (targetService.isEmpty()) {
                    throw new PluginConfigurationException("targetService must not be blank");
                }
            }
            if (targetId != null && targetId < 0) {
                throw new PluginConfigurationException("targetId must not be negative; was " + targetId);
            }
            // beyond non-negativity the binding stays wide — the signed-32 range is enforced at record time,
            // against the member's framing, so a wider id type can land without a configuration-surface change
            encoding = FramingSupport.encodingToken(encoding);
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
        final SchemaRegistryClient client;
        if (config.targetService() != null) {
            try {
                client = context.serviceClient(SchemaRegistryClient.class, config.targetService());
            }
            catch (PluginConfigurationException e) {
                throw e;
            }
            catch (RuntimeException e) {
                throw new PluginConfigurationException(
                        "could not obtain the schema registry service '" + config.targetService() + "': " + e, e);
            }
            if (client == null) {
                throw new PluginConfigurationException(
                        "the schema registry service '" + config.targetService() + "' resolved to null");
            }
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers().all();
            FramingSupport.requireAnyCompilers(loaded);
        }
        else {
            client = null;
        }
        return new ReframeTransform(client, config);
    }

    private static final class ReframeTransform implements PayloadTransform {

        /** Absent when no target service is configured — the no-registry-I/O mode. */
        @edu.umd.cs.findbugs.annotations.Nullable
        private final SchemaRegistryClient client;
        private final Config config;
        /** Bounded cache of per-(family, raw type, encoding, id) shells; keeps tag allocation flat on the record path. */
        private final FramingSupport.ShellLru shells = new FramingSupport.ShellLru();

        private ReframeTransform(@edu.umd.cs.findbugs.annotations.Nullable SchemaRegistryClient client, Config config) {
            this.client = client;
            this.config = config;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null || member instanceof Payload.Empty) {
                // absent is absent; zero bytes is not ours to reject — the reader steps enforce conformance
                return CompletableFuture.completedFuture(Result.value(member));
            }
            // byte-carrying member a resolving step produced ahead of this one
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carriedId = member.schemaId();
            if (carriedId == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no schema identity; re-framing requires a resolved member (prepend SchemaResolution)"));
            }
            if (member.tree() == null) {
                // the member is pre-parse (ahead of the read step) — this step never parses; fail before any fetch
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no tree — a read step is not configured ahead of Reframe; prepend the "
                                + "reader for its raw type (ReadAvro / ReadJson)"));
            }
            @edu.umd.cs.findbugs.annotations.Nullable
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing == null) {
                // an unframed member has no framing to re-emit; introducing one is not this step's job
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no framing — an unframed member has nothing to re-frame; changing the "
                                + "encoding of an unframed member is WriteAvro's job"));
            }
            String family = framing.family();
            if (!FramingSupport.CONFLUENT.equals(family) && !FramingSupport.HEADER.equals(family)) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "no re-framing shell for framing family '" + family
                                + "'; this writer supports the header framing and the confluent magic-byte framing only"));
            }
            final int carriedIdValue;
            if (carriedId instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId contentId) {
                carriedIdValue = contentId.value();
            }
            else if (carriedId instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32 globalId) {
                carriedIdValue = globalId.value();
            }
            else {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "the member carries a non-registry schema identity (" + carriedId.getClass().getSimpleName()
                                + "); Reframe re-frames registry content ids only"));
            }
            long targetId = config.targetId() != null ? config.targetId() : carriedIdValue;
            if (targetId < Integer.MIN_VALUE || targetId > Integer.MAX_VALUE) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "targetId " + targetId + " does not fit a signed 32-bit registry content id; the typed "
                                + "identity this module mints (ContentId/GlobalId32) carries a signed int32"));
            }
            String carriedEncoding = framing.encoding();
            String encoding = config.encoding() != null ? config.encoding() : carriedEncoding;
            String carriedRawType = rawTypeOf(carriedEncoding);
            if (carriedRawType == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "cannot infer the carried format from framing encoding '" + carriedEncoding
                                + "'; expected binary, json or strict"));
            }
            if (!FramingSupport.encodingSupported(carriedRawType, encoding)) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "encoding '" + encoding + "' is not supported for " + carriedRawType
                                + " (expected " + (FramingSupport.RAW_AVRO.equals(carriedRawType) ? "binary or json" : "strict") + ")"));
            }
            if (targetId == carriedIdValue && encoding.equals(carriedEncoding) && client == null) {
                // a no-op re-frame and no target registry named — the member transits reference-identical
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (client == null) {
                // no registry I/O — the carried entry rides under the new id (the operator asserts the
                // pre-registered target id refers to the same schema document)
                try {
                    return CompletableFuture.completedFuture(reframe(member, null, carriedIdValue, (int) targetId,
                            carriedEncoding, carriedRawType, encoding));
                }
                catch (PermanentTransformException e) {
                    return CompletableFuture.failedFuture(e);
                }
                catch (RuntimeException | StackOverflowError e) {
                    // a defect or a broken descriptor — a permanent failure with a static message, never payload text
                    return CompletableFuture.failedFuture(new PermanentTransformException(
                            "payload failed to re-encode (the writer shell could not be built)", e));
                }
            }
            final int carriedIdInt = carriedIdValue;
            return client.schemaForIdAsync((int) targetId)
                    .thenApply(target -> reframe(member, target, carriedIdInt, (int) targetId,
                            carriedEncoding, carriedRawType, encoding));
        }

        private Result<Payload> reframe(Payload member, @edu.umd.cs.findbugs.annotations.Nullable SchemaEntry target, int carriedId,
                                        int targetId, String carriedEncoding, String carriedRawType, String encoding) {
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            String family = framing.family();
            String headerName = framing.header();
            int idBytes = framing.idBytes();
            boolean avro = FramingSupport.RAW_AVRO.equals(carriedRawType);
            Object resolved = member.resolvedSchema();
            if (!(resolved instanceof SchemaEntry entry)) {
                throw new PermanentTransformException(
                        "member carries a schema id but no resolved schema entry — the resolving step attached "
                                + "an id without its entry; prepend SchemaResolution");
            }
            final SchemaEntry targetEntry;
            if (target == null) {
                targetEntry = entry; // the carried entry rides on under the new id — no registry I/O
            }
            else {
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
                targetEntry = target;
            }
            Schema targetSchema = avro
                    ? targetEntry.compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE).schema()
                    : null;
            PayloadCodec<Object> targetShell = (PayloadCodec<Object>) FramingSupport.shellCached(
                    shells, family, carriedRawType, encoding, targetId, headerName, idBytes, targetSchema);
            // the identity triple rides the payload as one unit — the target entry rides with the target id
            Object carriedTree = Objects.requireNonNull(member.tree(), "tree checked before re-framing");
            Payload payload = Payload.Tree.of(targetShell, carriedTree, null,
                    targetIdOf(carriedId, targetId, member), targetEntry.rawSchemaType(), targetEntry);
            return Result.value(payload);
        }

        /** The typed identity for the target id — the same kind as the carried one. */
        private static io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId targetIdOf(int carriedId, int targetId, Payload member) {
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carried = member.schemaId();
            if (carriedId == targetId) {
                return carried;
            }
            if (carried instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32) {
                return new io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32(targetId);
            }
            return new io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId(targetId);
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
