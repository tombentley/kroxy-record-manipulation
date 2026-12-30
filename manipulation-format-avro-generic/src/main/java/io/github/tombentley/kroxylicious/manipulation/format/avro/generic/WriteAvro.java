/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.avro.generic;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.avro.Schema;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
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

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The Avro arm of the write stage: re-tags a tree an {@code AVRO} member has been read into, with the writer
 * codec selected by this plugin's configuration — {@code encoding: binary} (the default) or {@code json}. The
 * carried identity ({@code schemaId()} and the entry riding the payload) is never retargeted: the member keeps
 * exactly the identity it arrived with; only the encoding of the bytes changes. {@code WriteAvro{encoding: json}}
 * is the Avro binary→Avro-JSON encoding migration (id unchanged).
 *
 * <p>The output is a {@code Payload.Tree} tagged with the writer shell for the member's framing — the Confluent
 * shell (magic byte) for an in-band member, the header shell for an out-of-band (header-carried) identity, or the
 * framing-free inner codec for an unframed member — so the framing, where there is one, is re-emitted at the
 * boundary byte-for-byte as for a member this step never saw. The schema travels by the carried entry; the
 * writer never touches the registry, and a pipeline that configures this step names no registry for it either.</p>
 *
 * <p>Configuring the encoding the member already carries is a no-op: where the carried encoding can be observed
 * (a framed member — every framing descriptor reports its encoding) and equals the configured one, the member
 * transits reference-identical and its retained original bytes (if any) re-emit verbatim. An unframed member's
 * carried encoding cannot be observed through the payload contract, so an unframed member is always re-tagged;
 * the re-tag is tag-compatible with the usual carrier codecs, so no step re-parses, and the boundary re-encodes
 * at most once — the retained original bytes are dropped, because they may be in the wrong encoding for the
 * configured one. A tree re-tagged by this step with a different encoding is re-encoded from the tree at the
 * boundary; the datum itself is never converted.</p>
 *
 * <p>The full case-split of the member:</p>
 * <ul>
 *   <li>{@code Payload.Null} passes through reference-identical, uninspected;</li>
 *   <li>{@code Payload.Empty} — zero bytes carries no datum to write — fails permanently;</li>
 *   <li>{@code Payload.Bytes} / {@code Payload.SchemaTagged} — a read step is not configured — fails
 *       permanently naming it (prepend {@code SchemaResolution} and {@code ReadAvro});</li>
 *   <li>{@code Payload.Tree} of a raw type other than {@code AVRO}, an absent identity, or one carrying an id
 *       without its entry — fails permanently naming it;</li>
 *   <li>{@code Payload.Tree} whose entry carries no compiled {@code avro-generic} flavor — fails permanently
 *       (the writer needs the schema, not the datum).</li>
 * </ul>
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
 *           - plugin: WriteAvro
 *             config:
 *               encoding: json            # optional; binary (default) | json
 * }</pre>
 * <p>No terminal write step is required — an unconfigured boundary encodes via the carried codec, and an
 * unedited member ships its original bytes verbatim. This step exists for the encoding migration. The
 * configured transform is thread-safe.</p>
 *
 * <p>Failure messages carry code + locator only, never payload content or schema text.</p>
 */
@Plugin(configType = WriteAvro.Config.class)
public final class WriteAvro implements PayloadTransformService<WriteAvro.Config> {

    private static final int MAX_RAW_TYPE_IN_MESSAGE = 64;

    /**
     * Configuration for the plugin.
     * @param encoding the wire encoding the re-tagged member is to carry — {@code binary} (the default) or
     *        {@code json}; a token naming what the bytes should become, not what the tree is
     */
    public record Config(@JsonProperty @Nullable String encoding) {

        /** Normalises and validates the member at binding time. */
        public Config {
            encoding = normaliseEncoding(encoding);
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
                        "encoding '" + encoding + "' is not supported; expected 'binary' or 'json'");
            }
            return token;
        }
    }

    /**
     * Creates the plugin.
     */
    public WriteAvro() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        return new WriteTransform(config.encoding() != null ? config.encoding() : "binary");
    }

    private static final class WriteTransform implements PayloadTransform {

        private final String encoding;

        private WriteTransform(String encoding) {
            this.encoding = encoding;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent is absent — nothing to write
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a datum for any schema; fail closed
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "zero bytes is not a datum to write; an empty member is never produced by a correct pipeline"));
            }
            if (!(member instanceof Payload.Tree tree)) {
                return CompletableFuture.failedFuture(notTree(member));
            }
            try {
                return CompletableFuture.completedFuture(write(tree));
            }
            catch (PermanentTransformException e) {
                // includes RegistryContentException from the entry's fetch-time flavor outcomes
                return CompletableFuture.failedFuture(e);
            }
            catch (RuntimeException | StackOverflowError e) {
                // a defect or a broken plugin — a permanent failure with a static message, never payload text
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "payload failed to re-encode (the writer codec threw)", e));
            }
        }

        private static PermanentTransformException notTree(Payload member) {
            if (member instanceof Payload.Bytes) {
                return new PermanentTransformException(
                        "member arrives as a Bytes payload — a read step is not configured; prepend "
                                + "SchemaResolution (manipulation-frame) and ReadAvro to the pipeline");
            }
            return new PermanentTransformException(
                    "member arrives as a " + member.getClass().getSimpleName() + " payload — WriteAvro writes "
                            + "Tree members and belongs behind ReadAvro");
        }

        private Result<Payload> write(Payload.Tree member) {
            String rawType = member.rawSchemaType();
            if (rawType == null) {
                throw new PermanentTransformException(
                        "member carries no schema identity — a resolving step is not configured; prepend "
                                + "SchemaResolution (manipulation-frame) to the pipeline");
            }
            if (!"AVRO".equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException(
                        "raw schema type '" + bounded(rawType) + "' is not AVRO; WriteAvro writes AVRO members only");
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
                                + ", not a manipulation SchemaEntry — this writer writes the identity a "
                                + "built-in resolver attaches");
            }
            // the writer needs the schema, not the datum; a missing or failed avro-generic flavor is permanent
            Schema schema = entry.compiledAs(AvroSchemaParser.class, TreeType.AvroGeneric.INSTANCE).schema();
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing != null && encoding.equalsIgnoreCase(framing.encoding())) {
                // the carried encoding is observable and already the configured one — a no-op; the member
                // transits reference-identical and a retained original (if any) re-emits verbatim
                return Result.value(member);
            }
            PayloadCodec<Object> shell = shellFor(framing, member.schemaId(), schema);
            // the identity triple rides verbatim — id, raw type and entry are never retargeted by this step;
            // the retained original is dropped: it may be in the configured encoding's sibling encoding
            Object carriedTree = Objects.requireNonNull(member.tree(),
                    "the carried tree of a Tree member must not be null");
            Payload payload = Payload.Tree.of(shell, carriedTree, null,
                    member.schemaId(), member.rawSchemaType(), entry);
            return Result.value(payload);
        }

        private PayloadCodec<Object> shellFor(@Nullable io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing,
                                              @Nullable SchemaId schemaId, Schema schema) {
            boolean json = "json".equals(encoding);
            if (framing == null) {
                // unframed member — the bare codec needs no registry id
                return json ? new AvroJsonCodec(schema) : new AvroGenericCodec(schema);
            }
            long registryId = schemaIdOf(schemaId);
            String family = framing.family();
            String header = framing.header();
            if ("confluent".equals(family)) {
                if (header != null) {
                    throw new PermanentTransformException(
                            "framing descriptor 'confluent' carries a header '" + bounded(header)
                                    + "'; an in-band family never names one — the member is not producible by a "
                                    + "built-in reader");
                }
                return json ? new ConfluentAvroJsonCodec(registryId, schema) : new ConfluentAvroGenericCodec(registryId, schema);
            }
            if ("header".equals(family)) {
                if (header == null) {
                    throw new PermanentTransformException(
                            "framing descriptor 'header' carries no header — this writer supports the "
                                    + "header framing and the confluent magic-byte framing only");
                }
                return json
                        ? new HeaderAvroJsonCodec(registryId, schema, header, framing.idBytes())
                        : new HeaderAvroGenericCodec(registryId, schema, header, framing.idBytes());
            }
            throw new PermanentTransformException(
                    "no writer shell for raw schema type 'AVRO' under framing family '" + bounded(family)
                            + "'; this writer supports the header framing and the confluent magic-byte framing only");
        }

        private static long schemaIdOf(@Nullable SchemaId schemaId) {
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
