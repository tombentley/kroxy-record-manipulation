/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import io.kroxylicious.proxy.plugin.Plugin;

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
 * The JSON arm of the write stage. JSON has one encoding (RFC 8259, the strict lens of {@link JsonCodec}), so
 * this step carries no knobs in v1 — it is the canonical re-encoder: a member that arrives carrying a
 * {@code Payload.Tree} leaves tagged with the canonical writer for its framing, and the boundary re-encodes the
 * tree through it. The carried identity ({@code schemaId()}, raw type and resolved schema) rides the tree
 * verbatim, never retargeted — JSON members keep exactly the identity they arrived with; this step never touches
 * the registry.
 *
 * <p>Two shapes transit:</p>
 * <ul>
 *   <li><b>Framed members</b> — every framing descriptor reports its encoding, and JSON's is always
 *   {@code strict}, which is this step's canonical encoding: the carried encoding is observable and equal, so the
 *   member transits <em>reference-identical</em> — framing, id and retained original bytes untouched, an unedited
 *   member re-emits byte-for-byte. (Re-tagging would produce a tag-equal shell, so there is nothing to fix.)</li>
 *   <li><b>Unframed members</b> — the carried encoding is not observable through the payload contract, so the
 *   member is re-tagged with the shared bare {@link JsonCodec}: the boundary re-encodes the tree canonically
 *   (whitespace and layout are normalised), the retained original bytes are dropped, and the tag stays
 *   {@code (JsonCodec.class, null)} — downstream steps reuse the tree without re-parsing. An unedited unframed
 *   member does <em>not</em> re-emit verbatim once this step is configured; that is the step's point.</li>
 * </ul>
 *
 * <p>The full case-split of the member:</p>
 * <ul>
 *   <li>{@code Payload.Null} passes through reference-identical, uninspected;</li>
 *   <li>{@code Payload.Empty} — zero bytes is not a JSON document — fails permanently, exactly as a reader would;</li>
 *   <li>{@code Payload.Bytes} / {@code Payload.SchemaTagged} — a read step is not configured — fails permanently
 *       naming it (prepend {@code SchemaResolution} — or not, for a schemaless pipeline — and {@code ReadJson});</li>
 *   <li>{@code Payload.Tree} of a raw type other than {@code JSON} — fails permanently naming it (a tree with no
 *       identity — a schemaless member — is accepted);</li>
 *   <li>{@code Payload.Tree} whose framing family this step does not know, or a framed member whose identity is
 *       not a registry content id — fails permanently naming it.</li>
 * </ul>
 *
 * <p>No terminal write step is required: an unconfigured boundary encodes via the carried codec, and an edited
 * member is re-encoded once, memoized, at most once. This step exists so a pipeline can normalise JSON at a
 * chosen point (and as the seam for a future writer configuration). The configured transform is thread-safe.</p>
 *
 * <p>Failure messages carry code + locator only, never payload content.</p>
 */
@Plugin(configType = WriteJson.Config.class)
public final class WriteJson implements PayloadTransformService<WriteJson.Config> {

    private static final int MAX_RAW_TYPE_IN_MESSAGE = 64;

    /**
     * Configuration for the plugin. No knobs in v1 — the canonical strict mapper is the only encoder; an
     * unrecognised key fails binding (the proxy's binding mapper rejects unknown properties for records).
     */
    public record Config() {}

    /**
     * Creates the plugin.
     */
    public WriteJson() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        // one member-independent writer, shared by every member of this configuration — never built per member
        return new WriteTransform(new JsonCodec());
    }

    private static final class WriteTransform implements PayloadTransform {

        private final JsonCodec bareCodec;

        private WriteTransform(JsonCodec bareCodec) {
            this.bareCodec = bareCodec;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent is absent — nothing to write
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a JSON document; fail closed
                return CompletableFuture.failedFuture(conformanceProblem());
            }
            if (!(member instanceof Payload.Tree tree)) {
                return CompletableFuture.failedFuture(notTree(member));
            }
            try {
                return CompletableFuture.completedFuture(write(tree));
            }
            catch (PermanentTransformException e) {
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
                                + "SchemaResolution (manipulation-frame) — or not, for a schemaless pipeline — and "
                                + "ReadJson to the pipeline");
            }
            return new PermanentTransformException(
                    "member arrives as a " + member.getClass().getSimpleName() + " payload — WriteJson writes "
                            + "Tree members and belongs behind ReadJson");
        }

        private Result<Payload> write(Payload.Tree member) {
            String rawType = member.rawSchemaType();
            if (rawType != null && !"JSON".equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException(
                        "raw schema type '" + bounded(rawType) + "' is not JSON; WriteJson writes JSON members only");
            }
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing != null && "strict".equalsIgnoreCase(framing.encoding())) {
                // the carried encoding is observable and already canonical — a no-op; the member transits
                // reference-identical and a retained original (if any) re-emits verbatim
                return Result.value(member);
            }
            PayloadCodec<com.fasterxml.jackson.databind.JsonNode> shell = shellFor(framing, member.schemaId());
            // the identity triple rides verbatim — id, raw type and resolved schema are never retargeted;
            // the retained original is dropped: an unframed member's carried encoding is not observable
            Object carriedTree = member.tree();
            if (!(carriedTree instanceof com.fasterxml.jackson.databind.JsonNode jsonTree)) {
                // only a JSON reader produces JsonNode trees; anything else is not this step's to write
                throw new PermanentTransformException(
                        "the carried tree is not a Jackson JsonNode — this member was not produced by a JSON reader");
            }
            Payload payload = Payload.Tree.of(shell, jsonTree, null,
                    member.schemaId(), member.rawSchemaType(), member.resolvedSchema());
            return Result.value(payload);
        }

        private PayloadCodec<com.fasterxml.jackson.databind.JsonNode> shellFor(
                                                                               @Nullable io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing,
                                                                               @Nullable SchemaId schemaId) {
            if (framing == null) {
                // unframed member — the shared bare codec needs no registry id
                return bareCodec;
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
                return new ConfluentJsonCodec(registryId);
            }
            if ("header".equals(family)) {
                if (header == null) {
                    throw new PermanentTransformException(
                            "framing descriptor 'header' carries no header — this writer supports the "
                                    + "header framing and the confluent magic-byte framing only");
                }
                return new HeaderJsonCodec(registryId, header, framing.idBytes());
            }
            throw new PermanentTransformException(
                    "no writer shell for raw schema type 'JSON' under framing family '" + bounded(family)
                            + "'; this writer supports the header framing and the confluent magic-byte framing only");
        }

        private static long schemaIdOf(@Nullable SchemaId schemaId) {
            // the identity is only needed for a framed shell; an unframed member never reaches a registry-typed id check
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

        private static SchemaConformanceException conformanceProblem() {
            return new SchemaConformanceException(List.of(
                    new ValidationProblem("decode", "/", "zero bytes is not a JSON document")));
        }

        private static String bounded(String token) {
            String trimmed = token.trim();
            return trimmed.length() <= MAX_RAW_TYPE_IN_MESSAGE
                    ? trimmed
                    : trimmed.substring(0, MAX_RAW_TYPE_IN_MESSAGE);
        }
    }
}
