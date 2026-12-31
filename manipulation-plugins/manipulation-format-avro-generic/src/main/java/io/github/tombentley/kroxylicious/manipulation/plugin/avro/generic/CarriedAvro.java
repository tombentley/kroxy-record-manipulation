/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.avro.Schema;

import io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.core.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.core.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.core.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.core.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.core.schema.TreeType;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The shared entry checks for payload-scope plugins that consume a <em>carried</em> Avro member — a
 * {@code Payload.Tree} produced by a read step ({@code ReadAvro}): the write the plugins do is schema-checked
 * against the artifact the resolving step fetched, so there is nothing to re-fetch and nothing to re-parse.
 *
 * <p>Three services, kept in one place so the masking and domain-validation plugins cannot drift apart:</p>
 * <ul>
 *   <li>{@link #carriedEntry(Payload)} — the case-split and coherence checks on the member: it must be a
 *       {@code Payload.Tree} carrying the identity triple, the triple must agree with the carried
 *       {@code SchemaEntry}, and the entry must be of raw type {@code AVRO}. Anything else fails permanently
 *       with a message naming the missing step or the case.</li>
 *   <li>{@link #selectFlavor(String, Set, String)} — the flavor selection, mirroring
 *       {@code SchemaValidation}: a pin names one of the flavors the entry carries (matched case-insensitively);
 *       absent a pin, an entry carrying exactly one flavor resolves to it, more than one fails naming the
 *       candidates, none fails naming the raw type.</li>
 *   <li>{@link #requireAdmissible(AvroSchemaParser, Object, String)} — the admissibility gate for the carried
 *       datum: the artifact's tree-typed check maps anything, any exception included, to a
 *       {@code SchemaConformanceException} carrying code + locator only. This is what stops a foreign or
 *       mis-shaped tree from being walked — or mutated in place, for a masking plugin — silently.</li>
 * </ul>
 */
public final class CarriedAvro {

    private CarriedAvro() {
    }

    /**
     * The carried entry of a {@code Payload.Tree} AVRO member, coherence-checked.
     * @param member the member (never null)
     * @param what names the consuming plugin in failure messages, e.g. {@code "this plugin masks AVRO members only"}
     * @return the carried entry (never null)
     * @throws PermanentTransformException when the member is not a resolved AVRO {@code Tree}, or its identity
     *         disagrees with its entry
     */
    public static SchemaEntry carriedEntry(Payload member, String what) {
        if (!(member instanceof Payload.Tree)) {
            throw new PermanentTransformException(notATree(member, what));
        }
        Object resolved = member.resolvedSchema();
        if (resolved == null) {
            throw new PermanentTransformException(
                    "member carries a schema id but no resolved schema — a read step produced it without "
                            + "the entry the resolving step fetched; prepend SchemaResolution (manipulation-frame) "
                            + "ahead of the reader");
        }
        if (!(resolved instanceof SchemaEntry entry)) {
            throw new PermanentTransformException(
                    "member carries a resolved schema of type " + resolved.getClass().getSimpleName()
                            + ", not a manipulation SchemaEntry — this step consumes the artifact the "
                            + "built-in AVRO compiler produces");
        }
        @Nullable
        SchemaId carried = member.schemaId();
        if (carried != null && !carried.equals(entry.schemaId())) {
            throw new PermanentTransformException(
                    "the member's carried identity disagrees with its carried entry (" + carried
                            + " vs " + entry.schemaId() + ") — the resolving step carried an incoherent pair");
        }
        @Nullable
        String rawType = member.rawSchemaType();
        if (rawType != null && !rawType.trim().equalsIgnoreCase(entry.rawSchemaType())) {
            throw new PermanentTransformException(
                    "the member's carried raw type ('" + bounded(rawType) + "') disagrees with its carried "
                            + "entry's ('" + bounded(entry.rawSchemaType()) + "') — the resolving step carried an "
                            + "incoherent pair");
        }
        if (!"AVRO".equalsIgnoreCase(entry.rawSchemaType().trim())) {
            throw new PermanentTransformException("schema id " + entry.schemaId().toString()
                    + " is of raw type '" + bounded(entry.rawSchemaType(), 64)
                    + "'; " + what);
        }
        return entry;
    }

    /**
     * The flavor to consume the carried entry as: the pin when present, otherwise the entry's single flavor.
     * @param pin the {@code treeType} pin (already normalised to lower-case by the binding), or null
     * @param flavors the flavors the carried entry carries
     * @param rawType the entry's raw schema type token (for the failure message)
     * @return the selected flavor
     * @throws PermanentTransformException when the pin names no flavor, names more than one, or is absent and
     *         the entry's flavor set is empty or ambiguous
     */
    public static TreeType selectFlavor(@Nullable String pin, Set<TreeType> flavors, String rawType) {
        if (pin != null) {
            List<TreeType> matches = flavors.stream()
                    .filter(flavor -> flavor.name().equalsIgnoreCase(pin))
                    .toList();
            if (matches.size() == 1) {
                return matches.get(0);
            }
            if (matches.size() > 1) {
                throw new PermanentTransformException(
                        "treeType '" + bounded(pin) + "' matches more than one flavor carried by this member's "
                                + "entry: " + names(matches)
                                + " — tree-type tokens are unique across loaded compilers");
            }
            throw new PermanentTransformException(
                    "treeType '" + bounded(pin) + "' is not carried by this member's entry — it carries: "
                            + names(List.copyOf(flavors))
                            + " — pin one of those, or drop the pin");
        }
        if (flavors.size() == 1) {
            return flavors.iterator().next();
        }
        if (flavors.size() > 1) {
            throw new PermanentTransformException(
                    "this member's entry carries more than one flavor for raw type '" + bounded(rawType)
                            + "': " + names(new java.util.ArrayList<>(flavors))
                            + " — pin treeType to one of them, or load one compiler per raw type");
        }
        throw new PermanentTransformException(
                "this member's entry carries no flavor for raw type '" + bounded(rawType)
                        + "' — no compiler for that type was loaded at resolution time");
    }

    /**
     * The admissibility gate for the carried datum: the artifact's tree-typed check, exactly the check
     * {@code SchemaValidation} runs. A member produced by the built-in readers passes by construction; anything
     * else — a foreign tree, a mis-shaped datum — fails with a
     * {@linkplain SchemaConformanceException} carrying code + locator only, never a value.
     * @param artifact the AVRO artifact for the selected flavor
     * @param datum the carried tree (may be anything)
     * @param what names the consuming plugin in the unexpected-failure message
     * @throws SchemaConformanceException when the datum is not admissible to the schema
     * @throws PermanentTransformException when the artifact itself throws or violates its result contract
     */
    public static void requireAdmissible(AvroSchemaParser artifact, Object datum, String what) {
        final io.github.tombentley.kroxylicious.manipulation.core.payload.Result<Object> admissibility;
        try {
            admissibility = artifact.validate(datum, new ParseOptions(1, Map.of()));
        }
        catch (RuntimeException | StackOverflowError e) {
            // an artifact that throws anyway is a bug or a broken plugin — a permanent failure with a static
            // message (no payload content)
            throw new PermanentTransformException(
                    "payload failed to validate (schema compiler's artifact threw): " + what, e);
        }
        if (admissibility instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.Result.Problems<?> problems) {
            throw new SchemaConformanceException(problems.problems());
        }
        if (!(admissibility instanceof io.github.tombentley.kroxylicious.manipulation.core.payload.Result.Value<?>)) {
            // an artifact violating its contract (Result.Clear, or null) — a permanent failure, static message
            throw new PermanentTransformException(
                    "the AVRO artifact returned a result a validator never produces: " + what);
        }
    }

    /**
     * The shell to tag a re-encoded AVRO tree with: the framing-aware shell of {@code outputEncoding} for the
     * member's carried framing (a registry content id is required — a framed member's id travels in the
     * framing), or the bare codec of {@code outputEncoding} for an unframed member (no registry id
     * involved).
     * @param framing the member's out-of-band/in-band framing descriptor, or null for an unframed member
     * @param schemaId the identity riding the member — used only for a framed shell
     * @param schema the writer schema to construct the inner codec with
     * @param outputEncoding the encoding the shell must write — {@code binary} or {@code json}
     * @return the shell
     * @throws PermanentTransformException when a framed member's identity is not a registry content id, the
     *         family is not one the built-in shells serve, or {@code outputEncoding} is neither
     *         {@code binary} nor {@code json}
     */
    public static PayloadCodec<Object> shellFor(@Nullable Framing framing, @Nullable SchemaId schemaId,
                                                Schema schema, String outputEncoding) {
        final boolean json;
        if ("json".equalsIgnoreCase(outputEncoding)) {
            json = true;
        }
        else if ("binary".equalsIgnoreCase(outputEncoding)) {
            json = false;
        }
        else {
            throw new PermanentTransformException(
                    "output encoding '" + bounded(outputEncoding) + "' is neither 'binary' nor 'json'");
        }
        if (framing == null) {
            // unframed member — the bare codec needs no registry id
            return json ? new AvroJsonCodec(schema) : new AvroGenericCodec(schema);
        }
        long id = registryId(schemaId);
        String family = framing.family();
        if ("confluent".equals(family)) {
            if (framing.header() != null) {
                throw new PermanentTransformException(
                        "framing descriptor 'confluent' carries a header '" + bounded(framing.header())
                                + "'; an in-band family never names one — the member is not producible by a "
                                + "built-in reader");
            }
            return json ? new ConfluentAvroJsonCodec(id, schema) : new ConfluentAvroGenericCodec(id, schema);
        }
        if ("header".equals(family)) {
            String header = framing.header();
            if (header == null) {
                throw new PermanentTransformException(
                        "framing descriptor 'header' carries no header — this writer supports the "
                                + "header framing and the confluent magic-byte framing only");
            }
            return json
                    ? new HeaderAvroJsonCodec(id, schema, header, framing.idBytes())
                    : new HeaderAvroGenericCodec(id, schema, header, framing.idBytes());
        }
        throw new PermanentTransformException(
                "no shell for raw schema type 'AVRO' under framing family '" + bounded(family)
                        + "'; this writer supports the header framing and the confluent magic-byte framing only");
    }

    /**
     * The 32-bit content id of a registry-id identity, or a permanent failure naming it.
     * @param schemaId the identity riding the member
     * @return the content id
     * @throws PermanentTransformException when the identity is not a registry content id
     */
    public static long registryId(@Nullable SchemaId schemaId) {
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

    /** The message for a member that is not a {@code Tree} carrying the identity triple. */
    private static String notATree(Payload member, String what) {
        if (member instanceof Payload.Bytes) {
            return "member carries no schema identity — a resolving step is not configured; prepend "
                    + "SchemaResolution (manipulation-frame) and ReadAvro to the pipeline";
        }
        if (member instanceof Payload.SchemaTagged) {
            return "member arrives as a SchemaTagged payload — " + what + " consumes the tree a read step "
                    + "produces; configure a read step (e.g. ReadAvro) between the resolving step and this one";
        }
        return "member arrives as a " + member.getClass().getSimpleName()
                + " payload — " + what + " consumes Tree members and belongs behind ReadAvro";
    }

    private static String names(List<TreeType> flavors) {
        if (flavors.isEmpty()) {
            return "<none>";
        }
        return flavors.stream()
                .map(TreeType::name)
                .sorted()
                .collect(java.util.stream.Collectors.joining(", "));
    }

    private static String bounded(String value) {
        return bounded(value, 64);
    }

    private static String bounded(String value, int limit) {
        return value.length() <= limit ? value : value.substring(0, limit) + "…";
    }
}
