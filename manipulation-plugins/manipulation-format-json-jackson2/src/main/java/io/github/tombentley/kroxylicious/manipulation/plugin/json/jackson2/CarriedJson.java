/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2;

import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.TreeType;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * The shared carried-entry check for the payload-scope JSON plugins that consume a <em>carried</em> JSON
 * member — a {@code Payload.Tree} produced by a read step ({@code ReadJson}): the tree those plugins operate
 * on is the one the read step decoded, reached through {@code Payload#tree()}, so there is nothing to re-parse
 * and nothing to re-fetch.
 *
 * <p>One service, kept in one place so the plugins cannot drift apart:
 * {@link #carriedEntry(Payload, String)} — the case-split on the member's carried identity and the coherence
 * checks on it; and {@link #singleJsonArtifact(SchemaEntry)} — the one JSON artifact an entry carries, for the
 * best-effort framed-schema warnings.</p>
 *
 * <p>A member carrying no identity at all is not a defect: a schemaless pipeline ({@code ReadJson} at the head,
 * no resolving step anywhere) produces a {@code Tree} with {@code resolvedSchema() == null}, and the member is
 * accepted as JSON — provided the raw-type token, when one rides the member, is JSON. Returning null in that
 * case is not a failure; it is the schemaless shape, and the caller's framed-schema analysis (when any) is
 * simply skipped for it.</p>
 *
 * <p>The member is expected to be a {@code Payload.Tree} whose carried tree the caller has already checked is a
 * Jackson {@code JsonNode}; the case-split on the {@code Payload} member type ({@code Null}, {@code Empty},
 * {@code SchemaTagged}, {@code Bytes}) is the caller's job, as is the tree check.</p>
 */
public final class CarriedJson {

    private CarriedJson() {
    }

    /**
     * The carried entry of a JSON {@code Tree} member, coherence-checked — or null when the member carries
     * no identity (a schemaless pipeline with {@code ReadJson} ahead) and its raw type, if any, is JSON.
     * @param member the member (never null)
     * @param what names the consuming plugin in the raw-type failure messages, e.g.
     *        {@code "this plugin masks JSON members only"}
     * @return the carried entry, or null when the member carries no identity
     * @throws PermanentTransformException when the member carries a resolved schema that is not a manipulation
     *         {@code SchemaEntry}, an identity disagreeing with the entry, a raw type on the member that is
     *         not JSON (no resolved schema present), a raw-type disagreement between member and entry, or an
     *         entry of a raw type other than JSON
     */
    public static @Nullable SchemaEntry carriedEntry(Payload member, String what) {
        Object resolved = member.resolvedSchema();
        @Nullable
        String rawType = member.rawSchemaType();
        if (resolved == null) {
            if (rawType != null && !"JSON".equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException(
                        "the member carries a raw schema type '" + bounded(rawType)
                                + "' but no resolved schema — " + what);
            }
            return null;
        }
        if (!(resolved instanceof SchemaEntry entry)) {
            throw new PermanentTransformException(
                    "member carries a resolved schema of type " + resolved.getClass().getSimpleName()
                            + ", not a manipulation SchemaEntry — this step consumes the artifact the "
                            + "built-in JSON compiler produces");
        }
        @Nullable
        SchemaId carried = member.schemaId();
        if (carried != null && !carried.equals(entry.schemaId())) {
            throw new PermanentTransformException(
                    "the member's carried identity disagrees with its carried entry (" + carried
                            + " vs " + entry.schemaId() + ") — the resolving step carried an incoherent pair");
        }
        if (rawType != null && !rawType.trim().equalsIgnoreCase(entry.rawSchemaType())) {
            throw new PermanentTransformException(
                    "the member's carried raw type ('" + bounded(rawType) + "') disagrees with its carried "
                            + "entry's ('" + bounded(entry.rawSchemaType()) + "') — the resolving step carried an "
                            + "incoherent pair");
        }
        if (!"JSON".equalsIgnoreCase(entry.rawSchemaType().trim())) {
            throw new PermanentTransformException(
                    "the carried entry is of raw schema type '" + bounded(entry.rawSchemaType())
                            + "' — " + what);
        }
        return entry;
    }

    /**
     * The JSON artifact the entry carries when exactly one flavor yields one; null otherwise (the caller's
     * best-effort analysis is skipped — a poisoned or ambiguous artifact never fails the member). Any flavor
     * whose compilation throws is skipped; if more than one JSON flavor compiles, the artifact is ambiguous and
     * null is returned.
     * @param entry the carried entry (never null)
     * @return the single JSON artifact, or null when none or more than one
     */
    public static @Nullable JsonSchemaParser singleJsonArtifact(SchemaEntry entry) {
        JsonSchemaParser found = null;
        for (TreeType flavor : entry.flavors()) {
            final JsonSchemaParser artifact;
            try {
                artifact = entry.compiledAs(JsonSchemaParser.class, flavor);
            }
            catch (RuntimeException | StackOverflowError e) {
                continue;
            }
            if (found != null) {
                return null; // more than one JSON artifact — ambiguous, no analysis
            }
            found = artifact;
        }
        return found;
    }

    private static String bounded(String value) {
        int limit = 64;
        return value.length() <= limit ? value : value.substring(0, limit) + "…";
    }
}
