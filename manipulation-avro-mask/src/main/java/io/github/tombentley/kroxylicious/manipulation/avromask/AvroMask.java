/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.avromask;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.CarriedAvro;
import io.github.tombentley.kroxylicious.manipulation.path.avro.AvroPathBinding;
import io.github.tombentley.kroxylicious.manipulation.path.avro.AvroSchemaEnumeration;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathCompileException;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Masks selected positions of resolved Avro record members in flight, as a payload-scope step. Nest it in
 * an {@code ApplyTo} step targeting {@code recordKey} and/or {@code recordValue}, behind a {@code SchemaResolution}
 * (+ {@code ReadAvro}) step in the same pipeline. A mask is a binding {@code {path, with | withBase64}}: the path selects
 * positions in the Avro generic tree (the path-core Tier-0 grammar — {@code $}, {@code .name},
 * {@code ['name']}, {@code [n]}, {@code *}, {@code ..}), and the replacement is coerced to each selected
 * position's schema, so the member stays schema-valid by construction.
 *
 * <p>The typical use is redaction before a record leaves a trust boundary: {@code $.card.number} →
 * {@code "0000-0000-0000-0000"}, {@code $..cvv} → {@code "000"}.</p>
 *
 * <p>The member arrives resolved — the schema identity rides the payload ({@code Payload#schemaId()}) —
 * and the datum is the tree the read step decoded, reached through {@code Payload#tree()} — no re-parse, no
 * registry call, no codec reconstruction. The carried entry is authoritative: the artifact the resolving
 * step compiled rides the member and supplies the schema, an admissibility gate (the same tree-typed check
 * {@code SchemaValidation} runs — a foreign or mis-shaped tree fails with a
 * {@linkplain SchemaConformanceException} naming the locator, never a silent pass) and the poison checks.
 * Unless nothing matched, the member is written back tagged with a shell equivalent to the carried one
 * (same framing family, same schema id, same encoding — rebuilt so downstream tag reuse keeps working),
 * which re-frames at the enclosing {@code ApplyTo}'s boundary — this step never parses, produces or
 * re-applies framing itself. A member that was not resolved fails permanently naming the missing step.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em>;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not Avro — zero bytes fails with a {@linkplain SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> non-tree member fails permanently naming the missing step:
 *       {@code Payload.Bytes} — no resolving step is configured; {@code Payload.SchemaTagged} — the read step
 *       is missing (configure {@code ReadAvro} between the resolving step and this one);</li>
 *   <li>a <strong>tree</strong> member ({@code Payload.Tree}) is a resolved AVRO member, masked as
 *       above.</li>
 * </ul>
 *
 * <p><strong>No match ⇒ the member is returned reference-identical</strong> — zero encode cost, and any
 * byte-splicing the enclosing framework performs for untouched members is preserved. Untouched sibling
 * slots are never copied; matched slots are mutated in place on the owned tree (a match on the root
 * replaces the datum, which is re-encoded from the replacement).</p>
 *
 * <p><strong>Zero-candidate positions poison the artifact.</strong> At the first record under a
 * {@code (schemaId, flavor)} pair, every configured entry is checked against the compiled schema: a selector
 * that enumerates zero candidate positions (a typo'd path, a field the producer renamed) can never match any
 * record under that schema, so the artifact is <em>poisoned</em> — the first record fails permanently naming
 * the entry and the schema id, and so does every later record under the same artifact (a different artifact
 * is unaffected). Record-level absence of an optional selected position is normal and passes; the poison
 * fires only when <em>no</em> record under the schema could ever match.</p>
 *
 * <p>Masks apply in configured order; overlapping selections are last-write-wins. The member is never
 * partially masked out the door: any failure aborts the member, and a conforming member with at least one
 * matched position is re-encoded with the same schema id it arrived with (the framing id is unchanged).</p>
 *
 * <p>Failure messages name the configured path, the RFC 6901 locator and the expected type at the position —
 * never payload values.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue     # recordKey and recordValue are supported; configure one ApplyTo per member
 *     via:
 *       plugin: Chain
 *       config:
 *         steps:
 *           - plugin: SchemaResolution   # 1. framing stripped once, at the head
 *             config: { service: registry, framing: confluent }
 *           - plugin: ReadAvro           # 2. the member decoded once, at the read step
 *             config: {}
 *           - plugin: SchemaValidation   # 3. the carried tree conforms to its schema
 *             config: {}
 *           - plugin: AvroMask
 *             config:
 *               treeType: avro-generic         # optional; the flavor to walk against (default: the flavor the member's entry carries; see below)
 *               encoding: binary               # optional; the wire encoding of an UNFRAMED member (binary | json) — see below
 *               masks:                          # required, at least one entry; each entry is {path, with | withBase64}
 *                 - path: $.card.number
 *                   with: "0000-0000-0000-0000"  # the YAML literal, coerced to the position's schema
 *                 - path: $..cvv
 *                   with: "000"                 # every cvv, at any depth
 *                 - path: $.card.pan_token
 *                   withBase64: "AAECAwQFBgcICQ=="  # bytes/fixed positions; mutually exclusive with 'with'
 *                 - path: $.meta
 *                   with: { owner: "***" }      # a whole subtree, recursively coerced
 * }</pre>
 *
 * <p><strong>Replacement coercion</strong> (against the position's schema; unions try declaration-order
 * branches and the first branch the value fully coerces to wins): a JSON integer coerces to {@code int} (in
 * range) / {@code long} (in range); a JSON number coerces to {@code float} / {@code double} — never narrowing
 * to {@code int}/{@code long}; a JSON boolean coerces to {@code boolean}; a JSON string coerces to
 * {@code string} (as a {@code Utf8}), to an {@code enum} (the symbol must exist in the enum), or to a
 * {@code decimal} ({@code scale()} must fit the schema's decimal scale and the unscaled value must fit its
 * precision); {@code withBase64} coerces to {@code bytes} / {@code fixed} (length checked against the fixed
 * size) regardless of any logical type the position carries; a JSON null coerces only into a nullable
 * position; a JSON object coerces to a {@code record} (extra keys are an error, missing fields are an error —
 * no defaults are invented) or a {@code map} (recursively); a JSON array coerces to an {@code array}
 * (recursively). A coercion failure is a permanent step failure naming the path, the locator and the expected
 * type — never a value.</p>
 *
 * <p>There is no byte-path fallback anywhere in this step. A member that is not a resolved AVRO tree fails
 * permanently naming the missing step or the case; an unframed member whose positions match needs the wire
 * encoding declared with {@code encoding} (an unframed member's carried encoding is not observable through
 * the payload contract) — without it the masking fails permanently naming the key, never a silent
 * re-encode in the wrong encoding.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = AvroMask.Config.class)
public final class AvroMask implements PayloadTransformService<AvroMask.Config> {

    private static final Logger LOG = LoggerFactory.getLogger(AvroMask.class);

    /** Warn (once, at configuration time) when an entry list is past this size; no hard cap is imposed. */
    private static final int ENTRY_WARNING_THRESHOLD = 100;

    /** Bound on the distinct (schemaId, flavor) pairs whose poison verdicts are retained. */
    private static final int ARTIFACT_CACHE_ENTRIES = 256;

    /** Bound on a rendered failure detail before it is truncated. */
    private static final int DETAIL_LIMIT = 1024;

    /** Bound on a path before it is truncated with an ellipsis. */
    private static final int PATH_LIMIT = 256;

    /** Bound on a locator before it is truncated with an ellipsis. */
    private static final int LOCATOR_LIMIT = 256;

    /**
     * Configuration for the plugin.
     * @param treeType optional tree-type token pinning the AVRO flavor to mask against (matched
     *        case-insensitively against the flavors the member's entry carries, e.g. {@code avro-generic});
     *        absent: the member's entry must carry exactly one flavor — more than one fails the member
     *        permanently naming the candidates (pin to one, or load one compiler per raw type). An unknown
     *        token fails the first member, at record time, naming the token and the flavors the entry carries
     * @param encoding optional; the wire encoding of an <em>unframed</em> member this step masks — {@code binary}
     *        or {@code json}. Only consulted when the member carries no framing descriptor: a framed member's
     *        encoding is observed from the carried framing. Required in effect (not in syntax) for an unframed
     *        member whose positions match: an unframed member's carried encoding is not observable through the
     *        payload contract, and guessing would corrupt the re-encoded bytes — the masking fails permanently
     *        naming this key instead. Framed members never look at it
     * @param masks the entries (required, at least one); see the class Javadoc for the entry shape
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored masks list is a defensive unmodifiable copy made in the compact constructor")
    public record Config(@JsonProperty @Nullable String treeType,
                         @JsonProperty @Nullable String encoding,
                         @JsonProperty @Nullable List<Mask> masks) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (encoding != null) {
                encoding = encoding.trim().toLowerCase(java.util.Locale.ROOT);
                if (!encoding.equals("binary") && !encoding.equals("json")) {
                    throw new PluginConfigurationException(
                            "encoding must be 'binary' or 'json'; was '" + encoding + "'");
                }
            }
            if (treeType != null) {
                treeType = treeType.trim().toLowerCase(java.util.Locale.ROOT);
                if (treeType.isEmpty()) {
                    throw new PluginConfigurationException(
                            "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
                }
            }
            if (masks != null) {
                for (int i = 0; i < masks.size(); i++) {
                    if (masks.get(i) == null) {
                        throw new PluginConfigurationException("masks[" + i + "] must not be null");
                    }
                }
                masks = List.copyOf(masks);
            }
        }
    }

    /**
     * One configured mask entry: a path and the replacement. Exactly one of {@code with} / {@code withBase64}
     * must be present — both or neither fails configuration.
     * @param path the selector (the path-core Tier-0 grammar; compiled at startup)
     * @param with the replacement as a YAML literal, bound as a Jackson {@code JsonNode} and coerced per
     *        position schema (see the class Javadoc); an explicit YAML {@code null} is the literal for
     *        replacing with Avro null, which coerces only into nullable positions
     * @param withBase64 the replacement as a base64-encoded byte string, for {@code bytes} and {@code fixed}
     *        positions (length checked against the fixed size); decoded at startup
     */
    public record Mask(@JsonProperty @Nullable String path,
                       @JsonProperty("with") @Nullable JsonNode with,
                       @JsonProperty @Nullable String withBase64) {}

    /**
     * Creates the plugin.
     */
    public AvroMask() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        List<BoundMask> masks = bindMasks(config.masks());
        return new AvroMaskTransform(masks, config.treeType(), config.encoding());
    }

    private static List<BoundMask> bindMasks(List<Mask> entries) {
        if (entries == null) {
            throw new PluginConfigurationException(
                    "masks must be configured, at least one entry, e.g. masks: [{ path: $.card.number, "
                            + "with: \"0000-0000-0000-0000\" }]");
        }
        if (entries.isEmpty()) {
            throw new PluginConfigurationException("masks must not be empty — an entry needs a path and a replacement");
        }
        if (entries.size() > ENTRY_WARNING_THRESHOLD) {
            LOG.warn("{} masks configured; replacements are coerced at record time in configured order — "
                    + "large mask sets are the Proxy User's CPU budget", entries.size());
        }
        List<BoundMask> bound = new ArrayList<>(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            Mask entry = entries.get(i);
            String label = "masks[" + i + "]";
            if (entry == null) {
                throw new PluginConfigurationException(label + " must not be null");
            }
            if (entry.path() == null || entry.path().isBlank()) {
                throw new PluginConfigurationException(label + ".path must not be blank");
            }
            final PathProgram program;
            try {
                program = PathProgram.compile(entry.path());
            }
            catch (PathCompileException e) {
                throw new PluginConfigurationException(
                        label + ".path '" + entry.path() + "' does not compile: " + e.getMessage(), e);
            }
            boolean hasWith = entry.with() != null;
            boolean hasBase64 = entry.withBase64() != null;
            if (!hasWith && !hasBase64) {
                throw new PluginConfigurationException(
                        label + " requires exactly one of 'with' or 'withBase64' — a mask needs a replacement");
            }
            if (hasWith && hasBase64) {
                throw new PluginConfigurationException(
                        label + ": 'with' and 'withBase64' are mutually exclusive — configure exactly one replacement");
            }
            final MaskCoercion.Source source;
            if (hasWith) {
                // NullNode is a present literal: "replace with Avro null", which coerces only into nullable positions
                source = new MaskCoercion.Source.Json(entry.with());
            }
            else {
                final byte[] decoded;
                try {
                    decoded = Base64.getDecoder().decode(entry.withBase64());
                }
                catch (IllegalArgumentException e) {
                    throw new PluginConfigurationException(
                            label + ".withBase64 is not valid base64: " + e.getMessage(), e);
                }
                source = new MaskCoercion.Source.Bytes(decoded);
            }
            bound.add(new BoundMask(entry.path(), program, source));
        }
        return List.copyOf(bound);
    }

    private static String bounded(String text, int limit) {
        return text.length() <= limit ? text : text.substring(0, limit) + "…";
    }

    private static String boundedLocator(String locator) {
        return bounded(locator, LOCATOR_LIMIT);
    }

    private static String boundedPath(String path) {
        return bounded(path, PATH_LIMIT);
    }

    private static final class AvroMaskTransform implements PayloadTransform {

        private final List<BoundMask> masks;
        /** The flavor pinned by {@code treeType}, or null to use the flavor the member's entry carries. */
        @Nullable
        private final String selection;
        /** The wire encoding of an unframed member, or null to fail closed on an unframed matched member. */
        @Nullable
        private final String encoding;
        /** Bounded cache of per-(schemaId, flavor) poison verdicts. */
        private final ArtifactCache artifacts = new ArtifactCache();

        private AvroMaskTransform(List<BoundMask> masks, @Nullable String selection, @Nullable String encoding) {
            this.masks = List.copyOf(masks);
            this.selection = selection;
            this.encoding = encoding;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not Avro — fail closed, naming the zero-byte case
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "zero bytes is not an AVRO payload"))));
            }
            final Result<Payload> result;
            try {
                result = maskResolved(member);
            }
            catch (RuntimeException | StackOverflowError e) {
                // includes PermanentTransformException and SchemaConformanceException (fail closed, naming
                // the case) and any artifact defect — the enclosing ApplyTo attributes the failure to this step
                return CompletableFuture.failedFuture(e);
            }
            return CompletableFuture.completedFuture(result);
        }

        private Result<Payload> maskResolved(Payload member) {
            // the carried entry is authoritative — the artifact the resolving step compiled rides the member;
            // no re-fetch, no re-parse. Anything that is not a resolved AVRO tree fails permanently naming it.
            SchemaEntry entry = CarriedAvro.carriedEntry(member, "this plugin masks AVRO members only");
            TreeType flavor = CarriedAvro.selectFlavor(selection, entry.flavors(), entry.rawSchemaType());
            // the recorded per-flavor failure (or its absence) surfaces here, fail closed — never cached as
            // this member's outcome
            AvroSchemaParser artifact = entry.compiledAs(AvroSchemaParser.class, flavor);
            Schema schema = artifact.schema();
            Object datum = member.tree();
            if (datum == null) {
                // unreachable: carriedEntry case-splits on Tree, and Tree always carries a non-null datum
                throw new PermanentTransformException(
                        "the carried tree of a Tree member must not be null: this plugin masks the tree a "
                                + "read step produces");
            }
            // the admissibility gate — the same tree-typed check SchemaValidation runs. A foreign or
            // mis-shaped tree fails closed with code + locator only, never a silent pass (and never a
            // mask spliced into a tree this step does not understand)
            CarriedAvro.requireAdmissible(artifact, datum,
                    "this plugin masks the tree a read step produces");
            String schemaId = entry.schemaId().toString();
            rejectPoisonedMasks(entry, artifact, flavor, schemaId);
            Object current = datum;
            boolean matched = false;
            for (BoundMask mask : masks) {
                boolean[] hit = { false };
                try {
                    current = AvroPathBinding.forEachMatch(current, schema, mask.program(), match -> {
                        Schema position = (Schema) match.position();
                        final Object coerced;
                        try {
                            coerced = MaskCoercion.coerce(mask.source(), position);
                        }
                        catch (MaskCoercion.CoercionException e) {
                            // path, locator, expected type — never a value
                            throw new MaskFailure(mask.path(), match.locator(), e.expected());
                        }
                        match.replace(coerced);
                        hit[0] = true;
                    });
                }
                catch (PathTooDeepException e) {
                    throw new PermanentTransformException(
                            "the member nests deeper than the walk cap (1024 container levels)");
                }
                catch (MaskFailure failure) {
                    throw new PermanentTransformException(bounded("mask '" + boundedPath(failure.path)
                            + "' at '" + boundedLocator(failure.locator)
                            + "': the configured replacement cannot be coerced to " + failure.expected,
                            DETAIL_LIMIT));
                }
                matched |= hit[0];
            }
            if (!matched) {
                // reference-identical — the member transits untouched
                return Result.value(member);
            }
            // re-tag the member with a shell equivalent to the carried one — same framing family, same schema
            // id, same encoding — so downstream tag reuse keeps working and the boundary re-frames through it.
            // The member's identity triple rides the rewritten tree, carried and replaced as one unit.
            return Result.value(Payload.Tree.of(outputShell(member, schema), current, null,
                    member.schemaId(), member.rawSchemaType(), member.resolvedSchema()));
        }

        /**
         * The shell to tag a matched, masked member with. A framed member's encoding is observed from its
         * framing descriptor — a framed member never consults {@code encoding}. An unframed member's carried
         * encoding is not observable through the payload contract, so the declared {@code encoding} decides;
         * absent, the masking fails permanently naming the key rather than corrupt the re-encoded bytes.
         */
        private PayloadCodec<Object> outputShell(Payload member, Schema schema) {
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing != null) {
                return CarriedAvro.shellFor(framing, member.schemaId(), schema, framing.encoding());
            }
            if (encoding == null) {
                throw new PermanentTransformException(
                        "the member is unframed and positions matched, but the wire encoding of an unframed "
                                + "member cannot be observed through the payload contract — declare "
                                + "encoding: binary or encoding: json on this step to say what the bytes are");
            }
            return CarriedAvro.shellFor(null, member.schemaId(), schema, encoding);
        }

        private void rejectPoisonedMasks(SchemaEntry entry, AvroSchemaParser artifact, TreeType flavor,
                                         String schemaId) {
            String key = schemaId + ":" + flavor.name();
            synchronized (artifacts) {
                CachedVerdict cached = artifacts.get(key);
                if (cached != null) {
                    if (cached.poison() != null) {
                        // poisoned at first use: every later record under this artifact fails identically
                        throw cached.poison();
                    }
                    return;
                }
                for (int i = 0; i < masks.size(); i++) {
                    BoundMask mask = masks.get(i);
                    final boolean hasCandidates;
                    try {
                        hasCandidates = AvroSchemaEnumeration.hasCandidates(artifact.schema(), mask.program());
                    }
                    catch (RuntimeException | StackOverflowError e) {
                        PermanentTransformException poison = artifactPoison(schemaId, flavor, i, mask.path(),
                                "could not enumerate candidate positions", e);
                        artifacts.put(key, CachedVerdict.poisoned(poison));
                        throw poison;
                    }
                    if (!hasCandidates) {
                        PermanentTransformException poison = artifactPoison(schemaId, flavor, i, mask.path(),
                                "no position in the schema can ever match this path", null);
                        artifacts.put(key, CachedVerdict.poisoned(poison));
                        throw poison;
                    }
                }
                artifacts.put(key, CachedVerdict.ok());
            }
        }

        private static PermanentTransformException artifactPoison(String schemaId, TreeType flavor, int entryIndex,
                                                                  String path, String detail,
                                                                  @Nullable Throwable cause) {
            String message = bounded("schema id " + schemaId + " (flavor " + flavor.name()
                    + "): masks[" + entryIndex + "] (path '" + boundedPath(path) + "'): " + detail
                    + " — the artifact is poisoned", DETAIL_LIMIT);
            return cause != null ? new PermanentTransformException(message, cause)
                    : new PermanentTransformException(message);
        }

        /** Bounded access-order LRU for the per-(schemaId, flavor) poison verdicts. */
        private static final class ArtifactCache extends java.util.LinkedHashMap<String, CachedVerdict> {

            private static final long serialVersionUID = 1L;

            private ArtifactCache() {
                super(16, 0.75f, true);
            }

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CachedVerdict> eldest) {
                return size() > ARTIFACT_CACHE_ENTRIES;
            }
        }

        /** One cached verdict per (schemaId, flavor): the poison to rethrow, or none. */
        private record CachedVerdict(@Nullable PermanentTransformException poison) {

            private static CachedVerdict ok() {
                return new CachedVerdict(null);
            }

            private static CachedVerdict poisoned(PermanentTransformException poison) {
                return new CachedVerdict(java.util.Objects.requireNonNull(poison, "poison"));
            }
        }
    }

    /** One configured entry, bound: the compiled program and the decoded replacement. */
    private record BoundMask(String path, PathProgram program, MaskCoercion.Source source) {}

    /** Carrier for a coercion failure with its position; internal control flow, not a bug. */
    @SuppressWarnings("serial")
    private static final class MaskFailure extends RuntimeException {

        private final String path;
        private final String locator;
        private final String expected;

        private MaskFailure(String path, String locator, String expected) {
            super(null, null, false, false);
            this.path = path;
            this.locator = locator;
            this.expected = expected;
        }
    }
}
