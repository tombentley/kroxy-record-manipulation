/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.redaction;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.CarriedJson;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonFramedShells;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.JsonSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRedactionConfig;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.config.JsonRedactionConfig.Mask;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path.JsonPathBinding;
import io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.path.JsonSchemaEnumeration;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.path.PathCompileException;
import io.github.tombentley.kroxylicious.manipulation.spi.path.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.spi.path.PathTooDeepException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.spi.schema.SchemaEntry;

/**
 * Masks selected positions of resolved JSON record members in flight, as a payload-scope step. Nest it in an
 * {@code ApplyTo} step targeting {@code recordKey} and/or {@code recordValue}, behind a {@code ReadJson} step in
 * the same pipeline (with {@code SchemaResolution} at the head when the topic is framed). A mask is a binding
 * {@code {path, with}}: the path selects positions in the Jackson tree (the path-selection Tier-0 grammar —
 * {@code $}, {@code .name}, {@code ['name']}, {@code [n]}, {@code *}, {@code ..}), and the replacement JSON value
 * is <em>spliced verbatim</em> into every selected position.
 *
 * <p>The typical use is redaction before a record leaves a trust boundary: {@code $.card.number} →
 * {@code "0000-0000-0000-0000"}, {@code $..cvv} → {@code "000"}.</p>
 *
 * <p>The member arrives resolved — or schemaless — and the datum is the tree the read step decoded, reached
 * through {@code Payload#tree()}: no re-parse, no registry call, no codec reconstruction. The carried entry is
 * <em>optional</em>: a resolved member (carrying the identity a {@code SchemaResolution} + {@code ReadJson} head
 * attached) is masked through the same path as a schemaless one ({@code ReadJson} at the head of an unframed
 * pipeline, carrying no identity). When present, the entry is coherence-checked — the carried identity triple
 * must agree with it, and its raw type must be JSON (the shared
 * {@link io.github.tombentley.kroxylicious.manipulation.plugin.json.jackson2.CarriedJson} checks, the same ones
 * the domain-validation plugin applies); a member carrying a non-JSON raw type, a resolved schema
 * that is not a manipulation {@code SchemaEntry}, or an incoherent identity/entry pair fails permanently naming
 * the case. There is deliberately <strong>no admissibility gate</strong> and <strong>no coercion</strong>:
 * JSON has no position typing, so the replacement is spliced exactly as configured — any JSON value, including
 * {@code null} — and conformance is the previous step's job ({@code SchemaValidation} when the Proxy User wants
 * it). A tree that is not a Jackson {@code JsonNode} fails permanently naming the case.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em>;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not JSON — zero bytes fails with a {@linkplain SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> non-tree member fails permanently naming the missing step:
 *       {@code Payload.Bytes} — no read step is configured; {@code Payload.SchemaTagged} — the resolving step
 *       ran but the read step is missing (configure {@code ReadJson} between the resolving step and this
 *       one);</li>
 *   <li>a <strong>tree</strong> member ({@code Payload.Tree}) is masked as above.</li>
 * </ul>
 *
 * <p><strong>No match ⇒ the member is returned reference-identical</strong> — zero encode cost, and any
 * byte-splicing the enclosing framework performs for untouched members is preserved. Untouched sibling slots are
 * never copied; matched slots are mutated in place on the owned tree — the read step produced that tree fresh
 * for this member and nothing else references it, and downstream steps in the same pipeline are supposed to
 * observe the mask (a deliberate departure from the JSON edit plugins' copy rule: this is a mask, not a patch).
 * A match on the root replaces the datum, which is re-encoded from the replacement. The configured replacement
 * literal is deep-copied per matched position, so neither the member nor sibling positions ever alias the
 * configuration.</p>
 *
 * <p>Masks apply in configured order; overlapping selections are last-write-wins. A {@code $} match replaces the
 * whole datum. The member is never partially masked out the door: any failure aborts the member, and a matched
 * member is written back tagged with a shell equivalent to the carried one (a framed member's own framing shell
 * — same family, same schema id, same encoding — or the shared bare {@code JsonCodec} for an unframed member),
 * which re-frames at the enclosing {@code ApplyTo}'s boundary — this step never parses, produces or re-applies
 * framing itself.</p>
 *
 * <p>Failure messages are static plus the configured path — never payload values, never a replacement fragment, and no
 * locator is carried (a splice has no positional failure mode to localize). Masking cannot fail on content: there is no
 * value to reject.</p>
 *
 * <p><strong>A dead mask logs a warning, never an error.</strong> At the first tree member under a framed or
 * schemaful artifact, every configured entry is checked against the schema document the artifact compiled
 * ({@code JsonSchemaParser#schemaDocument()}): a selector that can enumerate zero candidate positions in any
 * conforming datum (a typo'd path, a field the producer renamed) can never match a record under that schema —
 * the mask exists to destroy a value it will never see. One WARN is logged per schema id per plugin instance,
 * naming the entry and the schema id. Never an error, never poisoning, never per-record: JSON Schema is an
 * open world, so the analysis over-approximates to "candidate" for every undecidable construct (open objects,
 * remote {@code $ref}s, {@code not}) and logs nothing; schemaless members carry no schema document and are
 * never analysed; an analysis failure is swallowed to debug and the member is masked regardless.</p>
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
 *           - plugin: SchemaResolution   # 1. schema resolved once, at the head (optional for a schemaless topic)
 *             config: { service: registry, framing: confluent }
 *           - plugin: ReadJson           # 2. the member decoded once, at the read step
 *           - plugin: SchemaValidation   # 3. (optional) the payload conforms to its schema
 *           - plugin: JsonRedaction
 *             config:
 *               masks:                          # required, at least one entry; each entry is {path, with}
 *                 - path: $.card.number
 *                   with: "0000-0000-0000-0000"  # spliced verbatim — any JSON value, incl. null
 *                 - path: $..cvv
 *                   with: "000"                 # every cvv, at any depth
 *                 - path: $.meta
 *                   with: { owner: "***" }       # a whole subtree, spliced as configured
 *                 - path: $.card.pan_token
 *                   with: null                    # present literal — splices NullNode (position becomes JSON null)
 * }</pre>
 *
 * <p>A schemaless pipeline ({@code ReadJson} at the head, no registry anywhere) works the same; the carried entry
 * is optional, and a member carrying no identity is masked without any registry or schema in play.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = JsonRedactionConfig.class)
public final class JsonRedaction implements PayloadTransformService<JsonRedactionConfig> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonRedaction.class);

    /** Warn (once, at configuration time) when an entry list is past this size; no hard cap is imposed. */
    private static final int ENTRY_WARNING_THRESHOLD = 100;

    /** Bound on a path before it is truncated with an ellipsis. */
    private static final int PATH_LIMIT = 256;

    /** Bound on the distinct schema ids whose dead-mask verdicts are computed once per plugin instance. */
    private static final int DEAD_WARN_CACHE_ENTRIES = 256;

    /** The shell for an unframed member — tag-equal to what ReadJson produces, so no downstream step re-parses. */
    private static final PayloadCodec<JsonNode> BARE_JSON = new JsonCodec();

    /**
     * Creates the plugin.
     */
    public JsonRedaction() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(JsonRedactionConfig config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        List<BoundMask> masks = bindMasks(config.masks());
        return new JsonRedactionTransform(masks);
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
            LOG.warn("{} masks configured; replacements are spliced in configured order at record time — "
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
            if (entry.with() == null) {
                throw new PluginConfigurationException(
                        label + " requires 'with' — a mask needs a replacement; an explicit 'with: null' is a "
                                + "present literal splicing JSON null");
            }
            bound.add(new BoundMask(entry.path(), program, entry.with()));
        }
        return List.copyOf(bound);
    }

    private static String bounded(String text, int limit) {
        return text.length() <= limit ? text : text.substring(0, limit) + "…";
    }

    private static String boundedPath(String path) {
        return bounded(path, PATH_LIMIT);
    }

    private static final class JsonRedactionTransform implements PayloadTransform {

        private final List<BoundMask> masks;
        /** LRU of the schema ids whose dead-mask verdicts were computed once for this plugin instance. */
        private final DeadWarnLru deadWarned = new DeadWarnLru();

        private JsonRedactionTransform(List<BoundMask> masks) {
            this.masks = List.copyOf(masks);
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not JSON — fail closed, naming the zero-byte case
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "zero bytes is not a JSON payload"))));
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
            if (member instanceof Payload.SchemaTagged) {
                // the resolving step ran but nothing read the member — a pipeline wiring mistake; fail loudly
                throw new PermanentTransformException(
                        "member arrives as a SchemaTagged payload — this plugin masks the tree a read step "
                                + "produces; configure a read step (e.g. ReadJson) between the resolving step "
                                + "and this one");
            }
            if (member instanceof Payload.Bytes) {
                // an unframed member is parsed by ReadJson, not here
                throw new PermanentTransformException(
                        "member arrives as Payload.Bytes — this plugin masks the tree a read step produces; "
                                + "prepend ReadJson to the pipeline");
            }
            if (!(member instanceof Payload.Tree tree)) {
                throw new PermanentTransformException(
                        "member arrives as a " + member.getClass().getSimpleName() + " payload — this plugin "
                                + "masks the tree ReadJson produces");
            }
            Object carried = tree.tree();
            if (!(carried instanceof JsonNode jsonTree)) {
                throw new PermanentTransformException(
                        "the carried tree of a Tree member is not a Jackson JsonNode — this member was not "
                                + "produced by a JSON reader; this plugin masks the tree ReadJson produces");
            }
            // the carried entry is optional — a schemaless pipeline is masked the same way; when present it is
            // coherence-checked (identity vs entry vs raw type) and must be JSON. Nothing else of it is needed:
            // conformance is the previous step's job, and a verbatim splice has no per-position type to consult.
            SchemaEntry entry = CarriedJson.carriedEntry(member, "this plugin masks JSON members only");
            if (entry != null) {
                warnDeadMasksOnce(entry);
            }

            JsonNode current = jsonTree;
            boolean matched = false;
            for (BoundMask mask : masks) {
                boolean[] hit = { false };
                final JsonNode root;
                try {
                    root = JsonPathBinding.forEachMatch(current, mask.program(), match -> {
                        // splice a private copy per position — the configured literal is never aliased into the
                        // member's tree, so neither this nor a later mask observes shared mutable state
                        match.replace(mask.replacement().deepCopy());
                        hit[0] = true;
                    });
                }
                catch (PathTooDeepException e) {
                    throw new PermanentTransformException(
                            "mask '" + boundedPath(mask.path())
                                    + "' could not be applied — the member nests deeper than the walk cap (1024 container levels)");
                }
                current = root;
                matched |= hit[0];
            }
            if (!matched) {
                // reference-identical — the member transits untouched
                return Result.value(member);
            }
            // re-tag the member with a shell equivalent to the carried one — the member's own framing shell
            // (family, schema id, encoding) for a framed member, the shared bare codec for an unframed one — so
            // downstream tag reuse keeps working and the boundary re-frames through it. The identity triple
            // rides the rewritten tree verbatim.
            return Result.value(Payload.Tree.of(JsonFramedShells.retagShell(member, BARE_JSON), current, null,
                    member.schemaId(), member.rawSchemaType(), member.resolvedSchema()));
        }

        /**
         * Best-effort dead-mask detection, computed once per schema id per plugin instance — the JSON instance
         * of the warning idiom the domain-validation plugin applies to pins. A selector that enumerates zero
         * candidate positions against the schema document can never match a record under it: the mask exists
         * to destroy a value it will never see. One WARN per dead entry, per schema id; never an error, never
         * poisoning, never per-record. The analysis is best-effort — any failure is swallowed to debug and the
         * member is masked as if no findings existed, and a schemaless member (no entry) is never analysed.
         */
        private void warnDeadMasksOnce(SchemaEntry entry) {
            String key = entry.schemaId().toString();
            synchronized (deadWarned) {
                if (deadWarned.containsKey(key)) {
                    return;
                }
                try {
                    JsonSchemaParser artifact = CarriedJson.singleJsonArtifact(entry);
                    if (artifact != null) {
                        JsonNode document = artifact.schemaDocument();
                        for (int i = 0; i < masks.size(); i++) {
                            BoundMask mask = masks.get(i);
                            final boolean hasCandidates;
                            try {
                                hasCandidates = JsonSchemaEnumeration.hasCandidates(document, mask.program());
                            }
                            catch (RuntimeException | StackOverflowError e) {
                                LOG.debug("dead-mask analysis failed for schema id {} masks[{}]; skipping",
                                        entry.schemaId(), i, e);
                                continue;
                            }
                            if (!hasCandidates) {
                                LOG.warn("schema id {}: masks[{}] (path '{}'): no position in the schema can "
                                        + "ever match this path — records under this schema pass through unmasked",
                                        entry.schemaId(), i, boundedPath(mask.path()));
                            }
                        }
                    }
                }
                catch (RuntimeException | StackOverflowError e) {
                    LOG.debug("dead-mask analysis failed for schema id {}; skipping the best-effort warning",
                            entry.schemaId(), e);
                }
                // record the attempt regardless of outcome — one analysis pass per artifact, however it went
                deadWarned.put(key, Boolean.TRUE);
            }
        }

        /** Bounded access-order LRU holding the schema ids the dead-mask verdicts were computed for. */
        private static final class DeadWarnLru extends java.util.LinkedHashMap<String, Boolean> {

            private static final long serialVersionUID = 1L;

            private DeadWarnLru() {
                super(16, 0.75f, true);
            }

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > DEAD_WARN_CACHE_ENTRIES;
            }
        }
    }

    /** One configured entry, bound: the compiled program and the decoded replacement. */
    private record BoundMask(String path, PathProgram program, JsonNode replacement) {}
}
