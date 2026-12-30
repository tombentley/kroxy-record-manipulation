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

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroFramedShells;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.path.avro.AvroPathBinding;
import io.github.tombentley.kroxylicious.manipulation.path.avro.AvroSchemaEnumeration;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathCompileException;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;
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
 * and the datum is the tree the head decoded, reached through the member's own codec tag (no re-parse).
 * The registry is consulted for schema <em>resolution</em> only. Unless nothing matched, the member is
 * written back with the carried shell codec (same framing family, same schema id), which re-frames at the
 * enclosing {@code ApplyTo}'s boundary — this step never parses, produces or re-applies framing itself. A
 * member that was not resolved fails permanently naming the missing step.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em>;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not Avro — zero bytes fails with a {@linkplain SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> member ({@code Payload.Bytes}, {@code Payload.SchemaTagged} or
 *       {@code Payload.Tree}) is a resolved Avro member, masked as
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
 *               service: registry              # required; name of the SchemaRegistryClientFactory service to resolve the carried id against
 *               treeType: avro-generic         # optional; the flavor to use (default: the single loaded AVRO compiler)
 *               avroMaxDecodedItems: 1000000   # optional; bound on array/map elements an AVRO payload may declare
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
 * <p>A foreign payload that is not one of this plugin's coded shells (no framing descriptor, or an encoded
 * framing this module does not know) falls back to the registry artifact's parse, mirroring the validation
 * steps; such a member that <em>does</em> match a mask cannot be written back — the failure is permanent and
 * names the situation, never a silent corrupt frame.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = AvroMask.Config.class)
public final class AvroMask implements PayloadTransformService<AvroMask.Config> {

    private static final Logger LOG = LoggerFactory.getLogger(AvroMask.class);

    /** The raw schema type string the registry reports for Avro schemas. */
    private static final String RAW_AVRO = "AVRO";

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

    /** Bound on declared array/map elements an Avro payload may carry (default {@code 1_000_000}; {@code 0} disables). */
    private static final long DEFAULT_AVRO_MAX_ITEMS = 1_000_000;

    /** The format-limit key the built-in Avro artifact honours for the pre-flight walk toggle. */
    private static final String AVRO_PRE_FLIGHT_WALK_LIMIT = "avro.preFlightWalk";

    /** The format-limit key the built-in Avro artifact honours for the declared-items budget. */
    private static final String AVRO_MAX_DECLARED_ITEMS_LIMIT = "avro.maxDeclaredItems";

    /**
     * Configuration for the plugin.
     * @param service the name of the {@code SchemaRegistryClientFactory} named service to resolve the carried
     *        schema id against (required); the member must arrive resolved — a {@code SchemaResolution} (+ read step) ahead of this
     *        one stripped the framing and tagged the payload
     * @param treeType optional tree-type token pinning the AVRO flavor to mask against (matched
     *        case-insensitively, e.g. {@code avro-generic}); absent: the single loaded AVRO compiler
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements an AVRO payload may
     *        declare (default {@code 1000000}; {@code 0} disables the bound). The walk itself allocates nothing; the
     *        bound is what stops a tiny payload declaring an unbounded number of zero-byte elements
     * @param masks the entries (required, at least one); see the class Javadoc for the entry shape
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored masks list is a defensive unmodifiable copy made in the compact constructor")
    public record Config(@JsonProperty @Nullable String service,
                         @JsonProperty @Nullable String treeType,
                         @JsonProperty @Nullable Integer avroMaxDecodedItems,
                         @JsonProperty @Nullable List<Mask> masks) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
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
        String serviceName = config.service();
        if (serviceName == null || serviceName.isBlank()) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service to mask against");
        }
        serviceName = serviceName.trim();
        List<BoundMask> masks = bindMasks(config.masks());

        final SchemaRegistryClient client;
        try {
            client = context.serviceClient(SchemaRegistryClient.class, serviceName);
        }
        catch (PluginConfigurationException e) {
            throw e;
        }
        catch (RuntimeException e) {
            throw new PluginConfigurationException(
                    "could not obtain the schema registry service '" + serviceName + "': " + e, e);
        }
        if (client == null) {
            throw new PluginConfigurationException(
                    "the schema registry service '" + serviceName + "' resolved to null");
        }
        ParseOptions parseOptions = parseOptions(config, client);
        TreeType selection = selectTreeType(config.treeType(), client);
        return new AvroMaskTransform(masks, client, selection, parseOptions);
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

    private static ParseOptions parseOptions(Config config, SchemaRegistryClient client) {
        long avroMaxItems = config.avroMaxDecodedItems() != null
                ? config.avroMaxDecodedItems().longValue()
                : DEFAULT_AVRO_MAX_ITEMS;
        if (config.avroMaxDecodedItems() != null) {
            // an explicit bound must land on an artifact that honours the key — no loaded AVRO compiler
            // declaring it means the bound would silently do nothing
            boolean declared = client.compilers().all().stream()
                    .filter(compiler -> RAW_AVRO.equalsIgnoreCase(compiler.rawSchemaType()))
                    .anyMatch(compiler -> compiler.formatLimitKeys().contains(AVRO_MAX_DECLARED_ITEMS_LIMIT));
            if (!declared) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems is set, but no loaded AVRO schema compiler declares the '"
                                + AVRO_MAX_DECLARED_ITEMS_LIMIT + "' format limit; loaded schema compilers: "
                                + describeCompilers(client.compilers().all()));
            }
        }
        Map<String, Long> limits = new java.util.LinkedHashMap<>();
        limits.put(AVRO_MAX_DECLARED_ITEMS_LIMIT, avroMaxItems);
        // the built-in Avro compiler's wiring rides the parse call, mirroring the domain-validation steps: the
        // filter-wide preFlightWalk wiring (or its built-in default, on) is honoured for this parse too
        Object wiring = client.compilerWiring("AvroSchemaCompiler");
        if (wiring == null) {
            wiring = client.compilerWiring(AvroSchemaCompiler.class.getName());
        }
        if (wiring instanceof AvroSchemaCompilerConfig avro) {
            limits.put(AVRO_PRE_FLIGHT_WALK_LIMIT, avro.effectivePreFlightWalk() ? 1L : 0L);
        }
        return new ParseOptions(1, limits);
    }

    private static TreeType selectTreeType(String treeType, SchemaRegistryClient client) {
        if (treeType != null) {
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers()
                    .forRawType(RAW_AVRO);
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> matching = loaded.stream()
                    .filter(compiler -> compiler.treeType().name().equalsIgnoreCase(treeType))
                    .toList();
            if (matching.isEmpty()) {
                String supported = loaded.stream()
                        .map(compiler -> compiler.treeType().name())
                        .distinct()
                        .sorted()
                        .collect(java.util.stream.Collectors.joining(", "));
                throw new PluginConfigurationException(
                        "treeType '" + treeType + "' names no loaded AVRO schema compiler; supported tree types: "
                                + (supported.isEmpty() ? "<none>" : supported));
            }
            if (matching.size() > 1) {
                throw new PluginConfigurationException(
                        "treeType '" + treeType + "' is reported by more than one loaded compiler — token names "
                                + "are unique across loaded compilers");
            }
            return matching.get(0).treeType();
        }
        List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> avro = client.compilers()
                .forRawType(RAW_AVRO);
        if (avro.isEmpty()) {
            throw new PluginConfigurationException(
                    "no AVRO schema compiler is loaded — the framed mode needs one on the proxy classpath "
                            + "(manipulation-format-avro-generic)");
        }
        if (avro.size() > 1) {
            String candidates = avro.stream()
                    .map(compiler -> compiler.treeType().name())
                    .distinct()
                    .sorted()
                    .collect(java.util.stream.Collectors.joining(", "));
            throw new PluginConfigurationException(
                    "more than one AVRO schema compiler is loaded (" + candidates + "); configure treeType to name "
                            + "the flavor, or remove one from the classpath");
        }
        return avro.get(0).treeType();
    }

    private static String describeCompilers(
                                            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> compilers) {
        if (compilers.isEmpty()) {
            return "<none>";
        }
        return compilers.stream()
                .map(compiler -> compiler.rawSchemaType() + "/" + compiler.treeType().name())
                .distinct()
                .sorted()
                .collect(java.util.stream.Collectors.joining(", "));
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
        private final SchemaRegistryClient client;
        /** The flavor pinned by {@code treeType}, or null to use the single loaded AVRO compiler. */
        @Nullable
        private final TreeType selection;
        private final ParseOptions parseOptions;
        /** Bounded cache of per-(schemaId, flavor) poison verdicts. */
        private final ArtifactCache artifacts = new ArtifactCache();

        private AvroMaskTransform(List<BoundMask> masks, SchemaRegistryClient client,
                                  @Nullable TreeType selection, ParseOptions parseOptions) {
            this.masks = List.copyOf(masks);
            this.client = client;
            this.selection = selection;
            this.parseOptions = parseOptions;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no framing, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not Avro — fail closed, naming the zero-byte case
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "zero bytes is not an AVRO payload"))));
            }
            // the member must arrive resolved — a resolving + read step ahead of this one attached the
            // schema identity and decoded the member; fail closed naming the missing step otherwise
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carried = member.schemaId();
            if (carried == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no schema identity — no resolving step is configured; "
                                + "prepend SchemaResolution and ReadAvro to the pipeline"));
            }
            Long contentId = intContentId(carried);
            if (contentId == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "the member carries a non-registry schema identity (" + carried.getClass().getSimpleName()
                                + "); this plugin masks registry content ids"));
            }
            return client.schemaForIdAsync(contentId.intValue()).thenApply(entry -> maskFramed(member, entry, context));
        }

        private Result<Payload> maskFramed(Payload member, SchemaEntry entry, PayloadContext context) {
            String rawType = entry.rawSchemaType();
            if (!RAW_AVRO.equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException("schema id " + entry.schemaId().toString()
                        + " is of raw type '" + bounded(rawType, 64)
                        + "'; this plugin masks AVRO members only");
            }
            TreeType flavor = selectFlavor(rawType);
            // the recorded per-flavor failure (or its absence) surfaces here, fail closed — never cached as
            // this member's outcome
            AvroSchemaParser artifact = entry.compiledAs(AvroSchemaParser.class, flavor);
            String schemaId = entry.schemaId().toString();
            // the datum: the tree the member carries, reached through a codec whose tag matches — one parse
            // per member across the whole pipeline. A payload that is not ours falls back to the artifact parse.
            final Object datum;
            PayloadCodec<Object> shell = shell(member, artifact.schema());
            if (shell != null) {
                datum = context.read(member, shell);
            }
            else {
                final Result<Object> parsed;
                try {
                    parsed = artifact.parse(member.unframedBytes(), parseOptions);
                }
                catch (RuntimeException | StackOverflowError e) {
                    // an artifact that throws anyway is a bug or a broken plugin — a permanent failure with a
                    // static message (no payload content)
                    throw new PermanentTransformException("payload failed to decode (schema compiler's parser threw)", e);
                }
                if (parsed instanceof Result.Problems<?> problems) {
                    // non-conformance is data, never cached — fail closed, naming the static parse problem
                    throw new SchemaConformanceException(problems.problems());
                }
                if (!(parsed instanceof Result.Value<?> value)) {
                    // a parser violating its contract (Result.Clear, or null) — a permanent failure, static message
                    throw new PermanentTransformException("the AVRO artifact returned a result a parser never produces");
                }
                datum = value.root();
            }
            rejectPoisonedMasks(entry, artifact, flavor, schemaId);
            Object current = datum;
            boolean matched = false;
            for (BoundMask mask : masks) {
                boolean[] hit = { false };
                try {
                    current = AvroPathBinding.forEachMatch(current, artifact.schema(), mask.program(), match -> {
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
            if (shell == null) {
                // the datum was masked in place but there is no framing (or framing family) this plugin can
                // re-apply to the member — fail closed rather than release an unframed stand-in
                throw new PermanentTransformException(
                        "the member was masked but carries no framing this plugin can re-apply; "
                                + "a deframing step with a supported framing is required ahead of this step");
            }
            // the member transits with its identity: the carried entry rides the rewritten tree, exactly as it
            // rode the input — carried and replaced as one unit
            return Result.value(Payload.Tree.of(shell, current, null,
                    member.schemaId(), member.rawSchemaType(), member.resolvedSchema()));
        }

        /**
         * Builds the shell whose tag matches the carried payload's, when the payload is one of ours — used to
         * reach the carried datum without re-parsing, and to hand the masked datum back. Null when the payload
         * is not ours (an unframed payload with a foreign tag, or an unsupported framing): the caller falls back
         * to the artifact parse, and a member that matched a mask fails permanently.
         */
        @Nullable
        private PayloadCodec<Object> shell(Payload member, Schema schema) {
            @Nullable
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing == null) {
                return null;
            }
            Long id = intContentId(member.schemaId());
            if (id == null) {
                return null;
            }
            return AvroFramedShells.codecFor(framing, id, schema, framing.encoding());
        }

        /** The 32-bit content id of a registry-id identity, or null for anything else (a foreign or file-mode id). */
        private static @Nullable Long intContentId(@Nullable io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carried) {
            if (carried instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId contentId) {
                return (long) contentId.value();
            }
            if (carried instanceof io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32 globalId) {
                return (long) globalId.value();
            }
            return null;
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

        private TreeType selectFlavor(String rawType) {
            if (selection != null) {
                return selection;
            }
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers()
                    .forRawType(rawType);
            if (loaded.isEmpty()) {
                String supported = client.compilers().all().stream()
                        .map(compiler -> compiler.rawSchemaType().toUpperCase(java.util.Locale.ROOT))
                        .distinct()
                        .sorted()
                        .collect(java.util.stream.Collectors.joining(", "));
                throw new PermanentTransformException(
                        "no loaded schema compiler for raw schema type '" + rawType + "'"
                                + (supported.isEmpty() ? "; no schema compilers are loaded"
                                        : "; loaded raw types: " + supported));
            }
            return loaded.get(0).treeType();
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
