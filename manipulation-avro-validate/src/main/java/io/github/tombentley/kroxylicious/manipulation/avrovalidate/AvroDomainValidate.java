/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.avrovalidate;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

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
import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathCompileException;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathTooDeepException;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.ValidationException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckCompileException;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckContext;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckOutcome;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CompiledValidation;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ProblemCollector;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationEntry;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationSubCheck;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ZeroCandidatePositionsException;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Enforces configured business-domain rules on resolved Avro record members, as a payload-scope step:
 * nest it in an {@code ApplyTo} step targeting {@code recordKey} and/or {@code recordValue}, behind a
 * {@code SchemaResolution} (+ {@code ReadAvro}) step in the same pipeline. A rule is a
 * {@code path} plus one or more sub-checks — boolean predicates written in CEL over the value at each position
 * the path selects — and, optionally, an explicit match cardinality per entry ({@code minMatches}/
 * {@code maxMatches}). The typical use is into a cluster where a member that breaks a business constraint must
 * never land.
 *
 * <p>The check never changes the record. On success the member is returned <em>reference-identical</em> — no
 * copy, re-encode or write; the step observes and passes. On failure the step completes exceptionally, which
 * the pipeline turns into a step failure attributed to this plugin, and the filter's {@code onError} policy then
 * applies — produce-side {@code respond} maps it to {@code INVALID_RECORD}. A payload problem (a member that
 * was not resolved, a schema id the registry does not know, a payload that does not conform to its schema) fails
 * permanently as a {@linkplain SchemaConformanceException}; a member that conformed to its schema but broke a configured rule
 * fails permanently as a {@linkplain ValidationException}. The two are distinguished by type — a business-rule
 * fault is never attributed as a schema/deserialization fault, and vice versa. The enclosing {@code ApplyTo}
 * step adds the member context to the message — this step does not know whether it checks the key or the
 * value.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em> — tombstones pass by default. To fail them, prepend a
 *       {@code FailOnNull} gate in a {@code Chain} nested in the {@code ApplyTo}'s {@code via:}; the gate fails
 *       first, with its own attribution;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not Avro — zero bytes fails with a {@linkplain SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> member ({@code Payload.Bytes}, {@code Payload.SchemaTagged} or
 *       {@code Payload.Tree}) is a resolved Avro member: the datum the
 *       head decoded is reached through the member's own codec tag — no re-parse — and walked per entry.
 *       Conformance itself is the earlier steps' job ({@code SchemaResolution} + {@code ReadAvro}, then {@code SchemaValidation});
 *       a payload that does not conform fails there, never gets past the checks. The artifact is still fetched
 *       here — a schema the registry cannot compile fails the member permanently, uncached-flavor semantics
 *       unchanged.</li>
 * </ul>
 *
 * <p><strong>Position typing is strict and exhaustive.</strong> The schema in play decides what a position can
 * be before any record is seen: at the first record under a {@code (schemaId, flavor)} pair, every configured
 * entry is compiled once per candidate position-type signature the schema can produce there. Every candidate
 * must be admitted by at least one sub-check, and every sub-check must be admitted by at least one candidate —
 * the two failure classes are reported together in one configuration failure and <em>the artifact is poisoned</em>:
 * the first record fails permanently naming the entry and the schema id, and so does every later record under
 * the same artifact (a different artifact is unaffected). Zero candidate positions anywhere in the schema
 * poisons the artifact the same way, whatever the entry's {@code minMatches}. The only opt-out is an explicit
 * {@code kind: any} catch-all sub-check (the plugin logs a warning per artifact build that uses one).</p>
 *
 * <p>The record path performs no compilation: checks for an artifact are compiled once, on first use, and
 * cached per {@code (schemaId, flavor)}; the cache is bounded and a poisoned verdict is cached with it.</p>
 *
 * <p>Failure messages never carry payload content: code + RFC 6901 locator + the failing sub-check's static
 * configured message, verbatim (cardinality failures use the entry's first sub-check's message and locator
 * {@code ""}). They are bounded and control-character-escaped by the sink. The locator names the position,
 * never its value.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue     # recordKey and recordValue are supported; configure one ApplyTo per member
 *     via:
 *       plugin: AvroDomainValidate
 *       config:
 *         service: registry          # required; name of the SchemaRegistryClientFactory service to resolve the carried id against
 *         treeType: avro-generic     # optional; the flavor to use (default: the single loaded AVRO compiler)
 *         avroMaxDecodedItems: 1000000   # optional; bound on array/map elements an AVRO payload may declare
 *         validations:
 *           - path: $.card.number
 *             code: card-number-format        # optional; machine token for logs/recordErrors (default domain-validation)
 *             minMatches: 1                  # required; 0 = when-present, N = at least N. No default — fail-closed
 *             maxMatches: 1                  # optional; at most N matches (0 = the path must never match)
 *             checks:
 *               - kind: string       # bool, int, uint, double, string, bytes, timestamp, null, map, list, any
 *                 check: "value.matches('^[0-9]{12,19}$')"
 *                 message: card number must be 12-19 digits
 *               - kind: null         # every candidate branch must be covered explicitly, or by kind: any
 *                 check: "true"
 *                 message: card number may be absent on the wire
 * }</pre>
 *
 * <p>Union branches are explicit sub-checks — never skipped. A union-typed position selected by a path is one
 * match per record; its branch value is checked against the sub-check that admits the branch's kind, and
 * every branch the schema can produce must be covered by a sub-check (or by {@code kind: any}) or the artifact
 * is poisoned at first use.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = AvroDomainValidate.Config.class)
public final class AvroDomainValidate implements PayloadTransformService<AvroDomainValidate.Config> {

    private static final Logger LOG = LoggerFactory.getLogger(AvroDomainValidate.class);

    /** The raw schema type string the registry reports for Avro schemas. */
    private static final String RAW_AVRO = "AVRO";

    /** Warn (once, at configuration time) when an entry list is past this size; no hard cap is imposed. */
    private static final int ENTRY_WARNING_THRESHOLD = 100;

    /** Bound on the distinct (schemaId, flavor) pairs whose compiled artifact-build cache is retained. */
    private static final int ARTIFACT_CACHE_ENTRIES = 256;

    /** Bound on a rendered failure detail before it is truncated. */
    private static final int DETAIL_LIMIT = 1024;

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
     * @param treeType optional tree-type token pinning the AVRO flavor to check against (matched
     *        case-insensitively, e.g. {@code avro-generic}); absent: the single loaded AVRO compiler
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements an AVRO payload may
     *        declare (default {@code 1000000}; {@code 0} disables the bound). The walk itself allocates nothing; the
     *        bound is what stops a tiny payload declaring an unbounded number of zero-byte elements
     * @param validations the entries (required, at least one); see the class Javadoc for the entry shape
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored validations list is a defensive unmodifiable copy made in the compact constructor")
    public record Config(@JsonProperty @Nullable String service,
                         @JsonProperty @Nullable String treeType,
                         @JsonProperty @Nullable Integer avroMaxDecodedItems,
                         @JsonProperty @Nullable List<Validation> validations) {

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
            if (validations != null) {
                for (int i = 0; i < validations.size(); i++) {
                    if (validations.get(i) == null) {
                        throw new PluginConfigurationException("validations[" + i + "] must not be null");
                    }
                }
                validations = List.copyOf(validations);
            }
        }
    }

    /**
     * One configured validation entry: a path, optional machine code, an explicit match cardinality and the
     * sub-checks. {@code minMatches} is required — an entry without it fails configuration.
     * @param path the selector (the path-core Tier-0 grammar; compiled at startup)
     * @param code optional machine token for logs/recordErrors (never a metrics label); defaults to
     *             {@code domain-validation}
     * @param minMatches the required minimum match count ({@code >= 0}; {@code 0} = when-present,
     *             {@code 1} = required) — required, no default
     * @param maxMatches the optional maximum match count ({@code null} = unbounded; otherwise {@code >= minMatches})
     * @param checks the sub-checks, at least one (see the class Javadoc)
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored checks list is a defensive unmodifiable copy made in the compact constructor")
    public record Validation(@JsonProperty @Nullable String path,
                             @JsonProperty @Nullable String code,
                             @JsonProperty @Nullable Long minMatches,
                             @JsonProperty @Nullable Long maxMatches,
                             @JsonProperty @Nullable List<SubCheck> checks) {

        /** Rejects null entries in the checks list at binding time. */
        public Validation {
            if (checks != null) {
                for (int i = 0; i < checks.size(); i++) {
                    if (checks.get(i) == null) {
                        throw new PluginConfigurationException("checks[" + i + "] must not be null");
                    }
                }
                checks = List.copyOf(checks);
            }
        }
    }

    /**
     * One sub-check of an entry: the position kinds it admits, the boolean CEL predicate, and the static
     * operator-facing message a failure reports — verbatim in every problem this sub-check produces.
     * @param kind the kinds, as a scalar token ({@code kind: string}) or a list of tokens
     *             ({@code kind: [int, uint]}); required, no default; tokens outside the closed CEL-name set are
     *             rejected at startup
     * @param check the boolean CEL predicate (never blank; at most 4096 UTF-8 bytes); compiled at artifact
     *             build, once per candidate position-type signature the kind admits
     * @param message the static failure message (never blank)
     */
    public record SubCheck(@JsonProperty @Nullable JsonNode kind,
                           @JsonProperty @Nullable String check,
                           @JsonProperty @Nullable String message) {}

    /**
     * Creates the plugin.
     */
    public AvroDomainValidate() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        String serviceName = config.service();
        if (serviceName == null || serviceName.isBlank()) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service to check against");
        }
        serviceName = serviceName.trim();
        List<ValidationEntry> validations = bindValidations(config.validations());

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
        return new AvroDomainValidateTransform(validations, client, selection, parseOptions);
    }

    private static List<ValidationEntry> bindValidations(List<Validation> entries) {
        if (entries == null) {
            throw new PluginConfigurationException(
                    "validations must be configured, at least one entry, e.g. validations: [{ path: $.card.number, "
                            + "minMatches: 1, checks: [{ kind: string, check: \"value.size() == 16\", message: 'card number must be 16 digits' }] }]");
        }
        if (entries.isEmpty()) {
            throw new PluginConfigurationException("validations must not be empty — an entry needs at least one check");
        }
        if (entries.size() > ENTRY_WARNING_THRESHOLD) {
            LOG.warn("{} entries configured; checks compile at artifact build and run in configured order — "
                    + "large validation sets are the Proxy User's CPU budget",
                    entries.size());
        }
        List<ValidationEntry> bound = new ArrayList<>(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            Validation entry = entries.get(i);
            String entryLabel = "validations[" + i + "]";
            PathProgram program = compilePath(entry, entryLabel);
            if (entry.minMatches() == null) {
                throw new PluginConfigurationException(
                        entryLabel + ".minMatches is required — 0 means when-present, 1 means required, N means at "
                                + "least N; there is deliberately no default");
            }
            List<ValidationSubCheck> subChecks = bindSubChecks(entry, entryLabel);
            try {
                bound.add(new ValidationEntry(program, subChecks, entry.code(), entry.minMatches(), entry.maxMatches()));
            }
            catch (IllegalArgumentException e) {
                throw new PluginConfigurationException(entryLabel + ": " + e.getMessage(), e);
            }
        }
        return bound;
    }

    private static PathProgram compilePath(Validation bound, String entryLabel) {
        if (bound.path() == null || bound.path().isBlank()) {
            throw new PluginConfigurationException(entryLabel + ".path must not be blank");
        }
        try {
            return PathProgram.compile(bound.path());
        }
        catch (PathCompileException e) {
            throw new PluginConfigurationException(
                    entryLabel + ".path '" + bound.path() + "' does not compile: " + e.getMessage(), e);
        }
    }

    private static List<ValidationSubCheck> bindSubChecks(Validation bound, String entryLabel) {
        if (bound.checks() == null || bound.checks().isEmpty()) {
            throw new PluginConfigurationException(
                    entryLabel + ".checks must not be empty — an entry needs at least one sub-check");
        }
        List<ValidationSubCheck> subChecks = new ArrayList<>(bound.checks().size());
        for (int i = 0; i < bound.checks().size(); i++) {
            SubCheck check = bound.checks().get(i);
            String subCheckLabel = entryLabel + ".checks[" + i + "]";
            List<String> kindTokens = kindTokens(check.kind(), subCheckLabel);
            if (check.check() == null || check.check().isBlank()) {
                throw new PluginConfigurationException(subCheckLabel + ".check must not be blank");
            }
            if (check.message() == null || check.message().isBlank()) {
                throw new PluginConfigurationException(subCheckLabel + ".message must not be blank");
            }
            try {
                subChecks.add(ValidationSubCheck.of(kindTokens, check.check(), check.message()));
            }
            catch (IllegalArgumentException e) {
                throw new PluginConfigurationException(subCheckLabel + ": " + e.getMessage(), e);
            }
        }
        return subChecks;
    }

    private static List<String> kindTokens(JsonNode kind, String subCheckLabel) {
        if (kind == null || kind.isNull()) {
            throw new PluginConfigurationException(
                    subCheckLabel + ".kind is required — one of bool, int, uint, double, string, bytes, timestamp, "
                            + "null, map, list, any (or a list of them); there is deliberately no default");
        }
        List<String> tokens = new ArrayList<>();
        if (kind.isTextual()) {
            tokens.add(kind.textValue());
            return tokens;
        }
        if (kind.isArray()) {
            if (kind.isEmpty()) {
                throw new PluginConfigurationException(subCheckLabel + ".kind must not be an empty list");
            }
            for (int i = 0; i < kind.size(); i++) {
                JsonNode member = kind.get(i);
                if (!member.isTextual()) {
                    throw new PluginConfigurationException(
                            subCheckLabel + ".kind[" + i + "] must be a token, e.g. \"string\"");
                }
                tokens.add(member.textValue());
            }
            return tokens;
        }
        throw new PluginConfigurationException(
                subCheckLabel + ".kind must be a token or a list of tokens, e.g. kind: string or kind: [int, uint]");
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
        // the built-in Avro compiler's wiring rides the parse call, mirroring SchemaValidation: the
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

    private static final class AvroDomainValidateTransform implements PayloadTransform {

        private final List<ValidationEntry> validations;
        private final SchemaRegistryClient client;
        /** The flavor pinned by {@code treeType}, or null to use the single loaded AVRO compiler. */
        @edu.umd.cs.findbugs.annotations.Nullable
        private final TreeType selection;
        private final ParseOptions parseOptions;
        /** Bounded cache of per-(schemaId, flavor) check compilations and poison verdicts. */
        private final ArtifactCache artifacts = new ArtifactCache();

        private AvroDomainValidateTransform(List<ValidationEntry> validations, SchemaRegistryClient client,
                                            @Nullable TreeType selection, ParseOptions parseOptions) {
            this.validations = List.copyOf(validations);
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
                                + "); this plugin validates registry content ids"));
            }
            return client.schemaForIdAsync(contentId.intValue()).thenApply(entry -> checkFramed(member, entry, context));
        }

        private Result<Payload> checkFramed(Payload member, SchemaEntry entry, PayloadContext context) {
            String rawType = entry.rawSchemaType();
            if (!RAW_AVRO.equalsIgnoreCase(rawType.trim())) {
                throw new PermanentTransformException("schema id " + entry.schemaId().toString()
                        + " is of raw type '" + bounded(rawType, 64)
                        + "'; this plugin validates AVRO members only");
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
            List<CompiledValidation> checks = checksFor(entry, artifact, flavor, schemaId);
            return checkMember(member, artifact.schema(), checks, datum);
        }

        /**
         * Builds the shell whose tag matches the carried payload's, when the payload is one of ours — used to
         * reach the carried datum without re-parsing. Null when the payload is not ours (an unframed payload
         * with a foreign tag, or an unsupported framing): the caller falls back to the artifact parse.
         */
        @Nullable
        private PayloadCodec<Object> shell(Payload member, org.apache.avro.Schema schema) {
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

        private Result<Payload> checkMember(Payload member, org.apache.avro.Schema schema,
                                            List<CompiledValidation> checks, Object datum) {
            ProblemCollector problems = new ProblemCollector();
            CheckValue document = null; // lazily converted once per member, shared by every entry and position
            for (CompiledValidation compiled : checks) {
                if (problems.isFull()) {
                    break;
                }
                document = checkEntry(compiled, datum, schema, document, problems);
            }
            List<ValidationProblem> assembled = problems.problems();
            if (assembled.isEmpty()) {
                // reference-identical — the member transits untouched
                return Result.value(member);
            }
            throw new ValidationException(assembled);
        }

        private CheckValue checkEntry(CompiledValidation compiled, Object datum, org.apache.avro.Schema schema,
                                      @Nullable CheckValue document, ProblemCollector problems) {
            ValidationEntry entry = compiled.entry();
            // Matches are converted per matched position and retained until the walk is done: whether the
            // sub-checks run at all depends on the final match count (minMatches), so evaluation happens after
            // the walk, in a second pass over the retained matches.
            List<MatchedPosition> matches = new ArrayList<>();
            try {
                AvroPathBinding.forEachMatch(datum, schema, entry.program(),
                        match -> matches.add(toMatchedPosition(match)));
            }
            catch (PathTooDeepException e) {
                throw new PermanentTransformException(
                        "the member nests deeper than the walk cap (1024 container levels)");
            }
            long count = matches.size();
            if (compiled.cardinalityFailed(count)) {
                problems.addCardinalityFailure(entry);
                if (!compiled.checkDue(count)) {
                    return document; // the minimum failed — there is nothing to check, and no double report
                }
                // the maximum failed — every matched element is still checked (Decision 7)
            }
            for (MatchedPosition matched : matches) {
                if (problems.isFull()) {
                    return document; // stop converting and evaluating — match counting is unaffected
                }
                ValidationSubCheck subCheck = compiled.route(matched.value());
                if (subCheck == null) {
                    // unreachable in a compiled typed artifact — defensive only
                    continue;
                }
                if (document == null) {
                    // lenient: the document gives expressions context; a check that must not see a
                    // replacement character selects the position
                    document = AvroCheckValues.convertDocument(schema, datum);
                }
                CheckContext context = new CheckContext(matched.locator(), matched.position(), matched.value(),
                        document);
                CheckOutcome outcome = compiled.evaluate(context);
                if (outcome instanceof CheckOutcome.Fail) {
                    problems.addCheckFailure(entry, subCheck, matched.locator());
                }
            }
            return document;
        }

        private MatchedPosition toMatchedPosition(Match match) {
            String locator = match.locator();
            org.apache.avro.Schema position = (org.apache.avro.Schema) match.position();
            // decision: position() on CheckContext is the branch schema, not the union (plan Decision 2)
            org.apache.avro.Schema branch = AvroCheckValues.branchOf(position, match.value());
            try {
                CheckValue value = AvroCheckValues.convert(branch, match.value());
                return new MatchedPosition(locator, branch, value);
            }
            catch (AvroCheckValues.ConversionException e) {
                // the position type token is named, never the value or the bytes
                throw new PermanentTransformException("position at '" + boundedLocator(locator) + "' (Avro type '"
                        + e.positionType() + "') cannot be represented as a check value");
            }
        }

        private List<CompiledValidation> checksFor(SchemaEntry entry, AvroSchemaParser artifact, TreeType flavor,
                                                   String schemaId) {
            String key = schemaId + ":" + flavor.name();
            synchronized (artifacts) {
                CachedChecks cached = artifacts.get(key);
                if (cached != null) {
                    if (cached.poison() != null) {
                        // poisoned at first use: every later record under this artifact fails identically
                        throw cached.poison();
                    }
                    return cached.compiled();
                }
                final List<CompiledValidation> compiled;
                try {
                    compiled = compileArtifact(artifact.schema(), schemaId, flavor);
                }
                catch (PermanentTransformException poison) {
                    artifacts.put(key, CachedChecks.poisoned(poison));
                    throw poison;
                }
                artifacts.put(key, CachedChecks.compiled(compiled));
                return compiled;
            }
        }

        private List<CompiledValidation> compileArtifact(org.apache.avro.Schema schema, String schemaId,
                                                         TreeType flavor) {
            List<CompiledValidation> typed = new ArrayList<>(validations.size());
            // records and maps convert to Map and bind `this` as map(string, dyn) at the engine; arrays as
            // list(dyn); scalars and unions bind as dyn (see AvroCheckValues#signatureOf)
            io.github.tombentley.kroxylicious.manipulation.validation.check.PositionSignature root = AvroCheckValues.signatureOf(schema);
            for (ValidationEntry entry : validations) {
                final java.util.Set<org.apache.avro.Schema> candidates;
                try {
                    candidates = AvroSchemaEnumeration.candidateSchemas(schema, entry.program());
                }
                catch (RuntimeException | StackOverflowError e) {
                    throw artifactPoison(schemaId, flavor, entry, "could not enumerate candidate positions", e);
                }
                // deterministic compile order — the issues report must not depend on hash iteration order
                List<org.apache.avro.Schema> sorted = new ArrayList<>(candidates);
                sorted.sort(Comparator.comparing(String::valueOf));
                java.util.EnumSet<io.github.tombentley.kroxylicious.manipulation.validation.check.PositionSignature> signatures = java.util.EnumSet.noneOf(
                        io.github.tombentley.kroxylicious.manipulation.validation.check.PositionSignature.class);
                for (org.apache.avro.Schema candidate : sorted) {
                    signatures.add(AvroCheckValues.signatureOf(candidate));
                }
                try {
                    typed.add(CompiledValidation.typed(entry, signatures, root));
                }
                catch (RuntimeException | StackOverflowError e) {
                    throw artifactPoison(schemaId, flavor, entry, compileDetail(e), e);
                }
            }
            for (CompiledValidation compiled : typed) {
                if (compiled.usesAnyCatchAll()) {
                    LOG.warn("schema id {} (flavor {}): entry '{}' uses 'kind: any'; the specific sub-checks win "
                            + "and the catch-all takes the rest",
                            schemaId, flavor.name(), compiled.entry().path());
                }
            }
            return List.copyOf(typed);
        }

        private static String compileDetail(Throwable e) {
            if (e instanceof CheckCompileException checkCompile) {
                // the complete report: every failure class, every candidate and every unreachable sub-check
                return "check compilation failed: " + String.join("; ", checkCompile.issues());
            }
            if (e instanceof ZeroCandidatePositionsException zeroCandidates) {
                return zeroCandidates.getMessage();
            }
            return "check compilation failed";
        }

        private static PermanentTransformException artifactPoison(String schemaId, TreeType flavor,
                                                                  ValidationEntry entry, String detail,
                                                                  @Nullable Throwable cause) {
            String message = bounded("schema id " + schemaId + " (flavor " + flavor.name()
                    + "): validations entry (path '" + entry.path() + "', code '" + entry.code()
                    + "'): " + detail, DETAIL_LIMIT);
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

        /** Bounded access-order LRU for the per-(schemaId, flavor) check compilations and poison verdicts. */
        private static final class ArtifactCache extends java.util.LinkedHashMap<String, CachedChecks> {

            private static final long serialVersionUID = 1L;

            private ArtifactCache() {
                super(16, 0.75f, true);
            }

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CachedChecks> eldest) {
                return size() > ARTIFACT_CACHE_ENTRIES;
            }
        }

        /** One cached verdict per (schemaId, flavor): the compiled checks, or the poison to rethrow. */
        private record CachedChecks(@Nullable List<CompiledValidation> compiled,
                                    @Nullable PermanentTransformException poison) {

            private CachedChecks {
                if ((compiled == null) == (poison == null)) {
                    throw new IllegalArgumentException("exactly one of compiled and poison must be present");
                }
            }

            private static CachedChecks compiled(List<CompiledValidation> compiled) {
                return new CachedChecks(List.copyOf(compiled), null);
            }

            private static CachedChecks poisoned(PermanentTransformException poison) {
                return new CachedChecks(null, poison);
            }
        }

        /** One matched position, converted, retained for the post-walk evaluation pass. */
        private record MatchedPosition(String locator, org.apache.avro.Schema position, CheckValue value) {}
    }
}
