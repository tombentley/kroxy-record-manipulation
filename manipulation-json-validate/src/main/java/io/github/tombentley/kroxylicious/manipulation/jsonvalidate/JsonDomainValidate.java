/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.jsonvalidate;

import java.util.ArrayList;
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

import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonCodec;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonFramedShells;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.path.core.Match;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathCompileException;
import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;
import io.github.tombentley.kroxylicious.manipulation.path.json.JsonPathBinding;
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
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckContext;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckOutcome;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CheckValue;
import io.github.tombentley.kroxylicious.manipulation.validation.check.CompiledValidation;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ProblemCollector;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationEntry;
import io.github.tombentley.kroxylicious.manipulation.validation.check.ValidationSubCheck;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Enforces configured business-domain rules on JSON record members, as a payload-scope step: nest it in an
 * {@code ApplyTo} step targeting {@code recordKey} and/or {@code recordValue}. A rule is a {@code path} plus
 * one or more sub-checks — boolean predicates written in CEL over the value at each position the path
 * selects — and, optionally, an explicit match cardinality per entry ({@code minMatches}/{@code maxMatches}).
 * The typical use is into a cluster where a member that breaks a business constraint must never land.
 *
 * <p>The check never changes the record. On success the member is returned <em>reference-identical</em> — no
 * copy, re-encode or write; the step observes and passes. On failure the step completes exceptionally, which
 * the pipeline turns into a step failure attributed to this plugin, and the filter's {@code onError} policy then
 * applies — produce-side {@code respond} maps it to {@code INVALID_RECORD}. A payload problem (the bytes are
 * not JSON, a member that was not resolved) fails permanently as a
 * {@linkplain SchemaConformanceException}; a member that conformed to its schema but broke a configured rule
 * fails permanently as a {@linkplain ValidationException}. The two are distinguished by type — a business-rule
 * fault is never attributed as a schema/deserialization fault, and vice versa. The enclosing
 * {@code ApplyTo} step adds the member context to the message — this step does not know whether it checks
 * the key or the value.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em> — tombstones pass by default. To fail them, prepend a
 *       {@code FailOnNull} gate in a {@code Chain} nested in the {@code ApplyTo}'s {@code via:}; the gate fails
 *       first, with its own attribution;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not JSON — zero bytes fails with a {@linkplain SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> member ({@code Payload.Bytes}, {@code Payload.SchemaTagged} or
 *       {@code Payload.Tree}) is checked as below.</li>
 * </ul>
 *
 * <p>Two parse modes, discriminated by the presence of {@code service} — and by nothing else:</p>
 * <ul>
 *   <li><strong>{@code service} configured</strong> — the member is a resolved JSON member: a {@code SchemaResolution}
 *       step ahead of this one stripped the framing and tagged the payload with the schema identity. The schema
 *       id is resolved against the named registry (fetch-coalesced, cached per id); the tree is the one the
 *       member already carries — no re-parse. A member that was not resolved fails permanently with a message
 *       naming the missing step. The registry schema is used <em>only</em> for a best-effort warning: when it pins a position the entry's
 *       path can select to a CEL-mappable set of types
 *       ({@code type}/{@code enum}/{@code const}, through {@code anyOf}/{@code oneOf}/{@code allOf} and local
 *       {@code $ref}s), an entry covering only other kinds — or leaving a pinned type uncovered — logs a
 *       warning naming the entry. The warning is never an error, and the artifact is never poisoned: JSON Schema
 *       is open ({@code additionalProperties}, {@code patternProperties}, open objects), and an unpinnable
 *       position simply yields no warning. Conformance is <em>the previous step's job</em> — if schema
 *       enforcement is wanted, run {@code SchemaValidation} first (or after); this plugin never
 *       re-checks it.</li>
 *   <li><strong>{@code service} absent</strong> — the member is unframed strict JSON: no registry, no framing
 *       bytes are read or written, and a framed member fails closed as malformed JSON.</li>
 * </ul>
 *
 * <p>The untyped check model is the designed asymmetry of the JSON plan: there is no schema position typing, so
 * {@code kind:} is a <em>runtime node-class filter</em>, not a compile-time gate. A matched node no sub-check
 * admits is skipped silently (fail-open); the position still counts toward the entry's match set, so
 * {@code minMatches: 1} is the only hard presence guard. Checks compile at plugin-initialization time against an
 * untyped ({@code dyn}) environment — the record path performs zero CEL compilation.</p>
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
 *       plugin: JsonDomainValidate
 *       config:
 *         validations:
 *           - path: $.address.postcode
 *             code: gb-postcode      # optional; machine token for logs/recordErrors (default domain-validation)
 *             minMatches: 1          # required; 0 = when-present, N = at least N. No default — fail-closed
 *             maxMatches: 1          # optional; at most N matches (0 = the path must never match)
 *             checks:
 *               - kind: string       # bool, int, uint, double, string, bytes, timestamp, null, map, list, any
 *                 check: "value.matches('^[A-Za-z]{1,2}[0-9][0-9A-Za-z]? ?[0-9][A-Za-z]{2}$')"
 *                 message: postcode is not a GB format
 * }</pre>
 *
 * <p>In framed mode the config gains {@code service: registry} (the name of the
 * {@code SchemaRegistryClientFactory} named service; the member is Confluent-framed JSON and the registry is
 * consulted — see above) and optionally {@code treeType: jackson2} (the flavor to use; at most one JSON compiler
 * may be loaded per raw type, or configuration fails at startup naming the candidates). {@code treeType} without
 * {@code service} fails configuration — there is no registry to select a flavor against.</p>
 *
 * <p>Two optional maps, <code>readFeatures</code> and <code>deserializationFeatures</code>, relax or adjust the
 * Jackson mapper used to parse the payload — e.g.
 * <code>deserializationFeatures: { FAIL_ON_READING_DUP_TREE_KEY: false }</code> to cope with a peer that emits
 * duplicate keys. Keys are Jackson feature enum constant names; an unknown name fails startup. The defaults are
 * strict (no trailing tokens, no duplicate keys, decimals read exactly, payloads must be UTF-8). Their meaning
 * is the same as for the strict codec — relaxing them relaxes every parse of the payload, not just this
 * check.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = JsonDomainValidate.Config.class)
public final class JsonDomainValidate implements PayloadTransformService<JsonDomainValidate.Config> {

    private static final Logger LOG = LoggerFactory.getLogger(JsonDomainValidate.class);

    /** The raw schema type string the registry reports for JSON schemas. */
    private static final String RAW_JSON = "JSON";

    /** Warn (once, at configuration time) when an entry list is past this size; no hard cap is imposed. */
    private static final int ENTRY_WARNING_THRESHOLD = 100;

    /** Bound on the distinct (schemaId, flavor) pairs the best-effort warning is computed for per plugin instance. */
    private static final int PIN_WARN_CACHE_ENTRIES = 256;

    /**
     * Configuration for the plugin.
     * @param service optional; the name of the {@code SchemaRegistryClientFactory} named service to resolve the
     *               carried schema id against. Absent: the member is unframed strict JSON. Byte-carrying: the member is a
     *               resolved JSON member (a {@code SchemaResolution} + {@code ReadJson} step ahead parsed the member; the tree is the
     *               carried one — no re-parse)
     * @param treeType optional tree-type token pinning the flavor the framed mode uses (matched
     *               case-insensitively, e.g. {@code jackson2}); requires {@code service}. Absent: the single
     *               JSON compiler loaded for the raw type is used; more than one loaded fails configuration
     * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec
     * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec
     * @param validations the entries (required, at least one); see the class Javadoc for the entry shape
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored lists are defensive unmodifiable copies made in the compact constructor")
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String treeType,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<Validation> validations) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (treeType != null) {
                treeType = treeType.trim().toLowerCase(java.util.Locale.ROOT);
                if (treeType.isEmpty()) {
                    throw new PluginConfigurationException(
                            "treeType must not be blank; name a loaded flavor, e.g. treeType: jackson2");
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
            readFeatures = readFeatures == null ? null : Map.copyOf(readFeatures);
            deserializationFeatures = deserializationFeatures == null ? null : Map.copyOf(deserializationFeatures);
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
    public record Validation(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String path,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String code,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long minMatches,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Long maxMatches,
                             @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<SubCheck> checks) {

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
     * @param check the boolean CEL predicate (never blank; at most 4096 UTF-8 bytes); compiled at startup
     *             against an untyped environment ({@code value} and {@code this} as {@code dyn})
     * @param message the static failure message (never blank)
     */
    public record SubCheck(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable JsonNode kind,
                           @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String check,
                           @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String message) {}

    /**
     * Creates the plugin.
     */
    public JsonDomainValidate() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");

        if (config.treeType() != null && (config.service() == null || config.service().isBlank())) {
            throw new PluginConfigurationException(
                    "treeType requires service — there is no registry to select a flavor against (unframed mode)");
        }
        List<CompiledValidation> validations = bindValidations(config.validations());

        final JsonCodec codec;
        try {
            codec = new JsonCodec(config.readFeatures(), config.deserializationFeatures());
        }
        catch (IllegalArgumentException e) {
            throw new PluginConfigurationException(e.getMessage(), e);
        }

        if (config.service() == null) {
            return new JsonDomainValidateTransform(validations, codec, null, null);
        }
        String serviceName = config.service().trim();
        if (serviceName.isEmpty()) {
            throw new PluginConfigurationException(
                    "service must not be blank; name the SchemaRegistryClientFactory service to check against");
        }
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
        TreeType selection = selectTreeType(config.treeType(), client);
        return new JsonDomainValidateTransform(validations, codec, client, selection);
    }

    private static List<CompiledValidation> bindValidations(List<Validation> entries) {
        if (entries == null) {
            throw new PluginConfigurationException(
                    "validations must be configured, at least one entry, e.g. validations: [{ path: $.card.number, "
                            + "minMatches: 1, checks: [{ kind: string, check: \"value.size() == 16\", message: 'card number must be 16 digits' }] }]");
        }
        if (entries.isEmpty()) {
            throw new PluginConfigurationException("validations must not be empty — an entry needs at least one check");
        }
        if (entries.size() > ENTRY_WARNING_THRESHOLD) {
            LOG.warn("{} entries configured; checks compile at startup and run in configured order — "
                    + "large validation sets are the Proxy User's CPU budget",
                    entries.size());
        }
        List<CompiledValidation> compiled = new ArrayList<>(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            Validation bound = entries.get(i);
            String entryLabel = "validations[" + i + "]";
            PathProgram program = compilePath(bound, entryLabel);
            if (bound.minMatches() == null) {
                throw new PluginConfigurationException(
                        entryLabel + ".minMatches is required — 0 means when-present, 1 means required, N means at "
                                + "least N; there is deliberately no default");
            }
            List<ValidationSubCheck> subChecks = bindSubChecks(bound, entryLabel);
            ValidationEntry entry;
            try {
                entry = new ValidationEntry(program, subChecks, bound.code(), bound.minMatches(), bound.maxMatches());
            }
            catch (IllegalArgumentException e) {
                throw new PluginConfigurationException(entryLabel + ": " + e.getMessage(), e);
            }
            final CompiledValidation compiledEntry;
            try {
                compiledEntry = CompiledValidation.untyped(entry);
            }
            catch (io.github.tombentley.kroxylicious.manipulation.validation.check.CheckCompileException e) {
                throw new PluginConfigurationException(entryLabel + ": " + e.getMessage(), e);
            }
            if (compiledEntry.usesAnyCatchAll()) {
                LOG.warn("{} uses 'kind: any'; the specific sub-checks win and the catch-all takes the rest",
                        entryLabel);
            }
            compiled.add(compiledEntry);
        }
        return compiled;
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
                            + "null, map, list, any (or anyOf-style list of them); there is deliberately no default");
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

    private static TreeType selectTreeType(String treeType, SchemaRegistryClient client) {
        if (treeType != null) {
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers().forRawType(RAW_JSON);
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
                        "treeType '" + treeType + "' names no loaded JSON schema compiler; supported tree types: "
                                + (supported.isEmpty() ? "<none>" : supported));
            }
            if (matching.size() > 1) {
                throw new PluginConfigurationException(
                        "treeType '" + treeType + "' is reported by more than one loaded compiler — token names "
                                + "are unique across loaded compilers");
            }
            return matching.get(0).treeType();
        }
        List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> json = client.compilers().forRawType(RAW_JSON);
        if (json.isEmpty()) {
            throw new PluginConfigurationException(
                    "no JSON schema compiler is loaded — the framed mode needs one on the proxy classpath "
                            + "(manipulation-format-json-jackson2)");
        }
        if (json.size() > 1) {
            String candidates = json.stream()
                    .map(compiler -> compiler.treeType().name())
                    .distinct()
                    .sorted()
                    .collect(java.util.stream.Collectors.joining(", "));
            throw new PluginConfigurationException(
                    "more than one JSON schema compiler is loaded (" + candidates + "); configure treeType to name "
                            + "the flavor, or remove one from the classpath");
        }
        return json.get(0).treeType();
    }

    private static final class JsonDomainValidateTransform implements PayloadTransform {

        private final List<CompiledValidation> validations;
        private final JsonCodec codec;
        private final @Nullable SchemaRegistryClient client;
        private final @Nullable TreeType selection;
        /** LRU of already-warned (schemaId, flavor) pairs for the best-effort warning; bounded. */
        private final PinWarnLru pinWarned = new PinWarnLru();

        private JsonDomainValidateTransform(List<CompiledValidation> validations, JsonCodec codec,
                                            @Nullable SchemaRegistryClient client,
                                            @Nullable TreeType selection) {
            this.validations = List.copyOf(validations);
            this.codec = codec;
            this.client = client;
            this.selection = selection;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no framing, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not JSON — fail closed, naming the zero-byte case
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "zero bytes is not a JSON payload"))));
            }
            if (client == null) {
                // unframed: the member is unframed strict JSON — no registry, no framing bytes are read
                final JsonNode tree;
                try {
                    tree = context.read(member, codec);
                }
                catch (RuntimeException e) {
                    return CompletableFuture.failedFuture(notJson());
                }
                try {
                    return CompletableFuture.completedFuture(checkMember(member, tree));
                }
                catch (RuntimeException e) {
                    return CompletableFuture.failedFuture(e);
                }
            }
            // framed: the member must arrive resolved — a resolving + read step ahead of this one parsed the member
            // and tagged the payload with the schema identity; fail closed naming the missing step otherwise
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carried = member.schemaId();
            if (carried == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no schema identity — a deframing step is not configured; "
                                + "prepend SchemaResolution and ReadJson to the pipeline"));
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
            // the recorded per-flavor failure (or its absence) surfaces here, fail closed — never cached as
            // this member's outcome
            JsonSchemaParser artifact = entry.compiledAs(JsonSchemaParser.class, selectFlavor(rawType));
            warnPinsOnce(entry, artifact);
            // the tree: the one the member carries, reached through a codec whose tag matches — zero parses
            // in this step. A payload that is not ours falls back to the strict parse of its unframed bytes.
            @Nullable
            PayloadCodec<JsonNode> shell = shell(member);
            if (shell != null) {
                return checkMember(member, context.read(member, shell));
            }
            final JsonNode tree;
            try {
                tree = codec.read(member.unframedBytes());
            }
            catch (RuntimeException e) {
                throw notJson();
            }
            return checkMember(member, tree);
        }

        /**
         * Builds the shell whose tag matches the carried payload's, when the payload is one of ours — used to
         * reach the carried tree without re-parsing. Null when the payload is not ours (an unframed payload
         * with a foreign tag, or an unsupported framing): the caller falls back to the strict parse.
         */
        @Nullable
        private PayloadCodec<JsonNode> shell(Payload member) {
            @Nullable
            io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing framing = member.framing();
            if (framing == null) {
                return null;
            }
            Long id = intContentId(member.schemaId());
            if (id == null) {
                return null;
            }
            return JsonFramedShells.codecFor(framing, id);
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

        /**
         * Walks every entry over the tree, converts the matched positions, enforces multiplicity and runs the
         * admitted sub-checks. All entries run (collect-all; a member can fail several rules in one go) and the
         * problems are capped at {@value ParseOptions#MAX_PROBLEMS}.
         */
        private Result<Payload> checkMember(Payload member, JsonNode tree) {
            ProblemCollector problems = new ProblemCollector();
            for (CompiledValidation compiled : validations) {
                checkEntry(compiled, tree, problems);
            }
            List<ValidationProblem> assembled = problems.problems();
            if (assembled.isEmpty()) {
                // reference-identical — the member transits untouched
                return Result.value(member);
            }
            throw new ValidationException(assembled);
        }

        private void checkEntry(CompiledValidation compiled, JsonNode tree, ProblemCollector problems) {
            ValidationEntry entry = compiled.entry();
            // Matches are converted per matched position and retained until the walk is done: whether the
            // sub-checks run at all depends on the final match count (minMatches), so evaluation happens after
            // the walk, in a second pass over the retained matches. Conversion allocates per matched position.
            List<MatchedPosition> matches = new ArrayList<>();
            JsonPathBinding.forEachMatch(tree, entry.program(), match -> matches.add(toMatchedPosition(match)));
            long count = matches.size();
            if (compiled.cardinalityFailed(count)) {
                problems.addCardinalityFailure(entry);
                if (!compiled.checkDue(count)) {
                    return; // the minimum failed — there is nothing to check, and no double report
                }
                // the maximum failed — every matched element is still checked (Decision 7)
            }
            CheckValue document = null; // lazily converted once per member, shared by every position
            for (MatchedPosition matched : matches) {
                if (problems.isFull()) {
                    return; // stop converting and evaluating — matches counting is unaffected
                }
                ValidationSubCheck subCheck = compiled.route(matched.value());
                if (subCheck == null) {
                    continue; // the node-class filter: no sub-check admits this node — skipped silently
                }
                if (document == null) {
                    try {
                        document = JsonCheckValues.convert(tree);
                    }
                    catch (ConversionException e) {
                        throw new PermanentTransformException(
                                "the member contains a position of node class " + e.nodeClass()
                                        + " that cannot be represented as a check value");
                    }
                }
                CheckContext context = new CheckContext(matched.locator(), matched.position(), matched.value(), document);
                CheckOutcome outcome = compiled.evaluate(context);
                if (outcome instanceof CheckOutcome.Fail) {
                    problems.addCheckFailure(entry, subCheck, matched.locator());
                }
            }
        }

        private MatchedPosition toMatchedPosition(Match match) {
            String locator = match.locator();
            JsonNode node = (JsonNode) match.value();
            try {
                CheckValue value = JsonCheckValues.convert(node);
                return new MatchedPosition(locator, match.position(), value);
            }
            catch (ConversionException e) {
                throw new PermanentTransformException(
                        "position at '" + boundedLocator(locator) + "' (node class " + e.nodeClass()
                                + ") cannot be represented as a check value");
            }
        }

        /**
         * Computes the pinned-type warning for the artifact once per (schemaId, flavor) — the sibling of the
         * zero-candidate warning, reported the same way (a WARN log naming the entry), never an error, never
         * poisoning. Any failure of the best-effort analysis itself is swallowed to debug.
         */
        private void warnPinsOnce(SchemaEntry entry, JsonSchemaParser artifact) {
            if (validations.isEmpty()) {
                return;
            }
            String key = entry.schemaId() + ":" + selectionToken();
            synchronized (pinWarned) {
                if (pinWarned.containsKey(key)) {
                    return;
                }
                try {
                    JsonNode schemaDocument = artifact.schemaDocument();
                    List<String> findings = PinnedTypes.analyze(schemaDocument, validations);
                    for (String finding : findings) {
                        LOG.warn("framed schema id {} (flavor {}): {}", entry.schemaId(), selectionToken(), finding);
                    }
                }
                catch (RuntimeException | StackOverflowError e) {
                    LOG.debug("pinned-type analysis failed for schema id {}; skipping the best-effort warning",
                            entry.schemaId(), e);
                }
                // record the attempt regardless of outcome — one warning pass per artifact, however it went
                pinWarned.put(key, Boolean.TRUE);
            }
        }

        private String selectionToken() {
            return selection != null ? selection.name() : RAW_JSON;
        }

        private TreeType selectFlavor(String rawType) {
            if (selection != null) {
                return selection;
            }
            List<io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler> loaded = client.compilers().forRawType(rawType);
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

        private static String boundedLocator(String locator) {
            int limit = 256;
            return locator.length() <= limit ? locator : locator.substring(0, limit) + "…";
        }

        private static SchemaConformanceException notJson() {
            // the bytes never reach the exception; the message is static
            return new SchemaConformanceException(List.of(
                    new ValidationProblem("parse", "/", "payload is not valid JSON")));
        }

        /** Bounded access-order LRU holding the (schemaId:flavor) pairs the warning was computed for. */
        private static final class PinWarnLru extends java.util.LinkedHashMap<String, Boolean> {

            private static final long serialVersionUID = 1L;

            private PinWarnLru() {
                super(16, 0.75f, true);
            }

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > PIN_WARN_CACHE_ENTRIES;
            }
        }

        /** One matched position, converted, retained for the post-walk evaluation pass. */
        private record MatchedPosition(String locator, Object position, CheckValue value) {}
    }
}
