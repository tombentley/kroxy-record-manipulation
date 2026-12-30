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
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaParser;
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
 * <p>The member decides how it is read — never the configuration:</p>
 * <ul>
 *   <li><strong>a resolved member</strong> ({@code Payload.Tree} carrying the identity a
 *       {@code SchemaResolution} + {@code ReadJson} head attached) — the tree the read step produced is the one
 *       checked, through {@code Payload#tree()}; no re-parse, no registry call. The carried entry — when the
 *       member carries one — is used <em>only</em> for a best-effort warning: when it pins a position the
 *       entry's path can select to a CEL-mappable set of types
 *       ({@code type}/{@code enum}/{@code const}, through {@code anyOf}/{@code oneOf}/{@code allOf} and local
 *       {@code $ref}s), an entry covering only other kinds — or leaving a pinned type uncovered — logs a
 *       warning naming the entry. The warning is never an error, and the artifact is never poisoned: JSON Schema
 *       is open ({@code additionalProperties}, {@code patternProperties}, open objects), and an unpinnable
 *       position simply yields no warning. A member carrying no identity (a schemaless pipeline with
 *       {@code ReadJson} ahead of this step) is checked the same way, without the warning. A member carrying
 *       a non-JSON identity fails permanently naming the raw type. Conformance is <em>the previous step's
 *       job</em> — if schema enforcement is wanted, run {@code SchemaValidation} first (or after); this
 *       plugin never re-checks it.</li>
 *   <li><strong>an unframed member</strong> ({@code Payload.Bytes}) — the member is unframed strict JSON: no
 *       registry, no framing bytes are read or written, parsed here once (with {@code readFeatures} /
 *       {@code deserializationFeatures} when set). A framed member arrives as a {@code Tree} after
 *       {@code ReadJson}, so framing bytes never reach the strict parse.</li>
 *   <li><strong>anything else</strong> fails permanently naming the case: {@code Payload.SchemaTagged} — the
 *       read step is missing (configure {@code ReadJson} between the resolving step and this one); a tree
 *       that is not a Jackson {@code JsonNode} — not produced by a JSON reader; {@code Payload.Empty} —
 *       zero bytes is not JSON.</li>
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

    /** Warn (once, at configuration time) when an entry list is past this size; no hard cap is imposed. */
    private static final int ENTRY_WARNING_THRESHOLD = 100;

    /** Bound on the distinct (schemaId, flavor) pairs the best-effort warning is computed for per plugin instance. */
    private static final int PIN_WARN_CACHE_ENTRIES = 256;

    /**
     * Configuration for the plugin.
     * @param readFeatures optional {@code JsonReadFeature} overrides by enum-constant name, applied to the codec
     *        used for unframed {@code Payload.Bytes} members; a resolved member's tree is validated as carried,
     *        never re-parsed, so the maps do not apply to it
     * @param deserializationFeatures optional {@code DeserializationFeature} overrides by enum-constant name, applied to the codec
     * @param validations the entries (required, at least one); see the class Javadoc for the entry shape
     */
    @edu.umd.cs.findbugs.annotations.SuppressFBWarnings(value = "EI_EXPOSE_REP", justification = "the stored lists are defensive unmodifiable copies made in the compact constructor")
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> readFeatures,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Map<String, Boolean> deserializationFeatures,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<Validation> validations) {

        /** Normalises and validates the members at binding time. */
        public Config {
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

        List<CompiledValidation> validations = bindValidations(config.validations());

        final JsonCodec codec;
        try {
            codec = new JsonCodec(config.readFeatures(), config.deserializationFeatures());
        }
        catch (IllegalArgumentException e) {
            throw new PluginConfigurationException(e.getMessage(), e);
        }

        return new JsonDomainValidateTransform(validations, codec);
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

    private static final class JsonDomainValidateTransform implements PayloadTransform {

        private final List<CompiledValidation> validations;
        private final JsonCodec codec;
        /** LRU of already-warned (schemaId, flavor) pairs for the best-effort warning; bounded. */
        private final PinWarnLru pinWarned = new PinWarnLru();

        private JsonDomainValidateTransform(List<CompiledValidation> validations, JsonCodec codec) {
            this.validations = List.copyOf(validations);
            this.codec = codec;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            Objects.requireNonNull(context, "context must not be null");
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no framing, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not JSON — fail closed, naming the zero-byte case
                return CompletableFuture.failedFuture(new SchemaConformanceException(List.of(
                        new ValidationProblem("parse", "/", "zero bytes is not a JSON payload"))));
            }
            final Result<Payload> result;
            try {
                result = applyMember(member, context);
            }
            catch (RuntimeException | StackOverflowError e) {
                // includes the fail-closed permanent failures (naming the case) and any artifact defect —
                // the enclosing ApplyTo attributes the failure to this step
                return CompletableFuture.failedFuture(e);
            }
            return CompletableFuture.completedFuture(result);
        }

        private Result<Payload> applyMember(Payload member, PayloadContext context) {
            if (member instanceof Payload.SchemaTagged) {
                // the resolving step ran but nothing read the member — a pipeline wiring mistake; fail loudly
                throw new PermanentTransformException(
                        "member arrives as a SchemaTagged payload — this plugin checks the tree a read step "
                                + "produces; configure a read step (e.g. ReadJson) between the resolving step "
                                + "and this one");
            }
            if (!(member instanceof Payload.Tree tree)) {
                // an unframed member (Payload.Bytes) — unframed strict JSON; no registry, no framing bytes.
                // The codec parse doubles as the strictness gate — bytes that are not JSON fail closed here.
                final JsonNode parsed;
                try {
                    parsed = context.read(member, codec);
                }
                catch (RuntimeException e) {
                    throw notJson();
                }
                return checkMember(member, parsed);
            }
            // a resolved (or schemaless) member — the tree the read step produced, reached through
            // Payload#tree(): no re-parse, no registry call
            Object carried = tree.tree();
            if (!(carried instanceof JsonNode jsonTree)) {
                throw new PermanentTransformException(
                        "the carried tree is not a Jackson JsonNode — this member was not produced by a JSON "
                                + "reader; this plugin checks the tree ReadJson produces");
            }
            SchemaEntry entry = carriedJsonEntry(member);
            if (entry != null) {
                warnPinsOnce(entry);
            }
            return checkMember(member, jsonTree);
        }

        /**
         * The carried entry of a JSON {@code Tree} member, coherence-checked — or null when the member carries
         * no identity (a schemaless pipeline with {@code ReadJson} ahead). A member carrying a resolved
         * representation that is not a manipulation {@code SchemaEntry}, or one whose identity disagrees with
         * the entry, or one of a raw type other than JSON, fails permanently naming the case.
         */
        private @Nullable SchemaEntry carriedJsonEntry(Payload member) {
            Object resolved = member.resolvedSchema();
            @Nullable
            String rawType = member.rawSchemaType();
            if (resolved == null) {
                if (rawType != null && !"JSON".equalsIgnoreCase(rawType.trim())) {
                    throw new PermanentTransformException(
                            "the member carries a raw schema type '" + bounded(rawType)
                                    + "' but no resolved schema — this plugin checks JSON members only");
                }
                return null;
            }
            if (!(resolved instanceof SchemaEntry entry)) {
                throw new PermanentTransformException(
                        "member carries a resolved schema of type " + resolved.getClass().getSimpleName()
                                + ", not a manipulation SchemaEntry — this plugin consumes the artifact the "
                                + "built-in JSON compiler produces");
            }
            @Nullable
            io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId carried = member.schemaId();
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
                                + "' — this plugin checks JSON members only");
            }
            return entry;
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
         * Computes the pinned-type warning for the entry once per (schemaId, flavor) — the sibling of the
         * zero-candidate warning, reported the same way (a WARN log naming the entry), never an error, never
         * poisoning. Best-effort by construction: an entry carrying no JSON flavor (one loaded compiler per raw
         * type is the norm; more than one is ambiguous) yields no warning. Any failure of the analysis itself
         * is swallowed to debug.
         */
        private void warnPinsOnce(SchemaEntry entry) {
            if (validations.isEmpty()) {
                return;
            }
            String key = entry.schemaId().toString();
            synchronized (pinWarned) {
                if (pinWarned.containsKey(key)) {
                    return;
                }
                try {
                    JsonSchemaParser artifact = singleJsonArtifact(entry);
                    if (artifact != null) {
                        List<String> findings = PinnedTypes.analyze(artifact.schemaDocument(), validations);
                        for (String finding : findings) {
                            LOG.warn("schema id {}: {}", entry.schemaId(), finding);
                        }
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

        /**
         * The JSON artifact the entry carries when exactly one flavor yields one; null otherwise (skip the
         * warning — the analysis is best-effort, and a poisoned or ambiguous artifact never fails the member).
         */
        private static @Nullable JsonSchemaParser singleJsonArtifact(SchemaEntry entry) {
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
                    return null; // more than one JSON artifact — ambiguous, no warning
                }
                found = artifact;
            }
            return found;
        }

        private static String bounded(String value) {
            int limit = 64;
            return value.length() <= limit ? value : value.substring(0, limit) + "…";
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
