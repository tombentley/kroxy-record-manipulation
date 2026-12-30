/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroFramedShells;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompilerConfig;
import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonFramedShells;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaParser;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.CompilerWirings;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClientFactory;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.GlobalId32;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Enforces that records carry Confluent Schema Registry-framed payloads that conform to the registered schema,
 * as a payload-scope step: nest it in an {@code ApplyTo} step targeting {@code recordKey} and/or
 * {@code recordValue}. The typical use is an {@code INTO_CLUSTER} manipulation whose terminal {@code onError}
 * policy is {@code respond} or {@code fail}: non-conforming records are rejected (or the connection is dropped)
 * instead of written to the cluster.
 *
 * <p>This step expects a deframed member: a {@code Deframe} step ahead of it in the same pipeline strips the
 * framing and tags the payload with the schema identity; this step consumes that tag. A member that was not
 * deframed fails permanently with a message naming the missing step.</p>
 *
 * <p>The check never changes the record. On success the member is returned <em>reference-identical</em> — no
 * copy, re-encode or write; the step observes and passes. On failure the step completes exceptionally, which
 * the pipeline turns into a step failure attributed to this plugin, and the filter's {@code onError} policy then
 * applies. A payload problem (a member that was not deframed, conformance, an id the registry does not know, a schema the registry
 * serves that cannot be parsed or compiled, a non-404 4xx from the registry, an unsupported schema type) fails
 * the member with a {@linkplain PermanentTransformException permanent} failure — produce-side {@code respond}
 * maps it to {@code INVALID_RECORD}. A registry transport failure (unreachable, timeout, 5xx) fails the member
 * with a {@linkplain TemporaryTransformException temporary} failure — produce-side {@code respond} maps it to the
 * retriable {@code UNKNOWN_SERVER_ERROR}. The failure categories travel on the shared exception types themselves
 * ({@code SchemaNotFoundException} and {@code RegistryContentException} are permanent;
 * {@code RegistryUnavailableException} is temporary), so this plugin, the shared registry client and the codecs
 * categorise identically. The enclosing {@code ApplyTo} step adds the member context to the message — this step
 * does not know whether it validates the key or the value.</p>
 *
 * <p>What is checked, per member the enclosing {@code ApplyTo} targets:</p>
 * <ul>
 *   <li>the member was deframed — it carries a schema identity ({@code Payload#schemaId()});</li>
 *   <li>the schema id is registered in the configured registry;</li>
 *   <li>the payload conforms to that schema, per the flavor selected (see {@code treeType} below).
 *       For {@code AVRO} the carried tree is validated against the compiled schema when the member is one of
 *       ours — the tree decoded at the head of the pipeline is checked as it is, including after edits by
 *       earlier steps (structural conformance: record fields by position, unions resolved exactly as the
 *       writer resolves them, enum symbols within the schema's symbols, fixed bytes of exactly the schema's
 *       size, {@code int} values within int32 and whole); a payload that is not one of ours (a foreign tag or
 *       an unsupported framing) is re-decoded from its unframed bytes with an allocation-free pre-flight
 *       walk — no datum graph is materialized, so a payload's declared repetition counts drive no
 *       allocations; a payload may declare at most {@code avroMaxDecodedItems} array/map elements in total
 *       (default {@code 1000000}, {@code 0} disables the bound). For {@code JSON} the carried
 *       tree is validated against the compiled schema — the artifact's own strict parse is not re-run; the tree
 *       parsed at the head of the pipeline is checked as it is, including after edits by earlier steps (the
 *       dialect declared by the schema's {@code $schema} keyword is honoured, defaulting to draft 2020-12; an
 *       unrecognised {@code $schema} fails the check).</li>
 * </ul>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection or framing</em> — tombstones pass by default. To fail them,
 *       prepend a {@code FailOnNull} gate in a {@code Chain} nested in the {@code ApplyTo}'s {@code via:}; the
 *       gate fails first, with its own attribution;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not conformant — zero bytes fails with a {@linkplain SchemaConformanceException SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> member ({@code Payload.Bytes}, {@code Payload.SchemaTagged} or
 *       {@code Payload.Tree}) is checked as above.</li>
 * </ul>
 *
 * <p>Schemas are fetched once per id and cached by the shared {@code SchemaRegistryClient} service; the schema is
 * compiled at fetch time, never per record. Fetch and compilation never happen on the calling thread; the fetch
 * is awaited via the returned stage — records referencing one uncached id are coalesced onto a single fetch, so
 * the assembly thread never blocks on the registry. The schema cache is bounded — see the {@code SchemaRegistryClientFactory} configuration. Unknown ids
 * and broken (unparseable) registry-served schemas are both cached for {@code negativeCacheTtl} — the latter as
 * poison entries, so a hot topic referencing an immutable-but-broken id does not re-fetch and re-compile per record.</p>
 *
 * <p>The step never produces {@code Result.Clear} and its {@code PayloadParser}s never produce one either:
 * clearing a member is a pipeline decision made by a stage, not by this one. Failure messages carry no payload
 * content: conformance problems are a code (a token), a bounded locator and a static message synthesized from the
 * failing constraint — never the validator's or decoder's own message text.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue     # recordKey and recordValue are supported; configure one ApplyTo per member
 *     via:
 *       plugin: SchemaRegistryValidate
 *       config:
 *         service: registry             # required; name of the named service (SchemaRegistryClientFactory) to check against
 *         avroMaxDecodedItems: 1000000  # optional; bound on array/map elements an AVRO payload may declare (default 1000000; 0 disables)
 *         treeType: avro-generic        # optional; the flavor to validate against (see below)
 *         compilerDefaults:              # optional; per-step compiler wirings — replaces the filter-wide entry
 *           - plugin: AvroSchemaCompiler  #   for the same compiler, wholesale; same shape as the service's
 *             config: { preFlightWalk: false }
 * }</pre>
 *
 * <p>{@code treeType} selects the flavor the member is validated against, by tree-type token (matched
 * case-insensitively). Absent: for each raw schema type, the only loaded compiler for that type is used — if a
 * raw type has more than one loaded compiler, configuration fails at startup naming the candidates (the Proxy
 * User names the flavor or removes one from the classpath). Present: the named flavor is pinned — an unknown
 * token fails configuration listing the supported names; a token reported by more than one loaded compiler fails
 * configuration naming the candidates; a raw type whose compiled artifacts carry no flavor for the pinned token
 * fails its members permanently at record time.</p>
 *
 * <p>{@code avroMaxDecodedItems} becomes {@code formatLimits["avro.maxDeclaredItems"]} on the parse call. Set
 * explicitly with no loaded {@code AVRO} schema compiler declaring the key, configuration fails naming the loaded
 * compilers. The bound — and the pre-flight walk toggle it belongs to — protects the byte path: the head of the
 * pipeline ({@code Deframe}) decodes every member exactly once with it on, and this step falls back to it only
 * for a payload that is not one of ours; a payload carrying the tree is validated from the tree, so no declared
 * repetition counts exist to bound there. The compiler wirings bound on the registry service ({@code compilerDefaults}, filter-wide) and on
 * this step ({@code compilerDefaults}, a sibling of {@code service:}, same {@code {plugin, config}} shape,
 * bound the same way at parse time) are consumed by this step: the <em>effective</em> wiring for the built-in
 * Avro compiler is the step's entry when the step binds one, else the filter-wide entry, else the built-in
 * default — a step entry replaces the filter-wide entry for the same compiler <strong>wholesale</strong>:
 * unrestated fields take the built-in defaults, never the filter-wide values (no field merging). Unnamed
 * compilers keep the filter-wide wiring; other compilers' filter-wide wirings are untouched. Each step-bound
 * wiring is initialised exactly once per step scope before first use — {@code initialize(config)} produces
 * the opaque, value-equal wiring token, {@code create(token)} the compiling instance (the enumerated factory
 * instance is never used for work); two scopes binding identical configs produce equal wiring tokens. An
 * unknown entry name, two entries resolving to the same compiler, or an entry whose configuration cannot be
 * bound fails startup naming the entry and the loaded names. The filter-wide {@code preFlightWalk: false} on
 * {@code AvroSchemaCompiler} turns the pre-flight walk off for scopes that bind nothing themselves (it becomes
 * {@code formatLimits["avro.preFlightWalk"]}); an unconfigured compiler runs on its built-in default — the
 * walk is on.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = SchemaRegistryValidate.Config.class)
public final class SchemaRegistryValidate implements PayloadTransformService<SchemaRegistryValidate.Config> {

    /**
     * Configuration for the plugin.
     * @param service the name of the {@code SchemaRegistryClientFactory} named service to check against (required)
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements an {@code AVRO} payload may
     *        declare on the byte path (default {@code 1000000}; {@code 0} disables the bound). A member carrying its tree is validated from the tree — the bound does not apply there; the head of the
     *        pipeline decodes it exactly once with this bound on. The walk itself allocates nothing; the
     *        bound is what stops a tiny payload declaring an unbounded number of zero-byte elements. Avro's own
     *        {@code org.apache.avro.limits.*} system properties, if set, apply in addition
     * @param treeType optional tree-type token pinning the flavor members are validated against (matched
     *        case-insensitively, e.g. {@code avro-generic}, {@code jackson2}); see the class javadoc for the
     *        selection rules and failure modes
     * @param compilerDefaults optional per-step compiler wirings — a sibling of {@code service:}, the same
     *        {@code {plugin, config}} shape as the service's filter-wide {@code compilerDefaults} (the
     *        {@code plugin} member names the {@code SchemaCompiler} implementation; {@code config} is bound
     *        strictly against that plugin's {@code @Plugin(configType = …)} at configuration-parse time, so an
     *        unknown implementation name, an unknown key in the block or a missing {@code config} fails the
     *        configuration parse before this step is created). A step entry replaces the filter-wide entry for
     *        the same compiler <em>wholesale</em> — unrestated fields take the built-in defaults, never the
     *        filter-wide values (no field merging). Compilers the step does not name keep the filter-wide
     *        wiring (or the built-in default). Each bound wiring is initialised exactly once per step scope
     *        before first use — {@code initialize(config)} then {@code create(token)}; see the class
     *        javadoc for the resolution rules
     */
    public record Config(@JsonProperty @Nullable String service,
                         @JsonProperty @Nullable Integer avroMaxDecodedItems,
                         @JsonProperty @Nullable String treeType,
                         @JsonProperty @Nullable List<SchemaRegistryClientFactory.CompilerDefault> compilerDefaults) {

        /** Normalises and validates the members at binding time. */
        public Config {
            if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
            }
            if (treeType != null) {
                treeType = treeType.trim().toLowerCase(Locale.ROOT);
                if (treeType.isEmpty()) {
                    throw new PluginConfigurationException(
                            "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
                }
            }
            if (compilerDefaults != null) {
                for (SchemaRegistryClientFactory.CompilerDefault entry : compilerDefaults) {
                    Objects.requireNonNull(entry, "compilerDefaults must not contain null entries");
                }
            }
            compilerDefaults = compilerDefaults == null ? null : List.copyOf(compilerDefaults);
        }
    }

    /** Bound on declared array/map elements an Avro payload may carry (default {@code 1_000_000}; {@code 0} disables). */
    private static final long DEFAULT_AVRO_MAX_ITEMS = 1_000_000;

    /** The format-limit key the built-in Avro artifact honours for the pre-flight walk toggle. */
    private static final String AVRO_PRE_FLIGHT_WALK_LIMIT = "avro.preFlightWalk";

    /** The format-limit key the built-in Avro artifact honours for the declared-items budget. */
    private static final String AVRO_MAX_DECLARED_ITEMS_LIMIT = "avro.maxDeclaredItems";

    /**
     * Creates the plugin.
     */
    public SchemaRegistryValidate() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        String serviceName = requireService(config.service());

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

        List<SchemaCompiler> loaded = client.compilers().all();
        // the step's own compilerDefaults block replaces the filter-wide entry for the same compiler
        // wholesale; validate and initialise each bound wiring exactly once, before first use
        Map<Class<?>, SchemaRegistryClientFactory.CompilerDefault> stepBound = resolveStepWirings(config.compilerDefaults(), loaded);
        ParseOptions parseOptions = parseOptions(config, loaded, client, stepBound);
        TreeType pinnedToken = selectTreeType(config.treeType(), loaded);
        return new ValidateTransform(client, parseOptions, pinnedToken);
    }

    private static String requireService(String service) {
        if (service == null || service.isBlank()) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service to check against");
        }
        return service.trim();
    }

    /**
     * Resolves the step's {@code compilerDefaults} block against the loaded compilers — an entry naming no
     * loaded compiler, an entry naming more than one, or two entries resolving to the same compiler fails
     * configuration naming the entry and the loaded names. Every bound wiring is then initialised exactly once,
     * in configured order, before the step is used for any record — {@code initialize(config)} then
     * {@code create(token)}. Returns the bound entries keyed by the loaded compiler's class, for the
     * effective-wiring lookup on the parse call.
     */
    private static Map<Class<?>, SchemaRegistryClientFactory.CompilerDefault> resolveStepWirings(
                                                                                                 @Nullable List<SchemaRegistryClientFactory.CompilerDefault> stepDefaults,
                                                                                                 List<SchemaCompiler> loaded) {
        if (stepDefaults == null) {
            return Map.of();
        }
        Map<Class<?>, SchemaRegistryClientFactory.CompilerDefault> boundByClass = new LinkedHashMap<>();
        Map<Class<?>, SchemaCompiler> matchedByClass = new LinkedHashMap<>();
        for (SchemaRegistryClientFactory.CompilerDefault entry : stepDefaults) {
            List<SchemaCompiler> matches = loaded.stream()
                    .filter(compiler -> matches(compiler.getClass(), entry.plugin()))
                    .toList();
            if (matches.isEmpty()) {
                throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                        + "' in the step names no loaded schema compiler; loaded schema compilers: "
                        + describe(loaded));
            }
            if (matches.size() > 1) {
                throw new PluginConfigurationException("compilerDefaults entry '" + entry.plugin()
                        + "' in the step names more than one loaded schema compiler: " + describe(matches)
                        + " — use the fully qualified class name");
            }
            SchemaCompiler compiler = matches.get(0);
            SchemaRegistryClientFactory.CompilerDefault previous = boundByClass.putIfAbsent(compiler.getClass(), entry);
            if (previous != null) {
                throw new PluginConfigurationException("compilerDefaults has duplicate entries for schema compiler '"
                        + entry.plugin() + "' in the step (as '" + previous.plugin() + "' and '" + entry.plugin()
                        + "'); loaded schema compilers: " + describe(loaded));
            }
            matchedByClass.put(compiler.getClass(), compiler);
        }
        // initialise each bound wiring exactly once per step scope, in configured order, before first use
        for (Map.Entry<Class<?>, SchemaRegistryClientFactory.CompilerDefault> bound : boundByClass.entrySet()) {
            CompilerWirings.wire(matchedByClass.get(bound.getKey()), bound.getValue(), "step");
        }
        return boundByClass;
    }

    /**
     * An implementation name matches a loaded compiler when it equals the simple or the fully qualified name of
     * the loaded class, or of any of its superclasses — a filter-wide wiring creates a distinct compiling
     * instance whose class may extend the enumerated implementation (the runtime's reported name still names
     * the implementation it replaced).
     */
    private static boolean matches(Class<?> loadedClass, String implementationName) {
        for (Class<?> type = loadedClass; type != null && type != Object.class; type = type.getSuperclass()) {
            if (type.getSimpleName().equals(implementationName) || type.getName().equals(implementationName)) {
                return true;
            }
        }
        return false;
    }

    private static ParseOptions parseOptions(Config config, List<SchemaCompiler> loaded, SchemaRegistryClient client,
                                             Map<Class<?>, SchemaRegistryClientFactory.CompilerDefault> stepBound) {
        long avroMaxItems = config.avroMaxDecodedItems() != null
                ? config.avroMaxDecodedItems().longValue()
                : DEFAULT_AVRO_MAX_ITEMS;
        if (config.avroMaxDecodedItems() != null) {
            // an explicit bound must land on an artifact that honours the key — no loaded AVRO compiler
            // declaring it means the bound would silently do nothing
            boolean declared = loaded.stream()
                    .filter(compiler -> "AVRO".equalsIgnoreCase(compiler.rawSchemaType()))
                    .anyMatch(compiler -> compiler.formatLimitKeys().contains(AVRO_MAX_DECLARED_ITEMS_LIMIT));
            if (!declared) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems is set, but no loaded AVRO schema compiler declares the '"
                                + AVRO_MAX_DECLARED_ITEMS_LIMIT + "' format limit; loaded schema compilers: "
                                + describe(loaded));
            }
        }
        Map<String, Long> limits = new LinkedHashMap<>();
        limits.put(AVRO_MAX_DECLARED_ITEMS_LIMIT, avroMaxItems);
        // the built-in Avro compiler's wiring rides the parse call; the step's own binding, when present,
        // replaces the filter-wide entry wholesale (unrestated fields take the built-in defaults) — the
        // built-in Avro compiler is the only wiring this step knows how to translate
        SchemaRegistryClientFactory.CompilerDefault stepAvro = stepBound.get(AvroSchemaCompiler.class);
        Object wiring = stepAvro != null ? stepAvro.config() : null;
        if (stepAvro == null) {
            wiring = client.compilerWiring(AvroSchemaCompiler.class.getSimpleName());
            if (wiring == null) {
                wiring = client.compilerWiring(AvroSchemaCompiler.class.getName());
            }
        }
        if (wiring instanceof AvroSchemaCompilerConfig avro) {
            limits.put(AVRO_PRE_FLIGHT_WALK_LIMIT, avro.effectivePreFlightWalk() ? 1L : 0L);
        }
        return new ParseOptions(1, limits);
    }

    private static TreeType selectTreeType(String treeType, List<SchemaCompiler> loaded) {
        if (treeType != null) {
            List<SchemaCompiler> matching = loaded.stream()
                    .filter(compiler -> compiler.treeType().name().equalsIgnoreCase(treeType))
                    .toList();
            if (matching.isEmpty()) {
                throw new PluginConfigurationException(
                        "treeType '" + treeType + "' names no loaded schema compiler; supported tree types: "
                                + supportedNames(loaded));
            }
            if (matching.size() > 1) {
                throw new PluginConfigurationException(
                        "treeType '" + treeType + "' is reported by more than one loaded compiler: "
                                + describe(matching) + " — token names are unique across loaded compilers");
            }
            return matching.get(0).treeType();
        }
        // no pin: every raw type must resolve to exactly one loaded compiler, or records of that type
        // would pick a flavor by classpath order — fail at startup naming the candidates
        Map<String, List<SchemaCompiler>> byRawType = new LinkedHashMap<>();
        for (SchemaCompiler compiler : loaded) {
            byRawType.computeIfAbsent(compiler.rawSchemaType().toLowerCase(Locale.ROOT),
                    key -> new ArrayList<>()).add(compiler);
        }
        for (List<SchemaCompiler> candidates : byRawType.values()) {
            if (candidates.size() > 1) {
                throw new PluginConfigurationException(
                        "more than one schema compiler is loaded for raw type '"
                                + candidates.get(0).rawSchemaType() + "': "
                                + describeWithTokens(candidates)
                                + " — configure treeType to name the flavor, or remove one compiler from the classpath");
            }
        }
        return null;
    }

    private static String supportedNames(List<SchemaCompiler> loaded) {
        if (loaded.isEmpty()) {
            return "<none>";
        }
        return loaded.stream()
                .map(compiler -> compiler.treeType().name())
                .distinct()
                .sorted()
                .collect(Collectors.joining(", "));
    }

    private static String describe(List<SchemaCompiler> compilers) {
        if (compilers.isEmpty()) {
            return "<none>";
        }
        return compilers.stream()
                .map(SchemaCompilers::describe)
                .collect(Collectors.joining("; "));
    }

    private static String describeWithTokens(List<SchemaCompiler> compilers) {
        return compilers.stream()
                .map(compiler -> compiler.treeType().name() + " — "
                        + SchemaCompilers.describe(compiler))
                .collect(Collectors.joining("; "));
    }

    private static final class ValidateTransform implements PayloadTransform {

        private final SchemaRegistryClient client;
        private final ParseOptions parseOptions;
        /** The flavor pinned by {@code treeType}, or null to use the single loaded compiler per raw type. */
        @Nullable
        private final TreeType selection;

        private ValidateTransform(SchemaRegistryClient client, ParseOptions parseOptions,
                                  @Nullable TreeType selection) {
            this.client = client;
            this.parseOptions = parseOptions;
            this.selection = selection;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no framing, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a conformant payload for any schema; validate fails closed
                return CompletableFuture.failedFuture(new SchemaConformanceException(
                        List.of(new ValidationProblem("empty", "/", "zero bytes is not a conformant payload"))));
            }
            // byte-carrying member: the member must arrive deframed — a deframing step ahead of this one has
            // already stripped the framing and tagged the payload with the schema identity. Fail closed with
            // a message naming the missing step otherwise.
            SchemaId carried = member.schemaId();
            if (carried == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "member carries no schema identity — a deframing step is not configured; "
                                + "prepend Deframe (manipulation-frame) to the pipeline"));
            }
            Long contentId = intContentId(carried);
            if (contentId == null) {
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "the member carries a non-registry schema identity (" + carried.getClass().getSimpleName()
                                + "); this step validates registry content ids"));
            }
            // the bytes are valid only for the duration of this invocation and must not escape to another
            // thread, so the payload is copied and the check runs on the client's fetch executor (or inline,
            // when the schema is already cached)
            ByteBuffer unframed = member.unframedBytes();
            return client.schemaForIdAsync(contentId.intValue())
                    .thenApply(entry -> validate(member, entry, unframed, context));
        }

        private Result<Payload> validate(Payload member, SchemaEntry entry, ByteBuffer unframed,
                                         PayloadContext context) {
            String rawType = entry.rawSchemaType();
            // the recorded per-flavor failure (or its absence) surfaces here, fail closed — never cached
            // as this member's outcome, and never typed as registry content when it is this member's non-conformance
            PayloadParser<?> parser = entry.compiledAs(PayloadParser.class, selectFlavor(rawType));
            final Result<?> result;
            try {
                if (parser instanceof JsonSchemaParser jsonArtifact) {
                    // validate the carried tree when the payload is one of ours (one parse per member);
                    // fall back to a full parse for a payload that is not
                    PayloadCodec<JsonNode> shell = jsonShell(member);
                    if (shell != null) {
                        JsonNode tree = context.read(member, shell);
                        result = jsonArtifact.validate(tree, parseOptions);
                    }
                    else {
                        result = jsonArtifact.parse(unframed, parseOptions);
                    }
                }
                else if (parser instanceof AvroSchemaParser avroArtifact) {
                    // validate the carried tree when the payload is one of ours (one decode per member);
                    // fall back to a bounded re-decode for a payload that is not
                    PayloadCodec<Object> shell = avroShell(member, avroArtifact);
                    if (shell != null) {
                        Object tree = context.read(member, shell);
                        result = avroArtifact.validate(tree, parseOptions);
                    }
                    else {
                        result = avroArtifact.parse(unframed, parseOptions);
                    }
                }
                else {
                    // any third-party artifact: re-decode from the unframed bytes — for the payload
                    // Deframe produces this is byte-identical to the member's payload bytes
                    result = parser.parse(unframed, parseOptions);
                }
            }
            catch (RuntimeException | StackOverflowError e) {
                // an artifact that throws anyway is a bug or a broken plugin — a permanent failure with a
                // static message (no payload content); the bridge attributes it to this step and the member
                throw new PermanentTransformException(
                        "payload failed to decode (schema compiler's parser threw)", e);
            }
            if (result instanceof Result.Problems<?> problems) {
                // non-conformance is data, not a registry content fault — it is never cached, never attributed
                // to the schema id; the problems are capped and carry no payload content beyond the bounded locator
                throw new SchemaConformanceException(problems.problems());
            }
            if (!(result instanceof Result.Value<?>)) {
                // a parser violating its contract (Result.Clear, or null) — a permanent failure, static message
                throw new PermanentTransformException(
                        "schema compiler's parser returned a result a parser never produces");
            }
            // observe-only: the member is returned reference-identical — no copy, re-encode or write
            return Result.value(member);
        }

        /**
         * Builds the shell whose tag matches the carried payload's, when the payload is one of ours — used to
         * reach the carried tree without re-parsing. Null when the payload is not ours (an unframed payload with
         * a foreign tag) or the framing is unsupported: the caller falls back to a full parse.
         */
        @Nullable
        private PayloadCodec<JsonNode> jsonShell(Payload member) {
            @Nullable
            Framing framing = member.framing();
            if (framing == null) {
                return null;
            }
            Long id = intContentId(member.schemaId());
            if (id == null) {
                return null;
            }
            return JsonFramedShells.codecFor(framing, id);
        }

        /**
         * Builds the Avro shell whose tag matches the carried payload's, when the payload is one of ours — used
         * to reach the carried datum without a second decode. Null when the framing descriptor is missing, the
         * identity is not a registry content id, or the (family, encoding) pair has no shell in
         * {@code manipulation-format-avro-generic}: the caller falls back to a bounded re-decode of the
         * unframed bytes. The encoding token rides the framing descriptor, so a member re-framed to another
         * encoding ({@code Reframe}) is matched by construction.
         */
        @Nullable
        private PayloadCodec<Object> avroShell(Payload member, AvroSchemaParser artifact) {
            @Nullable
            Framing framing = member.framing();
            if (framing == null) {
                return null;
            }
            Long id = intContentId(member.schemaId());
            if (id == null) {
                return null;
            }
            return AvroFramedShells.codecFor(framing, id, artifact.schema(), framing.encoding());
        }

        /** The 32-bit content id of a registry-id identity, or null for anything else (a foreign or file-mode id). */
        private static @Nullable Long intContentId(@Nullable SchemaId carried) {
            if (carried instanceof ContentId contentId) {
                return (long) contentId.value();
            }
            if (carried instanceof GlobalId32 globalId) {
                return (long) globalId.value();
            }
            return null;
        }

        private TreeType selectFlavor(String rawType) {
            if (selection != null) {
                return selection;
            }
            List<SchemaCompiler> loaded = client.compilers().forRawType(rawType);
            if (loaded.isEmpty()) {
                String supported = client.compilers().all().stream()
                        .map(compiler -> compiler.rawSchemaType().toUpperCase(Locale.ROOT))
                        .distinct()
                        .sorted()
                        .collect(Collectors.joining(", "));
                throw new PermanentTransformException(
                        "no loaded schema compiler for raw schema type '" + rawType + "'"
                                + (supported.isEmpty() ? "; no schema compilers are loaded" : "; loaded raw types: " + supported));
            }
            // configure-time symmetry: exactly one compiler per raw type when no token is pinned
            return loaded.get(0).treeType();
        }
    }
}
