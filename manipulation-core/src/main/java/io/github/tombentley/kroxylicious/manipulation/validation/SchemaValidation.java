/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.SchemaConformanceException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadValidatingParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Enforces that records carry payloads whose carried tree conforms to the schema resolved for it — as a
 * payload-scope step: nest it in an {@code ApplyTo} step targeting {@code recordKey} and/or {@code recordValue}.
 * The typical use is an {@code INTO_CLUSTER} manipulation whose terminal {@code onError} policy is
 * {@code respond} or {@code fail}: non-conforming records are rejected (or the connection is dropped) instead
 * of written to the cluster.
 *
 * <p>This step expects a {@code Payload.Tree}: a resolving step ahead of it in the same pipeline attached the
 * schema identity and its entry (e.g. {@code SchemaResolution}), and a read step parsed the member exactly once
 * (e.g. {@code ReadAvro}, {@code ReadJson}). The carried entry is authoritative — the step never talks to a
 * registry, never fetches and never compiles anything; it checks the tree the pipeline already carries against
 * the validating artifact the entry carries for the selected flavor. A member that was not resolved, read, or
 * whose carried artifacts do not admit tree validation fails permanently with a message naming the missing
 * step or the case.</p>
 *
 * <p>The check never changes the record. On success the member is returned <em>reference-identical</em> — no
 * copy, re-encode or write; the step observes and passes. On failure the step completes exceptionally, which
 * the pipeline turns into a step failure attributed to this plugin, and the filter's {@code onError} policy
 * then applies. A payload problem (a member that was not resolved or read, conformance, a fetch-time compile
 * failure recorded on the flavor) fails the member with a {@linkplain PermanentTransformException permanent}
 * failure — produce-side {@code respond} maps it to {@code INVALID_RECORD}. The failure categories travel on
 * the shared exception types themselves, so this plugin and the artifacts categorise identically. The
 * enclosing {@code ApplyTo} step adds the member context to the message — this step does not know whether it
 * validates the key or the value.</p>
 *
 * <p>Presence is the member's own case, not a configuration key:</p>
 * <ul>
 *   <li>an <strong>absent</strong> member ({@code Payload.Null} — a tombstone, a keyless record) is returned
 *       reference-identical <em>without inspection</em> — tombstones pass by default. To fail them, prepend a
 *       {@code FailOnNull} gate in a {@code Chain} nested in the {@code ApplyTo}'s {@code via:}; the gate
 *       fails first, with its own attribution;</li>
 *   <li>an <strong>empty</strong> member ({@code Payload.Empty} — the member exists but carries no bytes) is
 *       not conformant — zero bytes fails with a {@linkplain SchemaConformanceException SchemaConformanceException};</li>
 *   <li>a <strong>byte-carrying</strong> member ({@code Payload.Bytes}, {@code Payload.SchemaTagged}) fails
 *       permanently with a message naming the missing read step (a read step belongs between the resolving
 *       step and this one); a <strong>tree</strong> member ({@code Payload.Tree}) is checked as follows.</li>
 * </ul>
 *
 * <p>What is checked, for a tree member:</p>
 * <ul>
 *   <li>the member carries its resolved schema — the entry the resolving step fetched or compiled at its head
 *       rides the tree ({@code Payload#resolvedSchema()}); a member with no resolved schema, or whose identity
 *       disagrees with its entry (a resolving step that carried an incoherent pair), fails permanently;</li>
 *   <li>the entry is a {@code SchemaEntry} (the built-ins carry one) — a third-party resolved representation
 *       fails permanently naming its type;</li>
 *   <li>the tree conforms to the entry's artifact for the selected flavor — Avro: the tree-typed structural
 *       conformance check; JSON: the compiled schema's tree check (the dialect declared by the schema's
 *       {@code $schema} keyword is honoured, defaulting to draft 2020-12; an unrecognised {@code $schema}
 *       fails the check). The check sees the tree as it is, including after edits by earlier steps — this is
 *       the post-mutation conformance backstop, not a re-parse.</li>
 * </ul>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: ApplyTo
 *   config:
 *     recordMember: recordValue     # recordKey and recordValue are supported; configure one ApplyTo per member
 *     via:
 *       plugin: SchemaValidation
 *       config:
 *         treeType: avro-generic    # optional; the tree flavor to validate against (matched case-insensitively)
 * }</pre>
 *
 * <p>{@code treeType} selects the flavor the member is validated against, matched case-insensitively against
 * the flavors the member's entry carries. Absent: a member whose entry carries exactly one flavor is
 * validated against it; an entry carrying more than one fails its members permanently at record time naming
 * the candidates (pin {@code treeType} to one of them, or load a single compiler per raw type). Present: the
 * named flavor is pinned — a member whose entry carries no outcome for the pinned token fails permanently
 * naming the token and the flavors its entry carries. An unknown token therefore fails the first member, at
 * record time, naming it — this step cannot enumerate loaded compilers at startup and does not consult a
 * registry, so the check happens per member against the carried entry.</p>
 *
 * <p>The step performs no parsing and no registry I/O — zero fetches, zero parses; the carried entry is the
 * whole input. Failure messages carry code + locator only, never payload content or schema text.</p>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = SchemaValidation.Config.class)
public final class SchemaValidation implements PayloadTransformService<SchemaValidation.Config> {

    /**
     * Configuration for the plugin.
     * @param treeType optional tree-type token pinning the flavor members are validated against (matched
     *        case-insensitively against the flavors a member's entry carries, e.g. {@code avro-generic},
     *        {@code jackson2}); see the class javadoc for the selection rules and failure modes
     */
    public record Config(@JsonProperty @Nullable String treeType) {

        /** Normalises and validates the members at binding time. */
        public Config {
            treeType = normaliseTreeType(treeType);
        }

        private static @edu.umd.cs.findbugs.annotations.Nullable String normaliseTreeType(
                                                                                          @edu.umd.cs.findbugs.annotations.Nullable String treeType) {
            if (treeType == null) {
                return null;
            }
            String token = treeType.trim().toLowerCase(java.util.Locale.ROOT);
            if (token.isEmpty()) {
                throw new PluginConfigurationException(
                        "treeType must not be blank; name a loaded flavor, e.g. treeType: avro-generic");
            }
            return token;
        }
    }

    /**
     * Creates the plugin.
     */
    public SchemaValidation() {
        // created by the plugin framework
    }

    @Override
    public PayloadTransform configure(Config config, PayloadInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        // nothing to resolve at configure time: the registry is only ever named on the resolving step,
        // and the carried entry is the whole input at record time
        return new ValidateTransform(config.treeType());
    }

    private static final class ValidateTransform implements PayloadTransform {

        /** The flavor pinned by {@code treeType}, or null to use the entry's single carried flavor. */
        @Nullable
        private final String selection;

        private ValidateTransform(@Nullable String selection) {
            this.selection = selection;
        }

        @Override
        public CompletionStage<Result<Payload>> apply(Payload member, PayloadContext context) {
            if (member instanceof Payload.Null) {
                // absent members pass through reference-identical — no inspection, no registry call
                return CompletableFuture.completedFuture(Result.value(member));
            }
            if (member instanceof Payload.Empty) {
                // zero bytes is not a conformant payload for any schema; validate fails closed
                return CompletableFuture.failedFuture(new SchemaConformanceException(
                        List.of(new ValidationProblem("empty", "/", "zero bytes is not a conformant payload"))));
            }
            if (!(member instanceof Payload.Tree)) {
                // a resolving step ran but no read step did: the member arrives pre-parse (SchemaTagged)
                // or plain bytes — this step validates the tree a read step produces
                return CompletableFuture.failedFuture(notTree(member));
            }
            try {
                return CompletableFuture.completedFuture(validate(member));
            }
            catch (PermanentTransformException e) {
                // includes SchemaConformanceException and the entry's fetch-time RegistryContentException
                return CompletableFuture.failedFuture(e);
            }
            catch (RuntimeException | StackOverflowError e) {
                // a defect or a broken plugin — a permanent failure with a static message, never payload text
                return CompletableFuture.failedFuture(new PermanentTransformException(
                        "payload failed to validate (schema compiler's artifact threw)", e));
            }
        }

        private static PermanentTransformException notTree(Payload member) {
            if (member instanceof Payload.Bytes) {
                return new PermanentTransformException(
                        "member carries no schema identity — a resolving step is not configured; prepend "
                                + "SchemaResolution (manipulation-frame) to the pipeline");
            }
            if (member instanceof Payload.SchemaTagged) {
                return new PermanentTransformException(
                        "member arrives as a SchemaTagged payload — SchemaValidation checks the tree a read "
                                + "step produces; configure a read step (e.g. ReadAvro, ReadJson) between the "
                                + "resolving step and this one");
            }
            return new PermanentTransformException(
                    "member arrives as a " + member.getClass().getSimpleName()
                            + " payload — SchemaValidation checks the tree a read step produces");
        }

        private Result<Payload> validate(Payload member) {
            SchemaEntry entry = carriedEntry(member);
            // the carried entry is authoritative; its per-flavor outcomes name what can be validated
            Set<TreeType> flavors = entry.flavors();
            TreeType flavor = selectFlavor(selection, flavors, entry.rawSchemaType());
            // the validating artifact for the flavor; a fetch-time failure is recorded on the flavor and
            // surfaces here as a permanent content failure naming the raw type and the flavor
            @SuppressWarnings("rawtypes")
            PayloadValidatingParser parser = entry.compiledAs(PayloadValidatingParser.class, flavor);
            // the tree a read step produced — the very tree the payload carries; never a copy, never a parse
            Object tree = member.tree();
            if (tree == null) {
                // unreachable: apply case-splits on Tree before validate
                throw new IllegalStateException("SchemaValidation validates Tree payloads");
            }
            final Result<?> result;
            try {
                result = parser.validate(tree, new ParseOptions(1, Map.of()));
            }
            catch (RuntimeException | StackOverflowError e) {
                // an artifact that throws anyway is a bug or a broken plugin — a permanent failure with a
                // static message (no payload content); the bridge attributes it to this step and the member
                throw new PermanentTransformException(
                        "payload failed to validate (schema compiler's artifact threw)", e);
            }
            if (result instanceof Result.Problems<?> problems) {
                // non-conformance is data, not a registry content fault — it is never cached, never attributed
                // to the schema id; the problems are capped and carry no payload content beyond the bounded locator
                throw new SchemaConformanceException(problems.problems());
            }
            if (!(result instanceof Result.Value<?>)) {
                // an artifact violating its contract (Result.Clear, or null) — a permanent failure, static message
                throw new PermanentTransformException(
                        "schema compiler's artifact returned a result a validator never produces");
            }
            // observe-only: the member is returned reference-identical — no copy, re-encode or write
            return Result.value(member);
        }

        /**
         * The carried entry, checked for coherence with the member's identity. The resolving step attached
         * the pair as one unit; a member whose identity disagrees with its entry is incoherent and fails
         * permanently naming the case.
         */
        private static SchemaEntry carriedEntry(Payload member) {
            Object resolved = member.resolvedSchema();
            if (resolved == null) {
                throw new PermanentTransformException(
                        "member carries a schema id but no resolved schema — a read step produced it without "
                                + "the entry the resolving step fetched; configure SchemaResolution "
                                + "(manipulation-frame) ahead of the readers");
            }
            if (!(resolved instanceof SchemaEntry entry)) {
                throw new PermanentTransformException(
                        "member carries a resolved schema of type " + resolved.getClass().getSimpleName()
                                + ", not a manipulation SchemaEntry — this step validates the artifact the "
                                + "built-in compilers produce");
            }
            @Nullable
            SchemaId carried = member.schemaId();
            if (carried != null && !carried.equals(entry.schemaId())) {
                throw new PermanentTransformException(
                        "the member's carried identity disagrees with its carried entry (" + bounded(carried.toString()) + " vs "
                                + bounded(entry.schemaId().toString()) + ") — the resolving step carried an incoherent pair");
            }
            @Nullable
            String rawType = member.rawSchemaType();
            if (rawType != null && !rawType.trim().equalsIgnoreCase(entry.rawSchemaType())) {
                throw new PermanentTransformException(
                        "the member's carried raw type ('" + bounded(rawType) + "') disagrees with its carried "
                                + "entry's ('" + bounded(entry.rawSchemaType()) + "') — the resolving step carried an "
                                + "incoherent pair");
            }
            return entry;
        }

        /**
         * The flavor to validate against, from the pin and the flavors the carried entry carries. No
         * registry, no startup enumeration: the entry is the whole input. Absent a pin, an entry carrying
         * exactly one flavor resolves to it; more than one fails permanently naming them (the Proxy User
         * pins {@code treeType}); none fails naming the raw type. A pin naming no flavor the entry carries
         * fails permanently naming the token and the flavors it does carry.
         */
        private static TreeType selectFlavor(@Nullable String pin, Set<TreeType> flavors, String rawType) {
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
                                + "': " + names(new ArrayList<>(flavors))
                                + " — pin treeType to one of them, or load one compiler per raw type");
            }
            throw new PermanentTransformException(
                    "this member's entry carries no flavor for raw type '" + bounded(rawType)
                            + "' — no compiler for that type was loaded at resolution time");
        }

        private static String names(List<TreeType> flavors) {
            if (flavors.isEmpty()) {
                return "<none>";
            }
            return flavors.stream()
                    .map(TreeType::name)
                    .sorted()
                    .collect(Collectors.joining(", "));
        }

        /**
         * Bounds (64 printable chars) and escapes a possibly hostile string for a message: printable ASCII
         * is kept verbatim; everything else becomes a backslash-u-hex escape; truncation is marked with an
         * ellipsis. Registry-served values are attacker-controlled and must never reach a log line raw.
         */
        private static String bounded(String value) {
            StringBuilder out = new StringBuilder(Math.min(value.length() + 8, 80));
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if (out.length() >= 64) {
                    out.append('…');
                    return out.toString();
                }
                if (c >= 0x20 && c < 0x7F) {
                    out.append(c);
                }
                else {
                    out.append(String.format("\\u%04x", (int) c));
                }
            }
            return out.toString();
        }
    }
}
