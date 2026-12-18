/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.sdk.RecordMemberTarget;
import io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.error.TemporaryTransformException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordInitializationContext;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransform;
import io.github.tombentley.kroxylicious.manipulation.spi.record.RecordTransformService;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepInput;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepOutcome;

/**
 * Enforces that records carry Confluent Schema Registry-framed payloads that conform to the registered schema.
 * The typical use is an {@code INTO_CLUSTER} manipulation whose terminal {@code onError} policy is
 * {@code respond} or {@code fail}: non-conforming records are rejected (or the connection is dropped)
 * instead of written to the cluster.
 *
 * <p>What is checked, per configured record member:</p>
 * <ul>
 *   <li>the member carries the Confluent wire framing — one magic byte ({@code 0x00}), a big-endian
 *       32-bit schema id, then the serialized payload;</li>
 *   <li>the schema id is registered in the configured registry;</li>
 *   <li>the payload conforms to that schema. For {@code AVRO} schemas the payload is decoded with the
 *       schema — a payload that does not decode, or that decodes with bytes left over, fails the check.
 *       For {@code JSON} schemas the payload is parsed with trailing tokens rejected and validated against
 *       the schema (the dialect declared by the schema's {@code $schema} keyword is honoured, defaulting to
 *       draft 2020-12; an unrecognised {@code $schema} fails the check).</li>
 * </ul>
 *
 * <p>Schema ids do not carry a subject; enforcement is by id only. The plugin does not check that a schema
 * is registered under the topic's subject — that would need an extra registry call per id; it is tracked
 * in the project's issue tracker.</p>
 *
 * <p>The check never changes the record: on success the configured step keeps the record unchanged.
 * On failure the step completes with an exceptional stage, which the pipeline turns into a
 * step failure attributed to this plugin, and the filter's {@code onError} policy then applies. While a failure
 * is standing this step's {@code transform} is not invoked at all — {@code recover} is, and its default leaves
 * the failure standing with its origin attribution unchanged. A payload
 * problem (framing, conformance, an id the registry does not know, a schema the registry serves that
 * cannot be parsed or compiled, a non-404 4xx from the registry, an unsupported schema type) fails the
 * step with a {@linkplain PermanentTransformException permanent} failure — produce-side {@code respond}
 * maps it to {@code INVALID_RECORD}. A registry transport failure (unreachable, timeout, 5xx) fails the
 * step with a {@linkplain TemporaryTransformException temporary} failure — produce-side {@code respond}
 * maps it to the retriable {@code UNKNOWN_SERVER_ERROR} rather than {@code INVALID_RECORD}. The failure
 * categories travel on the shared exception types themselves ({@code SchemaNotFoundException} and
 * {@code RegistryContentException} are permanent; {@code RegistryUnavailableException} is temporary), so
 * this plugin, the shared registry client and the codecs categorise identically. The plugin is a
 * record-scope step, so the payload-scope nesting seam (an {@code ApplyTo} step preserving a temporary
 * failure's categorisation across the seam) never applies to it: its failures are ordinary pipeline
 * failures, and an {@code OnError} step with {@code on: permanent} absorbs the permanent ones and
 * leaves the temporary ones to the configured error policy.</p>
 *
 * <p>Schemas are fetched once per id and cached by the shared
 * {@code SchemaRegistryClient} service; validators are compiled at fetch time, not per record.
 * Fetch and compilation never happen on the calling thread: the framing is read and the payload copied
 * synchronously, then the fetch is awaited via the returned stage — records referencing one uncached id
 * are coalesced onto a single fetch, so the assembly thread never blocks on the registry.
 * The schema cache is bounded — see the {@code SchemaRegistryClientFactory} configuration. Unknown ids
 * and broken (unparseable) registry-served schemas are both cached for {@code negativeCacheTtl} — the
 * latter as poison entries, so a hot topic referencing an immutable-but-broken id does not re-fetch and
 * re-compile per record.</p>
 *
 * <p>Avro payloads are walked in one allocation-free pass with a decoder riding the schema — values are
 * walked and discarded, so declared repetition counts cannot drive allocations — and then materialised once,
 * bounded by the walk. A payload may not declare more than
 * {@code avroMaxDecodedItems} array/map elements in total (default {@code 1000000}, {@code 0} disables the
 * bound); ordering of fields is all that matters. A payload whose decode leaves bytes unread fails the check
 * (conformance, not success). JSON payloads are parsed as strict UTF-8 with trailing tokens and duplicate keys
 * rejected and validated in memory. Both checks delegate to the compilers' {@code PayloadParser} artifacts in
 * {@code manipulation-format-avro-generic} and {@code manipulation-format-json-jackson2}, so this plugin and
 * every other framing consumer apply the same rules. Tombstone records (absent member) pass through per the
 * {@code onAbsentMember} policy; note that an absent
 * value is the only member absence the filter can deliver, and both key and value are checked independently.
 * Avro also offers its own JVM-global system properties ({@code org.apache.avro.limits.*}) for limiting string,
 * bytes and collection sizes — see the Proxy User reference for what they are and how they compose with this
 * plugin's bound.</p>
 *
 * <p>Configuration:</p>
 * <pre>{@code
 * - plugin: SchemaRegistryEnforce
 *   config:
 *     service: registry          # required; name of the named service (SchemaRegistryClientFactory) to check against
 *     recordMembers: [recordValue]  # optional; subset of [recordKey, recordValue] (default [recordValue])
 *     onAbsentMember: skip          # optional; skip | fail — what to do when a configured member is absent (default skip)
 *     avroMaxDecodedItems: 1000000  # optional; bound on array/map elements an Avro payload may declare (default 1000000; 0 disables)
 * }</pre>
 *
 * <p>The configured transform is thread-safe.</p>
 */
@Plugin(configType = SchemaRegistryEnforce.Config.class)
public final class SchemaRegistryEnforce implements RecordTransformService<SchemaRegistryEnforce.Config> {

    /**
     * Creates the plugin.
     */
    public SchemaRegistryEnforce() {
        // created by the plugin framework
    }

    /**
     * Configuration for the plugin.
     * @param service the name of the {@code SchemaRegistryClientFactory} named service to check against (required)
     * @param recordMembers which record members to check, a subset of {@code recordKey} and {@code recordValue}
     *        (default {@code [recordValue]}); {@code headersWithKey(<name>)} is rejected at configure time
     * @param onAbsentMember {@code skip} (default) or {@code fail} — what to do when a configured member is absent from the record
     * @param avroMaxDecodedItems optional bound on the total number of array/map elements an {@code AVRO} payload may
     *        declare (default {@code 1000000}; {@code 0} disables the bound). The walk itself allocates nothing; the
     *        bound is what stops a tiny payload declaring an unbounded number of zero-byte elements. Avro's own
     *        {@code org.apache.avro.limits.*} system properties, if set, apply in addition
     */
    public record Config(@JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String service,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable List<RecordMemberTarget> recordMembers,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable String onAbsentMember,
                         @JsonProperty @edu.umd.cs.findbugs.annotations.Nullable Integer avroMaxDecodedItems) {

        /** Defensive copy, so neither the caller's list nor the stored one can be mutated afterwards. */
        public Config {
            if (recordMembers != null && recordMembers.isEmpty()) {
                throw new PluginConfigurationException(
                        "recordMembers must not be empty; expected a subset of [recordKey, recordValue]");
            }
            recordMembers = recordMembers == null
                    ? List.of(RecordMemberTarget.parse(RecordMemberTarget.RECORD_VALUE))
                    : List.copyOf(recordMembers);
            if (avroMaxDecodedItems != null && avroMaxDecodedItems < 0) {
                throw new PluginConfigurationException(
                        "avroMaxDecodedItems must be at least 0 (0 disables the bound); was " + avroMaxDecodedItems);
            }
        }

        /** Backwards-compatible constructor for the common case: no Avro item bound. */
        public Config(String service, List<RecordMemberTarget> recordMembers, String onAbsentMember) {
            this(service, recordMembers, onAbsentMember, null);
        }
    }

    /** Bound on declared array/map elements an Avro payload may carry (default {@code 1_000_000}; {@code 0} disables). */
    private static final long DEFAULT_AVRO_MAX_ITEMS = 1_000_000;

    @Override
    public RecordTransform configure(Config config, RecordInitializationContext context) {
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(context, "context must not be null");
        String serviceName = requireService(config.service());
        List<RecordMemberTarget> members = parseMembers(config.recordMembers());
        AbsentPolicy absent = parseOnAbsentMember(config.onAbsentMember());

        long avroMaxItems = config.avroMaxDecodedItems() != null
                ? config.avroMaxDecodedItems().longValue()
                : DEFAULT_AVRO_MAX_ITEMS;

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

        return input -> transform(input, client, members, absent, avroMaxItems);
    }

    private static CompletionStage<StepOutcome> transform(StepInput input, SchemaRegistryClient client,
                                                          List<RecordMemberTarget> members, AbsentPolicy absent,
                                                          long avroMaxItems) {
        // while a failure is standing this step is not invoked (recover is, instead); and a drop edit
        // ends the pipeline before any later step runs
        var resolved = input.resolved();
        List<CompletableFuture<Void>> tasks = new ArrayList<>();
        for (RecordMemberTarget member : members) {
            boolean isKey = member.kind() == RecordMemberTarget.Kind.KEY;
            ByteBuffer buffer = isKey ? resolved.key() : resolved.value();
            String what = "record " + (isKey ? "key" : "value");
            if (buffer == null) {
                if (absent == AbsentPolicy.FAIL) {
                    tasks.add(CompletableFuture.failedFuture(new PermanentTransformException(
                            "record has no " + (isKey ? "key" : "value") + " but onAbsentMember: fail")));
                }
                continue;
            }
            ConfluentFraming.Frame frame = ConfluentFraming.read(buffer);
            if (frame == null) {
                tasks.add(CompletableFuture.failedFuture(new PermanentTransformException(
                        what + " is not in Confluent wire format (expected magic byte 0x00 and a 4-byte schema id)")));
                continue;
            }
            // record buffers are valid only for the duration of this invocation and must not escape to
            // another thread, so the payload is copied and the conformance check runs on the client's
            // fetch executor (or inline, when the schema is already cached)
            byte[] payload = copyRemaining(frame.payload());
            tasks.add(fetchAndCheck(what, frame.schemaId(), payload, client, avroMaxItems));
        }
        // configured member order is the failure order: the first member (in configuration order) whose
        // check fails is the one the step reports
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (CompletableFuture<Void> task : tasks) {
            chain = chain.thenCompose(ignored -> task);
        }
        return chain.thenApply(ignored -> new StepEdit(RecordEdit.keep()));
    }

    private static CompletableFuture<Void> fetchAndCheck(String what, int schemaId, byte[] payload,
                                                         SchemaRegistryClient client, long avroMaxItems) {
        return client.schemaForIdAsync(schemaId)
                .thenAccept(entry -> validate(what, entry, payload, avroMaxItems));
    }

    private static void validate(String what, SchemaEntry entry, byte[] payload, long avroMaxItems) {
        ByteBuffer buffer = ByteBuffer.wrap(payload);
        String rawType = entry.rawSchemaType();
        switch (rawType.toUpperCase(Locale.ROOT)) {
            case "AVRO" -> checkAvro(what, entry, buffer, avroMaxItems);
            case "JSON" -> checkJson(what, entry, buffer);
            default -> throw new PermanentTransformException(
                    what + " references schema id " + entry.schemaId() + " of type " + rawType
                            + ", which this plugin does not support (supported: AVRO, JSON)");
        }
    }

    private static byte[] copyRemaining(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        return bytes;
    }

    private static void checkAvro(String what, SchemaEntry entry, ByteBuffer payload, long avroMaxItems) {
        // the Avro artifact carries synthesized problems (static descriptions; no decoder text reaches the
        // message); the item bound rides ParseOptions.formatLimits — 0 disables, per the ParseOptions contract
        PayloadParser<?> parser = entry.compiledAs(PayloadParser.class, TreeType.AvroGeneric.INSTANCE);
        Result<?> result = parser.parse(payload,
                new ParseOptions(1, Map.of("avro.maxDeclaredItems", avroMaxItems)));
        if (result instanceof Result.Problems<?> problems) {
            String detail = problems.problems().stream()
                    .map(problem -> problem.code() + " at " + problem.locator() + ": " + problem.message())
                    .collect(Collectors.joining("; "));
            throw new PermanentTransformException(
                    what + " does not conform to AVRO schema " + entry.schemaId().describe() + ": " + detail);
        }
    }

    private static void checkJson(String what, SchemaEntry entry, ByteBuffer payload) {
        // the JSON artifact carries synthesized problems (keyword + bounded RFC 6901 locator); no payload
        // content reaches the exception message; the schema id is registry metadata, safe to name
        PayloadParser<?> parser = entry.compiledAs(PayloadParser.class, TreeType.Jackson2.INSTANCE);
        Result<?> result = parser.parse(payload, ParseOptions.DEFAULT);
        if (result instanceof Result.Problems<?> problems) {
            String detail = problems.problems().stream()
                    .map(problem -> problem.code() + " at " + problem.locator() + ": " + problem.message())
                    .collect(Collectors.joining("; "));
            throw new PermanentTransformException(
                    what + " does not conform to JSON schema " + entry.schemaId().describe() + ": " + detail);
        }
    }

    private static String requireService(String service) {
        if (service == null || service.isBlank()) {
            throw new PluginConfigurationException(
                    "service must be configured, naming the SchemaRegistryClientFactory service to check against");
        }
        return service.trim();
    }

    private static List<RecordMemberTarget> parseMembers(List<RecordMemberTarget> requested) {
        for (RecordMemberTarget target : requested) {
            if (target.kind() == RecordMemberTarget.Kind.HEADERS_WITH_KEY) {
                throw new PluginConfigurationException("recordMembers entry '" + target + "' is not yet supported by"
                        + " this plugin: header-carried schema ids are not framed by this plugin yet"
                        + " (the header-framing classes are tracked in the issue tracker); use recordKey and/or recordValue");
            }
        }
        return requested.stream().distinct().toList();
    }

    private static AbsentPolicy parseOnAbsentMember(String onAbsentMember) {
        if (onAbsentMember == null) {
            return AbsentPolicy.SKIP;
        }
        return switch (onAbsentMember.trim().toLowerCase(Locale.ROOT)) {
            case "skip" -> AbsentPolicy.SKIP;
            case "fail" -> AbsentPolicy.FAIL;
            default -> throw new PluginConfigurationException(
                    "onAbsentMember must be 'skip' or 'fail', got: " + onAbsentMember);
        };
    }

    private enum AbsentPolicy {
        SKIP,
        FAIL
    }
}
