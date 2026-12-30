/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;

import io.github.tombentley.kroxylicious.manipulation.core.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.PayloadValidatingParser;
import io.github.tombentley.kroxylicious.manipulation.core.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.core.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;

/**
 * The compiled artifact for registry-served {@code AVRO} schemas: one object owning the strict pre-flight
 * walk, the materialising read and the tree-typed check — the {@link PayloadParser} a schema compiler
 * produces, consumed by the pipeline as the head of a payload-scope step, and by the validation steps as the
 * artifact that checks the carried datum. Validation <em>is</em> parsing; there is no separate conformance class.
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li><b>Pass (a) — the pre-flight walk</b> (on by default). The payload is decoded with an
 *       allocation-free {@link BinaryDecoder} walk, bounded by {@code formatLimits["avro.preFlightWalk"]}
 *       (absent or any non-zero value — including the default — means on; {@code 0} disables). While on:
 *       the total number of array/map elements declared across all blocks of all arrays and maps in the
 *       record may not exceed {@code formatLimits["avro.maxDeclaredItems"]} (absent means the default of
 *       {@value #DEFAULT_MAX_DECLARED_ITEMS}; {@code 0} disables), the nesting depth may not exceed
 *       {@value #MAX_AVRO_DEPTH} levels, and the decode must consume the buffer exactly. A {@code null}-element
 *       array encodes in two bytes per block count but would pre-size an array in a naive reader — the bound
 *       is what keeps a handful of bytes from allocating gigabytes. Values are walked and discarded, so no
 *       allocation is proportional to the declared (untrusted) repetition counts. Leftover bytes yield
 *       {@code ValidationProblem("trailing-garbage", "/", <n> + " trailing byte(s)")}; any decode failure —
 *       including the bound, the depth cap and enum/union range anomalies — yields
 *       {@code ValidationProblem("decode", "/", "payload failed to decode")} — a static description, never the
 *       decoder's message text, which can embed lifted payload bytes (see §4.9 of the format-extraction plan).</li>
 *   <li><b>Pass (b) — the materialising read.</b> The payload is read into a generic datum tree with a
 *       {@code GenericDatumReader} for the compiled schema. Pass (a) has already bounded the declared shape,
 *       so the allocation is bounded; any {@code IOException}, {@code RuntimeException} or
 *       {@code StackOverflowError} escaping the reader maps to the same static
 *       {@code ("decode", "/", "payload failed to decode")}. Bytes left unread after the datum yield the same
 *       {@code trailing-garbage} problem as pass (a) — the trailing-bytes rule holds with the walk on and
 *       off.</li>
 *   <li><b>With the walk off</b> ({@code formatLimits["avro.preFlightWalk"] = 0}), pass (a) does not run and
 *       the budget guarantee is silently lost — a reader-declared bomb is bounded only by the heap. The
 *       toggle exists for trusted, profiled deployments only; the default is on, unconditionally.</li>
 *   <li><b>Never throws for a bad payload, never {@code Clear}.</b> Any exception or
 *       {@code StackOverflowError} escaping either pass maps to the static {@code decode} problem; the bytes
 *       never reach an exception.</li>
 *   <li><b>Locators stay {@code /}</b> — a path-tracking locator is a filed follow-up, not a silent gap.</li>
 *   <li><b>A bare {@code null}-typed schema</b> parses zero bytes to a {@code null} datum, which
 *       {@code Result.Value} cannot carry; that degenerate case fails closed as the static {@code decode}
 *       problem rather than throwing across the parse boundary.</li>
 *   <li><b>Thread-safety.</b> The compiled schema is effectively immutable; {@code parse} and {@code validate}
 *       carry no per-call state and may be called concurrently.</li>
 * </ul>
 *
 * <p>For a pipeline that carries the datum already (one decode per member at its head), conformance
 * <em>is</em> the carried tree, not the bytes — see {@link #validate(Object, ParseOptions)}: the tree is
 * checked against the schema structurally, without re-reading or re-decoding.</p>
 *
 * <p>{@code codes} are tokens for logs and attribution — never metric labels — and the locator is opaque to
 * the engine. The artifact is wiring-neutral: one shared, compiled artifact honours whatever this call
 * carries; no configuration reaches it except through {@link ParseOptions#formatLimits()}.</p>
 */
public final class AvroSchemaParser implements PayloadValidatingParser<Object> {

    /**
     * The default bound on the total number of array/map elements a payload may declare, across all blocks of
     * all arrays and maps in one record. {@code 0} in {@code formatLimits["avro.maxDeclaredItems"]} disables
     * the bound (the walk itself allocates nothing regardless).
     */
    public static final long DEFAULT_MAX_DECLARED_ITEMS = 1_000_000;

    private static final int MAX_AVRO_DEPTH = 1024;

    private final Schema schema;

    /**
     * Creates the artifact for a compiled schema. Called by {@code AvroSchemaCompiler#compile}; not for
     * direct construction (the ctor is package-private).
     * @param schema the compiled schema (never null; effectively immutable once parsed)
     */
    AvroSchemaParser(Schema schema) {
        this.schema = Objects.requireNonNull(schema, "schema must not be null");
    }

    /**
     * The compiled schema this artifact parses against — the typed view the codec plan consumes.
     * @return the compiled schema (never null; effectively immutable once published — callers must not mutate it)
     */
    @SuppressFBWarnings("EI_EXPOSE_REP") // deliberate sharing of the compiled Schema; effectively immutable after parse and safe to share, exactly like the artifact itself
    public Schema schema() {
        return schema;
    }

    @Override
    public Result<Object> parse(ByteBuffer buffer, ParseOptions options) {
        Objects.requireNonNull(buffer, "buffer must not be null");
        Objects.requireNonNull(options, "options must not be null");
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);

        long maxItems = options.formatLimits().getOrDefault("avro.maxDeclaredItems", DEFAULT_MAX_DECLARED_ITEMS);
        boolean preFlightWalk = options.formatLimits().getOrDefault("avro.preFlightWalk", 1L) != 0L;

        if (preFlightWalk) {
            BinaryDecoder walkDecoder = DecoderFactory.get().binaryDecoder(bytes, null);
            ItemBudget budget = new ItemBudget(maxItems);
            try {
                walkAvro(schema, walkDecoder, budget, 0);
            }
            catch (RuntimeException | IOException e) {
                return decodeProblem();
            }
            long trailing = walkDecoder.remainingBytes();
            if (trailing > 0) {
                return trailingGarbage(trailing);
            }
        }

        try {
            BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(bytes, null);
            Object root = new GenericDatumReader<>(schema).read(null, decoder);
            long trailing = decoder.remainingBytes();
            if (trailing > 0) {
                return trailingGarbage(trailing);
            }
            if (root == null) {
                // a bare "null"-typed schema parses zero bytes to a null datum; Result.Value cannot carry it
                return decodeProblem();
            }
            return Result.value(root);
        }
        catch (IOException | RuntimeException | StackOverflowError e) {
            return decodeProblem();
        }
    }

    /**
     * Validates an already-materialised datum against the compiled schema — the tree-typed counterpart of
     * {@link #parse(ByteBuffer, ParseOptions)}, exposed so a caller carrying the tree (a payload pipeline that
     * decoded it once at its head) does not pay a second decode. The returned datum is the argument, untouched;
     * nothing is re-read from bytes — there are no bytes to read. The check is exactly as strict as the
     * materialising read's admissibility rule: a datum this method accepts, the binary encoder for this schema
     * can encode, modulo two deliberate tightenings — an out-of-int-32-range value for an {@code int} field and a
     * fractional value for an {@code int} field are rejected here even though the writer truncates silently.
     * Unions resolve exactly as the writer resolves them (Avro's own {@code GenericData#resolveUnion}); a datum
     * matching no branch is a {@code union} problem. A record datum is accepted by field position regardless of
     * which schema object carried it (the writer's rule); an {@code enum} datum must name a symbol of this
     * schema's enum, a {@code fixed} datum must carry exactly {@code fixedSize} bytes.
     *
     * <p>What a caller must know:</p>
     * <ul>
     *   <li><b>Problems.</b> {@code code} is a token — {@code type} (the datum is not admissible to this schema
     *       for the position it occupies, or nesting exceeds {@value #MAX_AVRO_DEPTH}), {@code enum} (an enum
     *       symbol outside the schema's symbols), {@code union} (no branch of the union accepts the datum).
     *       {@code locator} stays {@code /} and {@code message} is synthesized ({@code violates '<code>'}) —
     *       never the delegate's or the caller's own text. At most {@code options.maxProblems()} problems are
     *       reported, first in encounter order.</li>
     *   <li><b>No format limits are consulted.</b> The datum is already materialised, so no bound on declared
     *       repetition counts applies — nothing is allocated proportionally to untrusted declared sizes; the
     *       tree itself is the bound. {@code avro.maxDeclaredItems} and {@code avro.preFlightWalk} bind the byte
     *       path in {@link #parse(ByteBuffer, ParseOptions)} only.</li>
     *   <li><b>A {@code null} datum is never conformant here</b> — the same degenerate case the bytes path
     *       fails closed on (a bare {@code "null"}-typed schema), for the same reason: this method's success
     *       channel cannot carry a null root.</li>
     *   <li><b>Never throws for a bad payload, never {@code Clear}.</b> Any exception or
     *       {@code StackOverflowError} escaping the walk maps to one static {@code type} problem; the datum
     *       never reaches an exception.</li>
     * </ul>
     *
     * @param datum the datum tree to check (may be null; a null datum yields a {@code type} problem — fail closed)
     * @param options the parse options (never null; only {@code maxProblems} is consulted)
     * @return the validation outcome; never {@code Result.Clear}
     */
    public Result<Object> validate(Object datum, ParseOptions options) {
        Objects.requireNonNull(options, "options must not be null");
        List<ValidationProblem> problems = new ArrayList<>();
        if (datum == null) {
            // Result.Value cannot carry a null root; the same degenerate case the bytes path fails closed on
            problems.add(typeProblem());
            return Result.problems(problems);
        }
        try {
            walkDatum(schema, datum, problems, options.maxProblems(), 0);
        }
        catch (RuntimeException | StackOverflowError e) {
            if (problems.isEmpty()) {
                problems.add(typeProblem());
            }
        }
        if (problems.isEmpty()) {
            return Result.value(datum);
        }
        return Result.problems(problems);
    }

    private static Result<Object> decodeProblem() {
        return Result.problems(List.of(new ValidationProblem("decode", "/", "payload failed to decode")));
    }

    private static Result<Object> trailingGarbage(long trailing) {
        return Result.problems(List.of(new ValidationProblem("trailing-garbage", "/", trailing + " trailing byte(s)")));
    }

    // --- Avro walk: allocation-free structural validation with a bound on declared repetition ---

    /** Signals a conformance failure found while walking the payload; mapped to a static decode problem. */
    private static final class AvroConformance extends RuntimeException {
        private AvroConformance(String message) {
            super(message, null, false, false);
        }
    }

    /** The running budget on array/map elements across the whole payload. */
    private static final class ItemBudget {

        private final long bound;
        private long remaining;

        ItemBudget(long maxItems) {
            this.bound = maxItems <= 0 ? Long.MAX_VALUE : maxItems;
            this.remaining = this.bound;
        }

        void consume(long count, String what) {
            if (count < 0) {
                throw new AvroConformance("negative array/map block count in " + what);
            }
            if (count > remaining) {
                throw new AvroConformance("declares more array/map elements than the bound of " + bound + " in " + what);
            }
            remaining -= count;
        }
    }

    private static void walkAvro(Schema schema, BinaryDecoder decoder, ItemBudget budget, int depth) throws IOException {
        if (depth > MAX_AVRO_DEPTH) {
            throw new AvroConformance("nesting exceeds " + MAX_AVRO_DEPTH + " levels");
        }
        switch (schema.getType()) {
            case NULL -> {
            }
            case BOOLEAN -> decoder.readBoolean();
            case INT -> decoder.readInt();
            case LONG -> decoder.readLong();
            case FLOAT -> decoder.readFloat();
            case DOUBLE -> decoder.readDouble();
            case STRING, BYTES -> skipSized(decoder);
            case FIXED -> decoder.skipFixed(schema.getFixedSize());
            case ENUM -> {
                long ordinal = decoder.readLong(); // readInt wraps a long to int; compare as long instead
                if (ordinal < 0 || ordinal >= schema.getEnumSymbols().size()) {
                    throw new AvroConformance("enum ordinal out of range in " + schema.getFullName());
                }
            }
            case UNION -> {
                long index = decoder.readLong(); // readIndex wraps a long to int; compare as long instead
                if (index < 0 || index >= schema.getTypes().size()) {
                    throw new AvroConformance("union index out of range");
                }
                walkAvro(schema.getTypes().get((int) index), decoder, budget, depth + 1);
            }
            case RECORD -> {
                for (Schema.Field field : schema.getFields()) {
                    walkAvro(field.schema(), decoder, budget, depth + 1);
                }
            }
            case ARRAY -> {
                Schema item = schema.getElementType();
                long count = decoder.readArrayStart();
                while (count != 0) {
                    budget.consume(count, "an array");
                    for (long i = 0; i < count; i++) {
                        walkAvro(item, decoder, budget, depth + 1);
                    }
                    count = decoder.arrayNext();
                }
            }
            case MAP -> {
                Schema value = schema.getValueType();
                long count = decoder.readMapStart();
                while (count != 0) {
                    budget.consume(count, "a map");
                    for (long i = 0; i < count; i++) {
                        skipSized(decoder); // the key
                        walkAvro(value, decoder, budget, depth + 1);
                    }
                    count = decoder.mapNext();
                }
            }
        }
    }

    private static void skipSized(BinaryDecoder decoder) throws IOException {
        long length = decoder.readLong();
        if (length < 0) {
            throw new AvroConformance("negative string/bytes length");
        }
        if (length > Integer.MAX_VALUE) {
            throw new AvroConformance("string/bytes length too large");
        }
        decoder.skipFixed((int) length);
    }

    // --- Avro tree walk: structural conformance of an already-materialised datum against the compiled schema ---

    private static ValidationProblem typeProblem() {
        return new ValidationProblem("type", "/", "violates 'type'");
    }

    private static ValidationProblem enumProblem() {
        return new ValidationProblem("enum", "/", "violates 'enum'");
    }

    private static ValidationProblem unionProblem() {
        return new ValidationProblem("union", "/", "violates 'union'");
    }

    private static void walkDatum(Schema schema, Object datum, List<ValidationProblem> problems,
                                  int maxProblems, int depth) {
        if (problems.size() >= maxProblems) {
            return;
        }
        if (depth > MAX_AVRO_DEPTH) {
            problems.add(typeProblem());
            return;
        }
        switch (schema.getType()) {
            case NULL -> {
                if (datum != null) {
                    problems.add(typeProblem());
                }
            }
            case BOOLEAN -> {
                if (!(datum instanceof Boolean)) {
                    problems.add(typeProblem());
                }
            }
            case INT -> {
                if (!(datum instanceof Number n) || !isInt32(n)) {
                    problems.add(typeProblem());
                }
            }
            case LONG, FLOAT, DOUBLE -> {
                // the writer admissibility rule: any Number — the same conversion the writer performs
                if (!(datum instanceof Number)) {
                    problems.add(typeProblem());
                }
            }
            case STRING -> {
                if (!(datum instanceof CharSequence)) {
                    problems.add(typeProblem());
                }
            }
            case BYTES -> {
                // the writer checkcasts to ByteBuffer; a byte[] datum dies inside the encoder, so it is not
                // conformant here either
                if (!(datum instanceof ByteBuffer)) {
                    problems.add(typeProblem());
                }
            }
            case FIXED -> {
                if (!(datum instanceof GenericFixed fixed) || fixed.bytes().length != schema.getFixedSize()) {
                    problems.add(typeProblem());
                }
            }
            case ENUM -> {
                // the writer isEnum-checks then ordinal-resolves the symbol's toString(); a symbol outside the
                // schema's list has no ordinal to write
                if (!(datum instanceof GenericEnumSymbol symbol)
                        || !schema.getEnumSymbols().contains(symbol.toString())) {
                    problems.add(enumProblem());
                }
            }
            case UNION -> {
                // the writer's own resolution, warts included (exact-class primitive table, then fullnames,
                // then the per-type name fall-through) — a datum the writer cannot place is not conformant
                final int branch;
                try {
                    branch = GenericData.get().resolveUnion(schema, datum);
                }
                catch (RuntimeException e) {
                    problems.add(unionProblem());
                    return;
                }
                walkDatum(schema.getTypes().get(branch), datum, problems, maxProblems, depth + 1);
            }
            case RECORD -> {
                // the writer reads fields by position, from any IndexedRecord — which schema object carried it
                // is not consulted, and neither is the datum's own schema
                if (!(datum instanceof IndexedRecord record)) {
                    problems.add(typeProblem());
                    return;
                }
                List<Schema.Field> fields = schema.getFields();
                for (int i = 0; i < fields.size(); i++) {
                    if (problems.size() >= maxProblems) {
                        return;
                    }
                    final Object value;
                    try {
                        value = record.get(i);
                    }
                    catch (RuntimeException e) {
                        // a short record — the writer would die the same way
                        problems.add(typeProblem());
                        return;
                    }
                    walkDatum(fields.get(i).schema(), value, problems, maxProblems, depth + 1);
                }
            }
            case ARRAY -> {
                if (!(datum instanceof Collection<?> items)) {
                    problems.add(typeProblem());
                    return;
                }
                Schema element = schema.getElementType();
                for (Object item : items) {
                    if (problems.size() >= maxProblems) {
                        return;
                    }
                    walkDatum(element, item, problems, maxProblems, depth + 1);
                }
            }
            case MAP -> {
                if (!(datum instanceof Map<?, ?> map)) {
                    problems.add(typeProblem());
                    return;
                }
                Schema valueType = schema.getValueType();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    if (problems.size() >= maxProblems) {
                        return;
                    }
                    if (entry.getKey() == null) {
                        // the writer toString()s the key — a null key dies inside the encoder
                        problems.add(typeProblem());
                        return;
                    }
                    walkDatum(valueType, entry.getValue(), problems, maxProblems, depth + 1);
                }
            }
        }
    }

    private static boolean isInt32(Number n) {
        // the comparisons double as the NaN check; BigDecimal.valueOf uses the shortest exact decimal of the
        // double, so stripTrailingZeros().scale() <= 0 identifies an integral value without a floating-point
        // equality — an out-of-range BigInteger surfaces as ±Infinity and fails the comparisons, and a
        // fractional double is rejected even though the writer would silently truncate
        double d = n.doubleValue();
        if (!(d >= Integer.MIN_VALUE && d <= Integer.MAX_VALUE)) {
            return false;
        }
        return BigDecimal.valueOf(d).stripTrailingZeros().scale() <= 0;
    }
}
