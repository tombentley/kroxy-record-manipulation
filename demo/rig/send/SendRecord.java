/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.FloatNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Base64;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * The demo's record tool — the one small Java program in the demo (everything else is CLI: {@code podman},
 * {@code curl}, {@code jq}). It exists because producing
 * <em>deliberately non-conformant</em> records (truncated frames, wrongly-typed payloads), true tombstones
 * (null values, which the Kafka console producer cannot emit reliably) and zero-byte values cannot be done
 * faithfully with the stock CLI clients, and because the pre-canned Avro fixtures need a real Avro encoder
 * — and because framed Avro/JSON has no CLI decode path the walkthroughs can use, so the tool decodes too:
 * {@code consume} (from the earliest offset, against the registry) and {@code decode-avro} (offline).
 * {@code consume} pretty-prints framed JSON members as JSON when the registry reports {@code schemaType: JSON}
 * for the id; otherwise the member is decoded as AVRO against the registered AVRO schema.
 *
 * <p>{@code --sasl-mechanism} and {@code --sasl-jaas-config} (both required together) switch the client to the
 * rig's SASL_PLAINTEXT listener with the given mechanism and JAAS config — e.g. SCRAM-SHA-512 for the
 * demo's dummy {@code analytics} / {@code fraud-investigator} users. Omitting them gives an
 * unauthenticated PLAINTEXT client.</p>
 *
 * <p>Four verbs:</p>
 * <pre>
 *   SendRecord encode-avro --schema FILE.avsc --value-json FILE.json &gt; out.bin
 *       Encode a JSON document to Avro binary against a schema. Bytes go to stdout. Fails with a precise
 *       error (naming the JSON path) if the document does not coerce to the schema. Positions carrying a
 *       supported logical type — {@code date}, {@code time-millis}/{@code time-micros},
 *       {@code timestamp-millis}/{@code micros}/{@code nanos}, {@code local-timestamp-millis}/{@code micros}/{@code nanos},
 *       {@code uuid} — take their ISO-8601 form ({@code yyyy-MM-dd} for dates); the bytes/fixed-backed
 *       {@code decimal} and {@code duration} and any unknown logical type are refused.
 *
 *   SendRecord decode-avro (--schema FILE.avsc | --registry-url URL [--schema-id N]) --frame-file F
 *       Decode a Confluent-framed (or bare Avro) payload back to pretty-printed JSON on stdout.
 *       --frame-file - reads the payload from stdin; a payload starting with the framing magic byte has
 *       its 5-byte header stripped (and its embedded id cross-checked against --schema-id when both are
 *       given). The schema comes from --schema, or from $REGISTRY_URL/schemas/ids/{id} where the id is
 *       --schema-id, or (with --registry-url alone) the id embedded in the frame. Prints exactly one JSON
 *       value; 2 on usage or decode errors.
 *
 *   SendRecord consume --bootstrap HOST:PORT --registry-url URL --topic TOPIC
 *                      [--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config '...']
 *                      [--max-records N] [--timeout-ms M]
 *       Subscribe from the earliest offset (fresh throwaway group; nothing is committed) and print each
 *       record: a header line (partition, offset, key[, headers]) then pretty-printed JSON (logical types
 *       print as ISO-8601, bytes and fixed as Base64 for AVRO members; framed JSON members — the registry
 *       reports {@code schemaType: JSON} for the id — are printed as pretty JSON as-is, unvalidated), the
 *       same Confluent framing strip and schema-by-id fetch as decode-avro. A member that cannot be decoded
 *       prints a labelled hex/ASCII fallback instead of JSON and does not stop the run. A partition-level
 *       failure (e.g. a record the broker failed during fetch, surfacing as a fetch error) prints a
 *       FAILED line naming the offset and stops the run. A tombstone prints a tombstone line. Exit code is
 *       0 whether records decode or fail — the outcome is the point; 2 on usage errors.
 *
 *   SendRecord send --bootstrap HOST:PORT --topic TOPIC
 *                   [--key STRING | --key-file FILE]
 *                   [--header KEY=VALUE]...   (repeatable; KEY before the first '=')
 *                   [--schema-id N]
 *                   (--value-file FILE | --value-string STRING | --tombstone | --empty)
 *                   [--timeout-ms N] [--retries N]
 *                   [--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config '...']
 *       Produce one record. --schema-id wraps the value bytes in Confluent wire framing
 *       (magic byte 0x00 + big-endian int32 id) before sending. --value-file - reads the value from stdin.
 *       Prints exactly one line: ACCEPTED partition=&lt;p&gt; offset=&lt;o&gt;, or REJECTED &lt;Cause&gt;: &lt;first line of message&gt;.
 *       Exit code is 0 whether the record was accepted or rejected (the outcome is the point, and either is
 *       a successful run of the tool); 2 on usage or I/O errors.
 * </pre>
 */
public class SendRecord {

    private static final PrintStream ERR = System.err;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage(2);
        }
        try {
            switch (args[0]) {
                case "send" -> send(parseOptions(args, 1));
                case "encode-avro" -> encodeAvro(parseOptions(args, 1));
                case "decode-avro" -> decodeAvro(parseOptions(args, 1));
                case "consume" -> consume(parseOptions(args, 1));
                case "-h", "--help", "help" -> usage(0);
                default -> {
                    ERR.println("unknown verb: " + args[0]);
                    usage(2);
                }
            }
        } catch (IllegalArgumentException | IllegalStateException e) {
            ERR.println("error: " + e.getMessage());
            System.exit(2);
        }
    }

    // ---------------------------------------------------------------- encode-avro

    private static void encodeAvro(Map<String, List<String>> opts) throws IOException {
        Schema schema = new Schema.Parser().parse(Files.readString(Path.of(requiredOne(opts, "--schema"))));
        String json = Files.readString(Path.of(requiredOne(opts, "--value-json")));
        ObjectMapper mapper = new ObjectMapper();
        JsonNode doc = mapper.readTree(json);
        GenericData.Record record = (GenericData.Record) convert(schema, doc, "$");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        try {
            new GenericDatumWriter<GenericData.Record>(schema).write(record, encoder);
            encoder.flush();
        } catch (IOException e) {
            throw new IllegalStateException("failed to encode against the schema: " + e.getMessage(), e);
        }
        System.out.writeBytes(out.toByteArray());
    }

    /**
     * The logical types the demo tool speaks end to end, keyed by logical-type name. All are backed by
     * {@code int}/{@code long}/{@code string} — the bytes/fixed-backed ones ({@code decimal},
     * {@code duration}) are deliberately absent: they stay exercised in the module's unit tests, not re-demoed.
     * An unknown logical type is refused on encode and falls through to the raw wire rendering on decode.
     */
    private interface LogicalTypeCoder {
        Object fromJson(Schema schema, JsonNode node, String path);
        JsonNode toJson(Schema schema, Object value, String path);
    }

    /** Nanoseconds per wire unit, fixed output fraction digits, and the unit name for error messages. */
    private enum SubUnit {
        MILLIS(1_000_000L, 3, "millisecond"),
        MICROS(1_000L, 6, "microsecond"),
        NANOS(1L, 9, "nanosecond");

        final long nanosPerUnit;
        final int fractionDigits;
        final String singular;

        SubUnit(long nanosPerUnit, int fractionDigits, String singular) {
            this.nanosPerUnit = nanosPerUnit;
            this.fractionDigits = fractionDigits;
            this.singular = singular;
        }
    }

    /** HH:mm:ss with fraction in groups of 3 only when non-zero — matches ISO_LOCAL_TIME and round-trips. */
    private static final DateTimeFormatter TIME_OUT = new DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .toFormatter();

    private static DateTimeFormatter fractionFormatter(SubUnit unit, boolean utc) {
        DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder()
                .appendPattern("yyyy-MM-dd'T'HH:mm:ss")
                .appendFraction(ChronoField.NANO_OF_SECOND, unit.fractionDigits, unit.fractionDigits, true);
        if (utc) {
            builder.appendLiteral('Z');
        }
        return utc ? builder.toFormatter().withZone(ZoneOffset.UTC) : builder.toFormatter();
    }

    private static long epochMicros(Instant inst) {
        return Math.addExact(Math.multiplyExact(inst.getEpochSecond(), 1_000_000L), inst.getNano() / 1_000L);
    }

    private static long epochNanos(Instant inst) {
        return Math.addExact(Math.multiplyExact(inst.getEpochSecond(), 1_000_000_000L), inst.getNano());
    }

    private static long epochWire(Instant inst, SubUnit unit, String path) {
        try {
            return switch (unit) {
                case MILLIS -> Math.addExact(Math.multiplyExact(inst.getEpochSecond(), 1_000L), inst.getNano() / 1_000_000L);
                case MICROS -> epochMicros(inst);
                case NANOS -> epochNanos(inst);
            };
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(path + ": timestamp is out of int64 range");
        }
    }

    private static long localEpochWire(LocalDateTime ldt, SubUnit unit, String path) {
        try {
            long second = ldt.toEpochSecond(ZoneOffset.UTC);
            return switch (unit) {
                case MILLIS -> Math.addExact(Math.multiplyExact(second, 1_000L), ldt.getNano() / 1_000_000L);
                case MICROS -> Math.addExact(Math.multiplyExact(second, 1_000_000L), ldt.getNano() / 1_000L);
                case NANOS -> Math.addExact(Math.multiplyExact(second, 1_000_000_000L), ldt.getNano());
            };
        } catch (DateTimeException | ArithmeticException e) {
            throw new IllegalArgumentException(path + ": local timestamp is out of int64 range");
        }
    }

    /** Reject sub-unit precision the wire unit cannot hold (ISO strings carry up to nanos; the int/long wires don't). */
    private static void requirePrecision(int nano, SubUnit unit, String path) {
        require(unit == SubUnit.NANOS || nano % unit.nanosPerUnit == 0, path,
                "expected at most " + unit.singular + " precision for this logicalType");
    }

    private static Instant fromEpochMicros(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
    }

    private static Instant fromEpochNanos(long nanos) {
        return Instant.ofEpochSecond(Math.floorDiv(nanos, 1_000_000_000L), Math.floorMod(nanos, 1_000_000_000L));
    }

    private static Instant fromWire(long raw, SubUnit unit) {
        return switch (unit) {
            case MILLIS -> Instant.ofEpochMilli(raw);
            case MICROS -> fromEpochMicros(raw);
            case NANOS -> fromEpochNanos(raw);
        };
    }

    private static Instant parseInstant(JsonNode node, String path, String what) {
        require(node.isTextual(), path, "expected an ISO-8601 timestamp (e.g. 2018-01-08T12:34:56.789Z) for a logicalType: "
                + what + " position");
        try {
            return Instant.parse(node.asText());
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(path + ": '" + node.asText() + "' is not an ISO-8601 timestamp");
        }
    }

    private static LogicalTypeCoder timeCoder(SubUnit unit, String logicalName) {
        return new LogicalTypeCoder() {
            @Override
            public Object fromJson(Schema schema, JsonNode node, String path) {
                require(node.isTextual(), path, "expected an ISO-8601 time (HH:mm:ss[.SSS|.SSSSSS]) for a logicalType: "
                        + logicalName + " position");
                LocalTime time;
                try {
                    time = LocalTime.parse(node.asText(), DateTimeFormatter.ISO_LOCAL_TIME);
                } catch (DateTimeParseException e) {
                    throw new IllegalArgumentException(path + ": '" + node.asText() + "' is not an ISO-8601 time");
                }
                requirePrecision(time.getNano(), unit, path);
                long nanosOfDay = time.toNanoOfDay();
                return unit == SubUnit.MILLIS ? (int) (nanosOfDay / 1_000_000L) : nanosOfDay / 1_000L;
            }

            @Override
            public JsonNode toJson(Schema schema, Object value, String path) {
                if (value instanceof Number n) {
                    long raw = n.longValue();
                    long limit = unit == SubUnit.MILLIS ? 86_400_000L : 86_400_000_000L;
                    require(raw >= 0 && raw < limit, path, "time value is out of range for a day");
                    return TextNode.valueOf(TIME_OUT.format(LocalTime.ofNanoOfDay(raw * unit.nanosPerUnit)));
                }
                return TextNode.valueOf(value.toString());
            }
        };
    }

    private static LogicalTypeCoder timestampCoder(SubUnit unit, String logicalName) {
        return new LogicalTypeCoder() {
            private final DateTimeFormatter out = fractionFormatter(unit, true);

            @Override
            public Object fromJson(Schema schema, JsonNode node, String path) {
                Instant inst = parseInstant(node, path, logicalName);
                requirePrecision(inst.getNano(), unit, path);
                return epochWire(inst, unit, path);
            }

            @Override
            public JsonNode toJson(Schema schema, Object value, String path) {
                if (value instanceof Number n) {
                    return TextNode.valueOf(out.format(fromWire(n.longValue(), unit)));
                }
                return TextNode.valueOf(value.toString());
            }
        };
    }

    private static LogicalTypeCoder localTimestampCoder(SubUnit unit, String logicalName) {
        return new LogicalTypeCoder() {
            private final DateTimeFormatter out = fractionFormatter(unit, false);

            @Override
            public Object fromJson(Schema schema, JsonNode node, String path) {
                require(node.isTextual(), path, "expected an ISO-8601 local timestamp (e.g. 2018-01-08T12:34:56.789) for a logicalType: "
                        + logicalName + " position");
                LocalDateTime ldt;
                try {
                    ldt = LocalDateTime.parse(node.asText(), DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                } catch (DateTimeParseException e) {
                    throw new IllegalArgumentException(path + ": '" + node.asText() + "' is not an ISO-8601 local timestamp");
                }
                requirePrecision(ldt.getNano(), unit, path);
                return localEpochWire(ldt, unit, path);
            }

            @Override
            public JsonNode toJson(Schema schema, Object value, String path) {
                if (value instanceof Number n) {
                    Instant inst = fromWire(n.longValue(), unit);
                    return TextNode.valueOf(out.format(LocalDateTime.ofInstant(inst, ZoneOffset.UTC)));
                }
                return TextNode.valueOf(value.toString());
            }
        };
    }

    private static final Map<String, LogicalTypeCoder> LOGICAL_TYPES = Map.ofEntries(
            Map.entry("date", new LogicalTypeCoder() {
                @Override
                public Object fromJson(Schema schema, JsonNode node, String path) {
                    require(node.isTextual(), path, "expected an ISO-8601 date (yyyy-MM-dd) for a logicalType: date position");
                    try {
                        long epochDay = LocalDate.parse(node.asText(), DateTimeFormatter.ISO_LOCAL_DATE).toEpochDay();
                        require(epochDay >= Integer.MIN_VALUE && epochDay <= Integer.MAX_VALUE, path, "date is out of int32 range");
                        return (int) epochDay;
                    } catch (DateTimeParseException e) {
                        throw new IllegalArgumentException(path + ": '" + node.asText() + "' is not an ISO-8601 date (yyyy-MM-dd)");
                    }
                }

                @Override
                public JsonNode toJson(Schema schema, Object value, String path) {
                    if (value instanceof Number n) {
                        try {
                            return TextNode.valueOf(LocalDate.ofEpochDay(n.longValue()).toString());
                        } catch (DateTimeException e) {
                            throw new IllegalArgumentException(path + ": date value is out of range");
                        }
                    }
                    // Defensive: a registered logical-type conversion produces a LocalDate datum.
                    return TextNode.valueOf(value.toString());
                }
            }),
            Map.entry("time-millis", timeCoder(SubUnit.MILLIS, "time-millis")),
            Map.entry("time-micros", timeCoder(SubUnit.MICROS, "time-micros")),
            Map.entry("timestamp-millis", timestampCoder(SubUnit.MILLIS, "timestamp-millis")),
            Map.entry("timestamp-micros", timestampCoder(SubUnit.MICROS, "timestamp-micros")),
            Map.entry("timestamp-nanos", timestampCoder(SubUnit.NANOS, "timestamp-nanos")),
            Map.entry("local-timestamp-millis", localTimestampCoder(SubUnit.MILLIS, "local-timestamp-millis")),
            Map.entry("local-timestamp-micros", localTimestampCoder(SubUnit.MICROS, "local-timestamp-micros")),
            Map.entry("local-timestamp-nanos", localTimestampCoder(SubUnit.NANOS, "local-timestamp-nanos")),
            Map.entry("uuid", new LogicalTypeCoder() {
                @Override
                public Object fromJson(Schema schema, JsonNode node, String path) {
                    require(node.isTextual(), path, "expected a UUID string for a logicalType: uuid position");
                    try {
                        java.util.UUID.fromString(node.asText());
                        return node.asText();
                    } catch (IllegalArgumentException e) {
                        throw new IllegalArgumentException(path + ": '" + node.asText() + "' is not a UUID");
                    }
                }

                @Override
                public JsonNode toJson(Schema schema, Object value, String path) {
                    return TextNode.valueOf(value.toString());
                }
            })
    );

    private static final String SUPPORTED_LOGICAL_TYPES = String.join(", ", new java.util.TreeSet<>(LOGICAL_TYPES.keySet()));

    /** The logical-type name on a schema, including ones avro doesn't know (it only builds LogicalType for known names). */
    private static String logicalTypeName(Schema schema) {
        if (schema.getLogicalType() != null) {
            return schema.getLogicalType().getName();
        }
        Object prop = schema.getProp("logicalType");
        return prop == null ? null : String.valueOf(prop);
    }

    /**
     * Apply the logical-type dispatch table, or refuse. Positions carrying a logical type the table doesn't
     * know (e.g. {@code decimal}, {@code duration}) fail with a path-carrying error — a strict converter must
     * not silently write raw numbers for a typed position.
     */
    private static Object convertLogical(Schema schema, JsonNode node, String path) {
        String name = logicalTypeName(schema);
        LogicalTypeCoder coder = LOGICAL_TYPES.get(name);
        if (coder == null) {
            throw new IllegalArgumentException(path + ": logicalType " + name + " is not supported by the demo encoder (supported: "
                    + SUPPORTED_LOGICAL_TYPES + ")");
        }
        return switch (schema.getType()) {
            case INT, LONG, STRING -> coder.fromJson(schema, node, path);
            default -> throw new IllegalArgumentException(path + ": logicalType " + name + " cannot sit on an " + schema.getType() + " position");
        };
    }

    /** Minimal, strict JSON → Avro converter for the flat documents the demos ship. Path-carrying errors. */
    private static Object convert(Schema schema, JsonNode node, String path) {
        if (logicalTypeName(schema) != null) {
            return convertLogical(schema, node, path);
        }
        switch (schema.getType()) {
            case RECORD:
                if (!node.isObject()) {
                    throw new IllegalArgumentException(path + ": expected a JSON object for record " + schema.getFullName());
                }
                GenericData.Record record = new GenericData.Record(schema);
                for (Schema.Field field : schema.getFields()) {
                    JsonNode child = node.get(field.name());
                    if (child == null) {
                        if (field.defaultVal() != null) {
                            record.put(field.name(), GenericData.get().deepCopy(field.schema(), field.defaultVal()));
                            continue;
                        }
                        throw new IllegalArgumentException(path + "." + field.name() + ": missing required field");
                    }
                    record.put(field.name(), convert(field.schema(), child, path + "." + field.name()));
                }
                return record;
            case UNION:
                List<String> branchErrors = new ArrayList<>();
                for (Schema branch : schema.getTypes()) {
                    try {
                        return convert(branch, node, path);
                    } catch (IllegalArgumentException e) {
                        branchErrors.add(branch.getType() + ": " + e.getMessage());
                    }
                }
                throw new IllegalArgumentException(path + ": no union branch fits (" + String.join("; ", branchErrors) + ")");
            case ARRAY:
                if (!node.isArray()) {
                    throw new IllegalArgumentException(path + ": expected a JSON array");
                }
                List<Object> items = new ArrayList<>();
                for (int i = 0; i < node.size(); i++) {
                    items.add(convert(schema.getElementType(), node.get(i), path + "[" + i + "]"));
                }
                return items;
            case MAP:
                if (!node.isObject()) {
                    throw new IllegalArgumentException(path + ": expected a JSON object for a map");
                }
                Map<String, Object> map = new LinkedHashMap<>();
                node.fields().forEachRemaining(e -> map.put(e.getKey(), convert(schema.getValueType(), e.getValue(), path + "." + e.getKey())));
                return map;
            case ENUM:
                if (!node.isTextual()) {
                    throw new IllegalArgumentException(path + ": expected a JSON string for enum " + schema.getFullName());
                }
                String symbol = node.asText();
                if (!schema.getEnumSymbols().contains(symbol)) {
                    throw new IllegalArgumentException(path + ": " + symbol + " is not one of " + schema.getEnumSymbols());
                }
                return new GenericData.EnumSymbol(schema, symbol);
            case STRING:
                if (!node.isTextual()) {
                    throw new IllegalArgumentException(path + ": expected a JSON string");
                }
                return node.asText();
            case INT:
                require(node.isIntegralNumber(), path, "expected a JSON integer");
                long v = node.longValue();
                require(v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE, path, "integer out of int32 range");
                return (int) v;
            case LONG:
                require(node.isIntegralNumber(), path, "expected a JSON integer");
                return node.longValue();
            case FLOAT:
            case DOUBLE:
                require(node.isNumber(), path, "expected a JSON number");
                return node.doubleValue();
            case BOOLEAN:
                require(node.isBoolean(), path, "expected a JSON boolean");
                return node.booleanValue();
            case NULL:
                require(node.isNull(), path, "expected a JSON null");
                return null;
            default:
                throw new IllegalArgumentException(path + ": Avro type " + schema.getType() + " is not supported by the demo encoder");
        }
    }

    private static void require(boolean condition, String path, String message) {
        if (!condition) {
            throw new IllegalArgumentException(path + ": " + message);
        }
    }

    // ---------------------------------------------------------------- SASL (shared by send and consume)

    /**
     * Apply the --sasl-* options to the client properties. The rig's SASL listener is SASL_PLAINTEXT, so
     * the protocol is fixed; --sasl-mechanism selects the mechanism (SCRAM-SHA-512). Both options are
     * required together; omitting both gives an unauthenticated (PLAINTEXT) client.
     */
    private static void applySasl(Properties props, Map<String, List<String>> opts) {
        if (opts.containsKey("--sasl-jaas-config") && !opts.containsKey("--sasl-mechanism")) {
            throw new IllegalArgumentException("--sasl-jaas-config requires --sasl-mechanism (e.g. SCRAM-SHA-512)");
        }
        if (opts.containsKey("--sasl-mechanism")) {
            String mechanism = opts.get("--sasl-mechanism").get(0);
            String jaasConfig = requiredOne(opts, "--sasl-jaas-config");
            props.put("security.protocol", "SASL_PLAINTEXT");
            props.put("sasl.mechanism", mechanism);
            props.put("sasl.jaas.config", jaasConfig);
        }
    }

    // ---------------------------------------------------------------- decode-avro / consume

    /** A value with its Confluent frame stripped. {@code schemaId < 0} means the payload was not framed. */
    private record Framed(int schemaId, byte[] payload) {
    }

    /** Strip the Confluent magic-byte frame if present; otherwise treat the bytes as a bare Avro payload. */
    private static Framed stripFrame(byte[] bytes) {
        if (bytes.length >= 5 && bytes[0] == 0x00) {
            int schemaId = ByteBuffer.wrap(bytes, 1, 4).getInt();
            return new Framed(schemaId, Arrays.copyOfRange(bytes, 5, bytes.length));
        }
        return new Framed(-1, bytes);
    }

    /** A schema fetched from the registry, tagged by the registry-reported type. */
    private record RegistrySchema(String schemaType, String schemaText) {

        boolean isJson() {
            return "JSON".equalsIgnoreCase(schemaType);
        }

        /** Parse the schema as AVRO, or fail with the reason. */
        Schema avro(int schemaId) {
            try {
                return new Schema.Parser().parse(schemaText);
            } catch (Exception e) {
                throw new IllegalArgumentException("registry returned an unparseable schema for id " + schemaId
                        + ": " + firstLine(e.getMessage()));
            }
        }
    }

    /** Fetch the schema registered under {@code id} from a Confluent-compatible registry. */
    private static RegistrySchema fetchSchemaById(String registryUrl, int schemaId, Map<Integer, RegistrySchema> cache) {
        RegistrySchema cached = cache.get(schemaId);
        if (cached != null) {
            return cached;
        }
        String base = registryUrl.endsWith("/") ? registryUrl.substring(0, registryUrl.length() - 1) : registryUrl;
        HttpResponse<String> response;
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/schemas/ids/" + schemaId))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
            response = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
                    .send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("--registry-url: not a URI the tool can work with (" + registryUrl + ")");
        } catch (IOException e) {
            throw new IllegalArgumentException("failed to fetch schema id " + schemaId + ": " + firstLine(e.getMessage()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while fetching schema id " + schemaId, e);
        }
        if (response.statusCode() != 200) {
            throw new IllegalArgumentException("registry returned " + response.statusCode() + " for schema id " + schemaId
                    + ": " + abbreviate(firstLine(response.body()), 200));
        }
        JsonNode body;
        try {
            body = new ObjectMapper().readTree(response.body());
        } catch (IOException e) {
            throw new IllegalArgumentException("registry response for schema id " + schemaId + " is not JSON");
        }
        JsonNode schemaNode = body == null ? null : body.get("schema");
        String schemaJson = schemaNode != null && schemaNode.isTextual() ? schemaNode.asText()
                : body != null && body.has("type") ? body.toString()   // registry handed us the schema itself
                : null;
        String schemaType = body != null && body.get("schemaType") instanceof JsonNode typeNode && typeNode.isTextual()
                ? typeNode.asText()
                : "AVRO";   // the registry did not say; the historical assumption (decode as AVRO) holds
        if (schemaJson == null) {
            throw new IllegalArgumentException("registry response for schema id " + schemaId
                    + " has no 'schema' string (expected the Confluent wire shape)");
        }
        RegistrySchema fetched = new RegistrySchema(schemaType, schemaJson);
        cache.put(schemaId, fetched);
        return fetched;
    }

    /**
     * Pretty-print a framed JSON payload as JSON. Like the Avro decode, this parses and re-emits — a payload
     * that is not JSON fails with the reason — but it does not validate against the registered schema (the
     * proxy's conformance step is the thing that enforces the schema; this tool shows what is on the wire).
     */
    private static String decodeJsonFrame(byte[] payload) {
        try {
            JsonNode document = MAPPER.readTree(payload);
            return MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(document);
        } catch (Exception e) {
            throw new IllegalArgumentException("value does not parse as JSON: " + firstLine(e.getMessage()));
        }
    }

    /**
     * Decode a framed/bare Avro payload against a schema and pretty-print it as JSON. Logical-typed positions
     * print via the dispatch table's ISO rendering (dates, timestamps, times…); bytes/fixed print as Base64;
     * unknown logical types fall through to the raw wire rendering. avro's own JsonEncoder can't do any of
     * this (it writes raw epoch days and has no logical-type awareness in 1.12.x), so the walk is hand-rolled.
     * On any failure throws {@link IllegalArgumentException} with the reason — callers decide whether
     * that is fatal (decode-avro) or a per-member fallback (consume).
     */
    private static String decodeToPrettyJson(Schema schema, byte[] payload) {
        try {
            Decoder decoder = DecoderFactory.get().binaryDecoder(payload, null);
            GenericRecord datum = new GenericDatumReader<GenericRecord>(schema).read(null, decoder);
            return MAPPER.writerWithDefaultPrettyPrinter()
                    .writeValueAsString(toJsonNode(schema, datum, "$"));
        } catch (Exception e) {
            String msg = firstLine(e.getMessage());
            throw new IllegalArgumentException("value does not decode as " + schema.getFullName()
                    + ": " + (msg.isBlank() ? e.getClass().getSimpleName() : msg));
        }
    }

    /** Walk (schema, datum) into a Jackson tree; the schema drives the shape, the logical-type table the typed leaves. */
    private static JsonNode toJsonNode(Schema schema, Object value, String path) {
        String logicalName = logicalTypeName(schema);
        if (logicalName != null) {
            LogicalTypeCoder coder = LOGICAL_TYPES.get(logicalName);
            if (coder != null) {
                return coder.toJson(schema, value, path);
            }
            // Unknown or bytes/fixed-backed logical type: fall through to the raw wire rendering (bytes/fixed → Base64).
        }
        switch (schema.getType()) {
            case RECORD:
                if (!(value instanceof IndexedRecord record)) {
                    throw new IllegalArgumentException(path + ": expected a record for " + schema.getFullName() + ", got " + className(value));
                }
                ObjectNode object = MAPPER.createObjectNode();
                for (Schema.Field field : schema.getFields()) {
                    object.set(field.name(), toJsonNode(field.schema(), record.get(field.pos()), path + "." + field.name()));
                }
                return object;
            case UNION:
                if (value == null) {
                    return NullNode.getInstance();
                }
                return toJsonNode(unionBranch(schema, value, path), value, path);
            case ARRAY:
                if (!(value instanceof List<?> items)) {
                    throw new IllegalArgumentException(path + ": expected an array, got " + className(value));
                }
                ArrayNode array = MAPPER.createArrayNode();
                for (int i = 0; i < items.size(); i++) {
                    array.add(toJsonNode(schema.getElementType(), items.get(i), path + "[" + i + "]"));
                }
                return array;
            case MAP:
                if (!(value instanceof Map<?, ?> entries)) {
                    throw new IllegalArgumentException(path + ": expected a map, got " + className(value));
                }
                ObjectNode map = MAPPER.createObjectNode();
                for (Map.Entry<?, ?> e : entries.entrySet()) {
                    map.set(String.valueOf(e.getKey()), toJsonNode(schema.getValueType(), e.getValue(), path + "." + e.getKey()));
                }
                return map;
            case ENUM:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected an enum symbol, got null");
                }
                return TextNode.valueOf(value.toString());
            case STRING:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected a string, got null");
                }
                return TextNode.valueOf(value.toString());
            case INT:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected an int, got null");
                }
                return IntNode.valueOf(((Number) value).intValue());
            case LONG:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected a long, got null");
                }
                return LongNode.valueOf(((Number) value).longValue());
            case FLOAT:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected a float, got null");
                }
                return finiteOrText(((Number) value).floatValue());
            case DOUBLE:
                if (value == null) {
                    throw new IllegalArgumentException(path + ": expected a double, got null");
                }
                return finiteOrText(((Number) value).doubleValue());
            case BOOLEAN:
                if (!(value instanceof Boolean b)) {
                    throw new IllegalArgumentException(path + ": expected a boolean, got " + className(value));
                }
                return BooleanNode.valueOf(b);
            case NULL:
                return NullNode.getInstance();
            case BYTES:
                if (!(value instanceof ByteBuffer buffer)) {
                    throw new IllegalArgumentException(path + ": expected bytes, got " + className(value));
                }
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                return TextNode.valueOf(Base64.getEncoder().encodeToString(bytes));
            case FIXED:
                if (!(value instanceof GenericFixed fixed)) {
                    throw new IllegalArgumentException(path + ": expected a fixed, got " + className(value));
                }
                return TextNode.valueOf(Base64.getEncoder().encodeToString(fixed.bytes()));
            default:
                throw new IllegalArgumentException(path + ": Avro type " + schema.getType() + " is not supported by the demo decoder");
        }
    }

    private static JsonNode finiteOrText(double value) {
        return Double.isFinite(value) ? DoubleNode.valueOf(value) : TextNode.valueOf(Double.toString(value));
    }

    private static JsonNode finiteOrText(float value) {
        return Float.isFinite(value) ? FloatNode.valueOf(value) : TextNode.valueOf(Float.toString(value));
    }

    /** The branch of a union that produced this datum (schemas declare the candidates; the wire carries the value). */
    private static Schema unionBranch(Schema schema, Object value, String path) {
        for (Schema branch : schema.getTypes()) {
            if (branchMatches(branch, value)) {
                return branch;
            }
        }
        throw new IllegalArgumentException(path + ": value of type " + className(value) + " matches no branch of the union");
    }

    private static boolean branchMatches(Schema branch, Object value) {
        switch (branch.getType()) {
            case NULL: return value == null;
            case INT: return value instanceof Integer;
            case LONG: return value instanceof Long;
            case FLOAT: return value instanceof Float;
            case DOUBLE: return value instanceof Double;
            case STRING: return value instanceof CharSequence;
            case BOOLEAN: return value instanceof Boolean;
            case ENUM: return value instanceof org.apache.avro.generic.GenericEnumSymbol;
            case RECORD: return value instanceof IndexedRecord;
            case ARRAY: return value instanceof List;
            case MAP: return value instanceof Map;
            case BYTES: return value instanceof ByteBuffer;
            case FIXED: return value instanceof GenericFixed;
            default: return false;
        }
    }

    private static String className(Object value) {
        return value == null ? "null" : value.getClass().getSimpleName();
    }

    private static void decodeAvro(Map<String, List<String>> opts) {
        byte[] frameFile;
        try {
            frameFile = readFile(requiredOne(opts, "--frame-file"));
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot read --frame-file: " + firstLine(e.getMessage()));
        }
        Framed framed = stripFrame(frameFile);
        Schema schema = schemaFor(opts, framed);
        System.out.println(decodeToPrettyJson(schema, framed.payload()));
    }

    private static Schema schemaFor(Map<String, List<String>> opts, Framed framed) {
        boolean hasSchemaFile = opts.containsKey("--schema");
        boolean hasRegistryUrl = opts.containsKey("--registry-url");
        require(hasSchemaFile != hasRegistryUrl, "schema", "exactly one of --schema and --registry-url is required");
        if (hasSchemaFile) {
            require(!opts.containsKey("--schema-id"), "--schema-id", "--schema-id only makes sense with --registry-url");
            try {
                return new Schema.Parser().parse(Files.readString(Path.of(opts.get("--schema").get(0))));
            } catch (IOException e) {
                throw new IllegalArgumentException("cannot read --schema: " + firstLine(e.getMessage()));
            } catch (Exception e) {
                throw new IllegalArgumentException("cannot parse --schema: " + firstLine(e.getMessage()));
            }
        }
        require(opts.get("--registry-url").get(0).startsWith("http://") || opts.get("--registry-url").get(0).startsWith("https://"),
                "--registry-url", "expected an http(s) URL");
        Integer explicitId = opts.containsKey("--schema-id") ? parseIntOpt(opts, "--schema-id", -1) : null;
        require(explicitId == null || explicitId >= 0, "--schema-id", "must not be negative");
        if (explicitId != null && framed.schemaId() >= 0 && explicitId != framed.schemaId()) {
            throw new IllegalArgumentException("--schema-id " + explicitId + " does not match the frame's embedded schema id "
                    + framed.schemaId());
        }
        int schemaId = explicitId != null ? explicitId : framed.schemaId();
        require(schemaId >= 0, "--schema-id", "no frame id to fall back on; the payload is not framed - pass --schema-id");
        RegistrySchema fetched = fetchSchemaById(opts.get("--registry-url").get(0), schemaId, new HashMap<>());
        require(!fetched.isJson(), "--registry-url", "registry reports schemaType JSON for schema id " + schemaId
                + "; decode-avro decodes AVRO — for framed JSON, use 'record consume' or strip the frame and pipe to jq");
        return fetched.avro(schemaId);
    }

    private static void consume(Map<String, List<String>> opts) {
        String bootstrap = requiredOne(opts, "--bootstrap");
        String topic = requiredOne(opts, "--topic");
        String registryUrl = requiredOne(opts, "--registry-url");
        int timeoutMs = parseIntOpt(opts, "--timeout-ms", 10_000);
        int maxRecords = parseIntOpt(opts, "--max-records", Integer.MAX_VALUE);
        require(timeoutMs >= 0, "--timeout-ms", "must not be negative");
        require(maxRecords >= 0, "--max-records", "must not be negative");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        // A fresh throwaway group each run: from-earliest is what the walkthroughs want, and nothing commits.
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "demo-rig-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        applySasl(props, opts);

        Map<Integer, RegistrySchema> schemaCache = new HashMap<>();
        long idleDeadline = System.currentTimeMillis() + timeoutMs;
        int printed = 0;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (printed < maxRecords) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(Duration.ofMillis(250));
                } catch (RuntimeException e) {
                    // A partition-level failure from the broker (a record failed during fetch) surfaces
                    // here as a fetch error — print FAILED naming whatever offset the message carries and
                    // stop: re-polling cannot get past a record the broker rejects.
                    System.out.printf("FAILED %s: %s%n", e.getClass().getSimpleName(), firstLine(e.getMessage()));
                    return;
                }
                if (records.isEmpty()) {
                    if (System.currentTimeMillis() >= idleDeadline) {
                        break;
                    }
                    continue;
                }
                idleDeadline = System.currentTimeMillis() + timeoutMs;
                for (ConsumerRecord<byte[], byte[]> record : records) {
                    printMember(record, registryUrl, schemaCache);
                    printed++;
                    if (printed >= maxRecords) {
                        break;
                    }
                }
            }
        }
        System.err.printf("consume: %d record(s)%n", printed);
    }

    private static void printMember(ConsumerRecord<byte[], byte[]> record, String registryUrl, Map<Integer, RegistrySchema> cache) {
        StringBuilder header = new StringBuilder()
                .append("partition=").append(record.partition())
                .append(" offset=").append(record.offset())
                .append(" key=").append(printable(record.key()));
        if (record.headers().toArray().length > 0) {
            StringBuilder headers = new StringBuilder();
            for (Header h : record.headers()) {
                if (!headers.isEmpty()) {
                    headers.append(',');
                }
                headers.append(h.key()).append('=').append(printable(h.value()));
            }
            header.append(" headers=").append(headers);
        }
        byte[] value = record.value();
        if (value == null) {
            System.out.println(header.append(" tombstone (null value)"));
            return;
        }
        Framed framed = stripFrame(value);
        if (framed.schemaId() < 0) {
            String reason = value.length == 0 ? "empty value, not a Confluent frame"
                    : "not a Confluent frame (first byte 0x" + String.format("%02x", value[0]) + ")";
            undecodable(header, reason, value);
            return;
        }
        try {
            RegistrySchema fetched = fetchSchemaById(registryUrl, framed.schemaId(), cache);
            String json = fetched.isJson()
                    ? decodeJsonFrame(framed.payload())
                    : decodeToPrettyJson(fetched.avro(framed.schemaId()), framed.payload());
            System.out.println(header);
            System.out.println(json);
        } catch (IllegalArgumentException e) {
            undecodable(header, e.getMessage(), value);
        }
    }

    /** Labelled hex/ASCII fallback for a member that cannot be decoded; bounded so huge values stay readable. */
    private static void undecodable(StringBuilder header, String reason, byte[] value) {
        System.out.println(header.append(" UNDECODABLE member: ").append(reason));
        int shown = Math.min(value.length, 64);
        StringBuilder hex = new StringBuilder();
        StringBuilder ascii = new StringBuilder();
        for (int i = 0; i < shown; i++) {
            int b = value[i] & 0xFF;
            hex.append(String.format("%02x%s", b, i + 1 < shown ? " " : ""));
            ascii.append(b >= 0x20 && b <= 0x7E ? (char) b : '.');
        }
        if (value.length > shown) {
            hex.append(" ...");
        }
        System.out.println("  hex: " + hex + (value.length > shown ? " (" + value.length + " bytes total)" : ""));
        System.out.println("  ascii: " + ascii);
    }

    /** UTF-8 as printable ASCII when every byte is printable (keys, header values); hex otherwise; null as {@code <null>}. */
    private static String printable(byte[] bytes) {
        if (bytes == null) {
            return "<null>";
        }
        for (byte b : bytes) {
            int v = b & 0xFF;
            if (v < 0x20 || v > 0x7E) {
                StringBuilder hex = new StringBuilder("hex:");
                for (byte h : bytes) {
                    hex.append(String.format("%02x", h));
                }
                return hex.toString();
            }
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static int parseIntOpt(Map<String, List<String>> opts, String flag, int fallback) {
        List<String> values = opts.get(flag);
        if (values == null || values.isEmpty()) {
            return fallback;
        }
        try {
            return Integer.parseInt(values.get(0));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(flag + ": expected an integer, got: " + values.get(0));
        }
    }

    private static String abbreviate(String s, int max) {
        if (s == null) {
            return "";
        }
        String firstLine = firstLine(s);
        return firstLine.length() <= max ? firstLine : firstLine.substring(0, max) + "...";
    }

    // ---------------------------------------------------------------- send

    private static void send(Map<String, List<String>> opts) throws IOException {
        String bootstrap = requiredOne(opts, "--bootstrap");
        String topic = requiredOne(opts, "--topic");
        byte[] value = valueBytes(opts);
        int schemaId = opts.containsKey("--schema-id") ? Integer.parseInt(opts.get("--schema-id").get(0)) : -1;
        boolean framed = schemaId >= 0;
        if (framed) {
            require(value != null, "--schema-id", "--schema-id frames a value; it cannot be combined with --tombstone or --empty");
            ByteBuffer buf = ByteBuffer.allocate(5 + value.length);
            buf.put((byte) 0);
            buf.putInt(schemaId);
            buf.put(value);
            value = buf.array();
        }

        byte[] key = null;
        if (opts.containsKey("--key")) {
            key = opts.get("--key").get(0).getBytes(StandardCharsets.UTF_8);
        } else if (opts.containsKey("--key-file")) {
            key = readFile(opts.get("--key-file").get(0));
        }
        List<Header> headers = new ArrayList<>();
        for (String h : opts.getOrDefault("--header", List.of())) {
            int eq = h.indexOf('=');
            require(eq > 0, "--header", "expected KEY=VALUE (got: " + h + ")");
            headers.add(new RecordHeader(h.substring(0, eq), h.substring(eq + 1).getBytes(StandardCharsets.UTF_8)));
        }

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        props.put("acks", "all");
        // Demos want fast, visible outcomes, not long retry loops.
        // linger.ms is set explicitly: 4.x defaults it (5 ms), which would make
        // delivery.timeout.ms >= linger.ms + request.timeout.ms fail validation below.
        props.put("linger.ms", "0");
        props.put("retries", orDefault(opts, "--retries", "0"));
        props.put("request.timeout.ms", orDefault(opts, "--timeout-ms", "15000"));
        props.put("delivery.timeout.ms", orDefault(opts, "--timeout-ms", "15000"));
        // Governs how long send() blocks on the initial metadata fetch; defaults to 60 s,
        // which would stall the demo's failure paths for a minute.
        props.put("max.block.ms", orDefault(opts, "--timeout-ms", "15000"));
        applySasl(props, opts);

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, null, null, key, value, headers);
            try {
                RecordMetadata md = producer.send(record).get();
                System.out.printf("ACCEPTED partition=%d offset=%d%n", md.partition(), md.offset());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting for the broker", e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                System.out.printf("REJECTED %s: %s%n", cause.getClass().getSimpleName(), firstLine(cause.getMessage()));
            }
        }
    }

    private static byte[] valueBytes(Map<String, List<String>> opts) throws IOException {
        int sources = 0;
        for (String f : List.of("--value-file", "--value-string", "--tombstone", "--empty")) {
            if (opts.containsKey(f)) {
                sources++;
            }
        }
        require(sources == 1, "value", "exactly one of --value-file, --value-string, --tombstone, --empty is required");
        if (opts.containsKey("--tombstone")) {
            return null;
        }
        if (opts.containsKey("--empty")) {
            return new byte[0];
        }
        if (opts.containsKey("--value-string")) {
            return opts.get("--value-string").get(0).getBytes(StandardCharsets.UTF_8);
        }
        return readFile(opts.get("--value-file").get(0));
    }

    private static byte[] readFile(String file) throws IOException {
        if ("-".equals(file)) {
            try (InputStream in = System.in) {
                return in.readAllBytes();
            }
        }
        return Files.readAllBytes(Path.of(file));
    }

    private static String firstLine(String s) {
        if (s == null) {
            return "";
        }
        int i = s.indexOf('\n');
        int j = s.indexOf('\r');
        int end = i < 0 ? j : (j < 0 ? i : Math.min(i, j));
        return end < 0 ? s : s.substring(0, end);
    }

    // ---------------------------------------------------------------- arg parsing

    private static Map<String, List<String>> parseOptions(String[] args, int from) {
        Map<String, List<String>> opts = new LinkedHashMap<>();
        for (int i = from; i < args.length; i++) {
            String arg = args[i];
            switch (arg) {
                case "--tombstone", "--empty" -> opts.computeIfAbsent(arg, k -> new ArrayList<>()).add("true");
                case "-h", "--help", "help" -> usage(0);
                default -> {
                    if (!arg.startsWith("--")) {
                        throw new IllegalArgumentException("unexpected argument: " + arg);
                    }
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("missing value for " + arg);
                    }
                    opts.computeIfAbsent(arg, k -> new ArrayList<>()).add(args[++i]);
                }
            }
        }
        return opts;
    }

    private static String orDefault(Map<String, List<String>> opts, String flag, String fallback) {
        List<String> values = opts.get(flag);
        return values == null || values.isEmpty() ? fallback : values.get(0);
    }

    private static String requiredOne(Map<String, List<String>> opts, String flag) {
        List<String> values = opts.get(flag);
        if (values == null || values.isEmpty()) {
            throw new IllegalArgumentException("missing required option " + flag);
        }
        return values.get(0);
    }

    private static void usage(int exit) {
        System.out.println("""
                usage:
                  SendRecord encode-avro --schema FILE.avsc --value-json FILE.json > out.bin
                  SendRecord decode-avro (--schema FILE.avsc | --registry-url URL [--schema-id N]) --frame-file F
                  SendRecord consume --bootstrap HOST:PORT --registry-url URL --topic TOPIC
                                     [--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config '...']
                                     [--max-records N] [--timeout-ms M]
                  SendRecord send --bootstrap HOST:PORT --topic TOPIC
                                  [--key STRING | --key-file FILE]
                                  [--header KEY=VALUE]...
                                  (--value-file FILE | - for stdin | --value-string STRING | --tombstone | --empty)
                                  [--schema-id N] [--timeout-ms N] [--retries N]
                                  [--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config '...']
                """);
        System.exit(exit);
    }
}
