/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * The demo's record tool — the one small Java program in the demo (everything else is CLI: {@code podman},
 * {@code kafka-console-*}, {@code curl}, {@code jq}). It exists because producing
 * <em>deliberately non-conformant</em> records (truncated frames, wrongly-typed payloads), true tombstones
 * (null values, which the Kafka console producer cannot emit reliably) and zero-byte values cannot be done
 * faithfully with the stock CLI clients, and because the pre-canned Avro fixtures need a real Avro encoder.
 *
 * <p>Two verbs:</p>
 * <pre>
 *   SendRecord encode-avro --schema FILE.avsc --value-json FILE.json &gt; out.bin
 *       Encode a JSON document to Avro binary against a schema. Bytes go to stdout. Fails with a precise
 *       error (naming the JSON path) if the document does not coerce to the schema.
 *
 *   SendRecord send --bootstrap HOST:PORT --topic TOPIC
 *                   [--key STRING | --key-file FILE]
 *                   [--header KEY=VALUE]...   (repeatable; KEY before the first '=')
 *                   [--schema-id N]
 *                   (--value-file FILE | --value-string STRING | --tombstone | --empty)
 *                   [--timeout-ms N] [--retries N]
 *                   [--header KEY=VALUE]...   (repeatable; KEY before the first '=')
 *       Produce one record. --schema-id wraps the value bytes in Confluent wire framing
 *       (magic byte 0x00 + big-endian int32 id) before sending. --value-file - reads the value from stdin.
 *       Prints exactly one line: ACCEPTED partition=&lt;p&gt; offset=&lt;o&gt;, or REJECTED &lt;Cause&gt;: &lt;first line of message&gt;.
 *       Exit code is 0 whether the record was accepted or rejected (the outcome is the point, and either is
 *       a successful run of the tool); 2 on usage or I/O errors.
 * </pre>
 */
public class SendRecord {

    private static final PrintStream ERR = System.err;

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage(2);
        }
        try {
            switch (args[0]) {
                case "send" -> send(parseOptions(args, 1));
                case "encode-avro" -> encodeAvro(parseOptions(args, 1));
                case "-h", "--help", "help" -> usage(0);
                default -> {
                    ERR.println("unknown verb: " + args[0]);
                    usage(2);
                }
            }
        } catch (IllegalArgumentException e) {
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

    /** Minimal, strict JSON → Avro converter for the flat documents the demos ship. Path-carrying errors. */
    private static Object convert(Schema schema, JsonNode node, String path) {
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
                  SendRecord send --bootstrap HOST:PORT --topic TOPIC
                                  [--key STRING | --key-file FILE]
                                  [--header KEY=VALUE]...
                                  (--value-file FILE | - for stdin | --value-string STRING | --tombstone | --empty)
                                  [--schema-id N] [--timeout-ms N] [--retries N]
                """);
        System.exit(exit);
    }
}
