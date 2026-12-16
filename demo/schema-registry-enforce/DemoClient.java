/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class DemoClient {

    static final String TOPIC = "orders";

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        int avroSchemaId = Integer.parseInt(args[1]);
        int jsonSchemaId = Integer.parseInt(args[2]);
        Path avroSchemaPath = Path.of(args[3]);

        Schema avroSchema = new Schema.Parser().parse(Files.readString(avroSchemaPath));

        byte[] validAvro = frame(avroSchemaId, encodeAvro(avroSchema, "ord-1", 42.5d));
        byte[] brokenAvro = frame(avroSchemaId, truncate(encodeAvro(avroSchema, "ord-2", 99.0d), 4));
        byte[] validJson = frame(jsonSchemaId, "{\"id\":\"ord-3\",\"amount\":17.25}".getBytes(StandardCharsets.UTF_8));
        byte[] invalidJson = frame(jsonSchemaId, "{\"id\":\"ord-4\",\"amount\":\"seventeen\"}".getBytes(StandardCharsets.UTF_8));
        byte[] unframed = "hello, this is not framed".getBytes(StandardCharsets.UTF_8);

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        props.put("acks", "all");

        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            attempt(producer, "valid Avro (id=ord-1, amount=42.5)", validAvro);
            attempt(producer, "Avro framed but undecodable against schema (truncated)", brokenAvro);
            attempt(producer, "valid JSON (id=ord-3, amount=17.25)", validJson);
            attempt(producer, "JSON with amount as string (schema requires number)", invalidJson);
            attempt(producer, "unframed payload (no Confluent wire format)", unframed);
            attempt(producer, "tombstone (null value, no framing required)", null);
        }
    }

    static void attempt(KafkaProducer<byte[], byte[]> producer, String label, byte[] value) {
        try {
            RecordMetadata md = producer.send(new ProducerRecord<>(TOPIC, label.getBytes(StandardCharsets.UTF_8), value)).get();
            System.out.printf("%-72s -> ACCEPTED (partition=%d offset=%d)%n", label, md.partition(), md.offset());
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            System.out.printf("%-72s -> REJECTED (%s: %s)%n", label,
                    cause == null ? e.getClass().getSimpleName() : cause.getClass().getSimpleName(),
                    cause == null ? e.getMessage() : firstLine(cause.getMessage()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    static byte[] frame(int schemaId, byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(5 + payload.length);
        buf.put((byte) 0);
        buf.putInt(schemaId);
        buf.put(payload);
        return buf.array();
    }

    static byte[] encodeAvro(Schema schema, String id, double amount) throws java.io.IOException {
        GenericRecord record = new GenericData.Record(schema);
        record.put("id", id);
        record.put("amount", amount);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    static byte[] truncate(byte[] bytes, int drop) {
        byte[] out = new byte[bytes.length - drop];
        System.arraycopy(bytes, 0, out, 0, out.length);
        return out;
    }

    static String firstLine(String s) {
        if (s == null) {
            return "";
        }
        int i = s.indexOf('\n');
        return i < 0 ? s : s.substring(0, i);
    }
}
