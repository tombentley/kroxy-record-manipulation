/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

import io.kroxylicious.identity.Subject;

import io.github.tombentley.kroxylicious.manipulation.format.avro.generic.AvroSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.format.json.jackson2.JsonSchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.framing.confluent.framing.ConfluentFraming;
import io.github.tombentley.kroxylicious.manipulation.records.BatchView;
import io.github.tombentley.kroxylicious.manipulation.records.HeaderView;
import io.github.tombentley.kroxylicious.manipulation.records.RecordEdit;
import io.github.tombentley.kroxylicious.manipulation.records.RecordView;
import io.github.tombentley.kroxylicious.manipulation.records.ResolvedRecord;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepEdit;
import io.github.tombentley.kroxylicious.manipulation.spi.record.StepInput;

final class TestSupport {

    static final String AVRO_SCHEMA = """
            {"type":"record","name":"Widget","fields":[{"name":"name","type":"string"},{"name":"count","type":"int"}]}
            """;

    static final String JSON_SCHEMA = """
            {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
             "properties":{"name":{"type":"string"}},"required":["name"]}
            """;

    static final String AVRO_NULL_ITEMS_SCHEMA = """
            {"type":"record","name":"Bomb","fields":[{"name":"items","type":{"type":"array","items":"null"}}]}
            """;

    static byte[] avroNullItems(long count) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            encoder.writeArrayStart();
            encoder.setItemCount(count);
            encoder.writeArrayEnd();
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    private TestSupport() {
    }

    /** The real built-in compilers (Avro via avro-generic, JSON via jackson2), resolved as the proxy would enumerate them. */
    static io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers compilers() {
        return io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers
                .of(java.util.List.of(new AvroSchemaCompiler(), new JsonSchemaCompiler()));
    }

    /** Prepends the Confluent wire framing (magic byte + big-endian schema id) to a payload. */
    static byte[] framed(int schemaId, byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(5 + payload.length);
        buffer.put(ConfluentFraming.MAGIC);
        buffer.putInt(schemaId);
        buffer.put(payload);
        return buffer.array();
    }

    static byte[] avroWidget(String name, int count) {
        Schema schema = new Schema.Parser().parse(AVRO_SCHEMA);
        GenericRecord record = new GenericData.Record(schema);
        record.put("name", name);
        record.put("count", count);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    static byte[] json(String document) {
        return document.getBytes(StandardCharsets.UTF_8);
    }

    static ResolvedRecord resolved(byte[] key, byte[] value) {
        return new ResolvedRecord(
                key == null ? null : ByteBuffer.wrap(key).asReadOnlyBuffer(),
                value == null ? null : ByteBuffer.wrap(value).asReadOnlyBuffer(),
                List.of(),
                0L);
    }

    static StepInput stepInput(StepEdit pending, ResolvedRecord resolved) {
        RecordView backing = recordView(resolved.key(), resolved.value());
        return new StepInput() {
            @Override
            public String topic() {
                return "test-topic";
            }

            @Override
            public int partition() {
                return 0;
            }

            @Override
            public Subject subject() {
                return Subject.anonymous();
            }

            @Override
            public BatchView batch() {
                return batchViewProxy();
            }

            @Override
            public long offset() {
                return backing.offset();
            }

            @Override
            public long timestamp() {
                return backing.timestamp();
            }

            @Override
            public int sequence() {
                return backing.sequence();
            }

            @Override
            public int sizeInBytes() {
                return backing.sizeInBytes();
            }

            @Override
            public ResolvedRecord resolved() {
                return resolved;
            }
        };
    }

    static StepEdit keep() {
        return new StepEdit(RecordEdit.keep());
    }

    static StepEdit edit(RecordEdit edit) {
        return new StepEdit(edit);
    }

    static RecordView recordView(ByteBuffer key, ByteBuffer value) {
        return new RecordView() {
            @Override
            public long offset() {
                return 0;
            }

            @Override
            public long timestamp() {
                return 0;
            }

            @Override
            public int sequence() {
                return -1;
            }

            @Override
            public boolean hasKey() {
                return key != null;
            }

            @Override
            public ByteBuffer key() {
                return key;
            }

            @Override
            public boolean hasValue() {
                return value != null;
            }

            @Override
            public ByteBuffer value() {
                return value;
            }

            @Override
            public List<HeaderView> headers() {
                return List.of();
            }

            @Override
            public int sizeInBytes() {
                return 0;
            }
        };
    }

    static BatchView batchViewProxy() {
        return (BatchView) java.lang.reflect.Proxy.newProxyInstance(TestSupport.class.getClassLoader(),
                new Class<?>[]{ BatchView.class },
                (proxy, method, args) -> {
                    Class<?> returnType = method.getReturnType();
                    if (returnType == boolean.class) {
                        return false;
                    }
                    if (returnType.isPrimitive()) {
                        return 0;
                    }
                    if (returnType == String.class) {
                        return "";
                    }
                    if (returnType == List.class) {
                        return List.of();
                    }
                    return null;
                });
    }
}
