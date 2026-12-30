/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.frame;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.EncoderFactory;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.framing.confluent.registry.SchemaRegistryClient;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompiler;
import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaCompilers;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadInitializationContext;

/**
 * Shared scaffolding for the frame-module tests: an in-process registry client and a service-context double
 * that hands it out by name.
 */
final class FrameTestSupport {

    static final String STRING_SCHEMA = """
            {"type":"record","name":"Str","fields":[{"name":"s","type":"string"}]}""";

    static final String JSON_SCHEMA = """
            {"type":"object","properties":{"s":{"type":"string"}},"required":["s"]}""";

    private FrameTestSupport() {
    }

    static SchemaRegistryClient client(MockRegistry registry, SchemaCompilers compilers) {
        return new SchemaRegistryClient(java.net.URI.create(registry.baseUrl()), null,
                java.time.Duration.ofSeconds(2), 1024, java.time.Duration.ofSeconds(30), compilers);
    }

    static PayloadInitializationContext serviceContext(SchemaRegistryClient client) {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                throw new PluginConfigurationException("no plugins in this test");
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (!"registry".equals(instanceName)) {
                    throw new PluginConfigurationException("no service named '" + instanceName + "' in this test");
                }
                return serviceClass.cast(client);
            }
        };
    }

    /**
     * A service context that also resolves compiler plugins by implementation name, optionally strict —
     * a {@code client} of {@code null} makes any registry resolution blow up, proving a pipeline names no
     * registry anywhere.
     */
    static PayloadInitializationContext pluginContext(java.util.Map<String, ? extends SchemaCompiler> compilers,
                                                      @edu.umd.cs.findbugs.annotations.Nullable SchemaRegistryClient client) {
        return new PayloadInitializationContext() {
            @Override
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                SchemaCompiler compiler = compilers.get(implementationName);
                if (compiler == null) {
                    throw new PluginConfigurationException("no plugin named '" + implementationName + "' in this test");
                }
                if (!pluginClass.isInstance(compiler)) {
                    throw new PluginConfigurationException(
                            "plugin named '" + implementationName + "' is not a " + pluginClass.getSimpleName());
                }
                return pluginClass.cast(compiler);
            }

            @Override
            public <S> S serviceClient(Class<S> serviceClass, String instanceName) {
                if (client == null) {
                    throw new IllegalStateException("no registry in a file-configured pipeline — but one was asked for");
                }
                return serviceClass.cast(client);
            }
        };
    }

    static byte[] avroBinary(String schemaText, String fieldName, Object value) {
        Schema schema = new Schema.Parser().parse(schemaText);
        GenericData.Record record = new GenericData.Record(schema);
        record.put(fieldName, value);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            var encoder = EncoderFactory.get().binaryEncoder(out, null);
            new GenericDatumWriter<>(schema).write(record, encoder);
            encoder.flush();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toByteArray();
    }

    static byte[] frame(long id, byte[] payload) {
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    static ByteBuffer buffer(byte[] bytes) {
        return ByteBuffer.wrap(bytes);
    }
}
