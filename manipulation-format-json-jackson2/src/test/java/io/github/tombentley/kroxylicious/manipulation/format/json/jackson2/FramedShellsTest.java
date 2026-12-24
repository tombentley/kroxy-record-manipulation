/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.format.json.jackson2;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The framing shells around {@link JsonCodec}: round trips, tags, framing descriptors and byte fidelity.
 */
class FramedShellsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode sample() throws Exception {
        return MAPPER.readTree("{\"name\":\"tofu\",\"count\":3}");
    }

    private static byte[] member(long id, String document) {
        byte[] payload = document.getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt((int) id);
        out.put(payload);
        return out.array();
    }

    private static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    @Test
    void confluentShellRoundTripsTheTree() throws Exception {
        ConfluentJsonCodec shell = new ConfluentJsonCodec(42L);
        JsonNode tree = sample();
        ByteBuffer written = shell.write(tree);
        assertThat(written.remaining()).isEqualTo(5 + "{\"name\":\"tofu\",\"count\":3}".getBytes(StandardCharsets.UTF_8).length);
        assertThat(shell.read(written)).isEqualTo(tree);
    }

    @Test
    void confluentShellRejectsUnframedBytes() {
        ConfluentJsonCodec shell = new ConfluentJsonCodec(42L);
        assertThatThrownBy(() -> shell.read(ByteBuffer.wrap("{\"a\":1}".getBytes(StandardCharsets.UTF_8))))
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException.class);
    }

    @Test
    void confluentShellPreservesWhitespaceFreeReEncoding() throws Exception {
        ConfluentJsonCodec shell = new ConfluentJsonCodec(42L);
        JsonNode tree = MAPPER.readTree("{ \"name\" : \"tofu\" , \"count\" : 3 }");
        // re-encoding normalises insignificant whitespace; key order is preserved
        JsonNode reRead = shell.read(shell.write(tree));
        assertThat(reRead).isEqualTo(tree);
        assertThat(reRead.fieldNames()).toIterable().containsExactly("name", "count");
    }

    @Test
    void headerShellRoundTripsTheTreeWithoutAnyPrefix() throws Exception {
        HeaderJsonCodec shell = new HeaderJsonCodec(42L, "__value_schema_id", 4);
        JsonNode tree = sample();
        ByteBuffer written = shell.write(tree);
        assertThat(written.remaining())
                .isEqualTo("{\"name\":\"tofu\",\"count\":3}".getBytes(StandardCharsets.UTF_8).length);
        assertThat(written.array()).containsExactly("{\"name\":\"tofu\",\"count\":3}".getBytes(StandardCharsets.UTF_8));
        assertThat(shell.read(written)).isEqualTo(tree);
    }

    @Test
    void shellsAreTaggedByClassAndId() {
        assertThat(new ConfluentJsonCodec(42L).tag()).isEqualTo(new CodecTag(ConfluentJsonCodec.class, 42L));
        assertThat(new HeaderJsonCodec(42L, "h", 4).tag()).isEqualTo(new CodecTag(HeaderJsonCodec.class, 42L));
        assertThat(new ConfluentJsonCodec(42L).tag()).isNotEqualTo(new CodecTag(ConfluentJsonCodec.class, 43L));
        assertThat(new ConfluentJsonCodec(42L).tag().codec())
                .isNotEqualTo(new HeaderJsonCodec(42L, "h", 4).tag().codec());
    }

    @Test
    void shellsReportTheirFramingDescriptors() {
        ConfluentJsonCodec confluent = new ConfluentJsonCodec(42L);
        assertThat(confluent.framing().family()).isEqualTo("confluent");
        assertThat(confluent.framing().prefixLength()).isEqualTo(5);
        assertThat(confluent.framing().header()).isNull();
        assertThat(confluent.framing().idBytes()).isEqualTo(4);
        assertThat(confluent.framing().encoding()).isEqualTo("strict");
        assertThat(confluent.framing().encode(42L)).containsExactly(0, 0, 0, 0, 42);

        HeaderJsonCodec header = new HeaderJsonCodec(7L, "__key_schema_id", 8);
        assertThat(header.framing().family()).isEqualTo("header");
        assertThat(header.framing().prefixLength()).isZero();
        assertThat(header.framing().header()).isEqualTo("__key_schema_id");
        assertThat(header.framing().idBytes()).isEqualTo(8);
        assertThat(header.framing().encoding()).isEqualTo("strict");
        assertThat(header.framing().encode(7L)).containsExactly(0, 0, 0, 0, 0, 0, 0, 7);

        HeaderJsonCodec header32 = new HeaderJsonCodec(7L, "h", 4);
        assertThat(header32.framing().encode(7L)).containsExactly(0, 0, 0, 7);
        assertThatThrownBy(() -> header32.framing().encode("nope"))
                .isInstanceOf(io.github.tombentley.kroxylicious.manipulation.spi.error.PermanentTransformException.class);
    }

    @Test
    void codecForSelectsByFamilyAndRejectsTheUnsupported() {
        assertThat(JsonFramedShells.codecFor(new ConfluentJsonCodec(42L).framing(), 42L))
                .isInstanceOf(ConfluentJsonCodec.class);
        assertThat(JsonFramedShells.codecFor(new HeaderJsonCodec(42L, "h", 4).framing(), 42L))
                .isInstanceOf(HeaderJsonCodec.class);
        var alien = new io.github.tombentley.kroxylicious.manipulation.spi.payload.Framing() {
            @Override
            public String family() {
                return "glue";
            }

            @Override
            public int prefixLength() {
                return 3;
            }

            @Override
            public @edu.umd.cs.findbugs.annotations.Nullable String header() {
                return null;
            }

            @Override
            public int idBytes() {
                return 4;
            }

            @Override
            public String encoding() {
                return "strict";
            }

            @Override
            public byte[] encode(Object schemaKey) {
                return new byte[0];
            }
        };
        assertThat(JsonFramedShells.codecFor(alien, 42L)).isNull();
    }

    @Test
    void tagReuseReturnsTheCarriedTreeWithoutParsing() throws Exception {
        ConfluentJsonCodec shell = new ConfluentJsonCodec(42L);
        PayloadContext context = PayloadContext.simple();
        JsonNode tree = sample();
        Payload payload = context.write(shell, tree);
        assertThat(context.read(payload, shell)).isSameAs(tree);
    }

    @Test
    void deframedUneditedMemberServesItsOriginalBytes() throws Exception {
        ConfluentJsonCodec shell = new ConfluentJsonCodec(42L);
        PayloadContext context = PayloadContext.simple();
        byte[] member = member(42L, "{ \"name\" : \"tofu\" }");
        JsonNode tree = shell.read(ByteBuffer.wrap(member));
        Payload payload = context.writeFramed(shell, tree, ByteBuffer.wrap(member));
        assertThat(copy(payload.bytes())).containsExactly(member); // byte fidelity, whitespace included
        assertThat(copy(payload.unframedBytes()))
                .containsExactly("{ \"name\" : \"tofu\" }".getBytes(StandardCharsets.UTF_8));
    }
}
