/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link Payload.SchemaTagged} case: the pre-parse payload — member bytes plus the resolved
 * schema identity, the open dispatch token and the opaque resolved schema, carried as one unit.
 */
class PayloadSchemaTaggedTest {

    private static final byte[] MEMBER = "\u0000\u0000\u0000*olleh".getBytes(StandardCharsets.UTF_8); // magic-ish prefix + payload
    private static final byte[] PAYLOAD = "olleh".getBytes(StandardCharsets.UTF_8);
    private static final Framing HEADER_FRAMING = new Framing() {
        @Override
        public String family() {
            return "header";
        }

        @Override
        public int prefixLength() {
            return 0;
        }

        @Override
        public String header() {
            return "__value_schema_id";
        }

        @Override
        public int idBytes() {
            return 4;
        }

        @Override
        public String encoding() {
            return "binary";
        }

        @Override
        public byte[] encode(Object schemaId) {
            return new byte[]{ 0, 0, 0, 42 };
        }
    };

    private final ReverseStringCodec codec = ReverseStringCodec.jsonLike();

    private static SchemaTaggedFixture member() {
        return new SchemaTaggedFixture();
    }

    /** An in-band framed member: memberBytes = prefix + payload. */
    private static final class SchemaTaggedFixture {
        final SchemaId id = new ContentId(42);
        final String rawSchemaType = "AVRO";
        final Object resolvedSchema = new Object();

        Payload payload(ByteBuffer payloadBytes, ByteBuffer memberBytes) {
            return Payload.SchemaTagged.of(id, rawSchemaType, resolvedSchema, payloadBytes, memberBytes, null);
        }

        Payload inBand() {
            return payload(ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(MEMBER));
        }

        Payload outOfBand() {
            return Payload.SchemaTagged.of(id, rawSchemaType, resolvedSchema,
                    ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), HEADER_FRAMING);
        }

        Payload unframed() {
            return Payload.SchemaTagged.of(id, rawSchemaType, resolvedSchema,
                    ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        }
    }

    @Test
    void rejectsAZeroRemainingMemberButAllowsAZeroRemainingPayload() {
        SchemaTaggedFixture t = member();
        assertThatThrownBy(() -> t.payload(ByteBuffer.wrap(PAYLOAD), ByteBuffer.allocate(0)))
                .isInstanceOf(IllegalArgumentException.class);
        // a frame carrying no payload is a syntactically valid member — the reader steps reject it, not the case
        Payload emptyPayload = t.payload(ByteBuffer.allocate(0), ByteBuffer.wrap(new byte[]{ 0, 0, 0, 42, 0 }));
        assertThat(emptyPayload.unframedBytes().remaining()).isZero();
        assertThat(emptyPayload.bytes().remaining()).isEqualTo(5);
    }

    @Test
    void rejectsNullBuffers() {
        SchemaTaggedFixture t = member();
        assertThatThrownBy(() -> t.payload(null, ByteBuffer.wrap(MEMBER))).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> t.payload(ByteBuffer.wrap(PAYLOAD), null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void rejectsABlankRawSchemaType() {
        assertThatThrownBy(() -> Payload.SchemaTagged.of(new ContentId(1), "  ", null,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Payload.SchemaTagged.of(new ContentId(1), "", null,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void exposesUnframedAndMemberViewsAsDistinctReadOnlyDuplicates() {
        Payload payload = member().inBand();
        ByteBuffer unframed = payload.unframedBytes();
        ByteBuffer asBytes = payload.bytes();
        ByteBuffer memberBytes = ((Payload.SchemaTagged) payload).memberBytes();

        assertThat(Copying.copy(unframed)).isEqualTo(PAYLOAD);

        // bytes() hands the member as it arrived, framing included
        assertThat(asBytes.remaining()).isEqualTo(MEMBER.length);
        assertThat(memberBytes.remaining()).isEqualTo(MEMBER.length);
        assertThat(asBytes).isNotSameAs(memberBytes);
        assertThat(unframed.isReadOnly()).isTrue();
        assertThat(asBytes.isReadOnly()).isTrue();
        assertThat(memberBytes.isReadOnly()).isTrue();
    }

    @Test
    void bothViewsShareContentWithTheSourceBuffers() {
        ByteBuffer payloadBuffer = ByteBuffer.wrap(PAYLOAD.clone());
        ByteBuffer memberBuffer = ByteBuffer.wrap(MEMBER.clone());
        Payload payload = Payload.SchemaTagged.of(new ContentId(1), "AVRO", null, payloadBuffer, memberBuffer, null);
        // independent views, shared content — position moves are local to each view
        ByteBuffer first = payload.unframedBytes();
        first.position(first.limit());
        assertThat(payload.unframedBytes().position()).isZero();
        ByteBuffer memberFirst = ((Payload.SchemaTagged) payload).memberBytes();
        memberFirst.position(memberFirst.limit());
        assertThat(((Payload.SchemaTagged) payload).memberBytes().position()).isZero();
    }

    @Test
    void asParsesTheUnframedBytesOnly() {
        Payload payload = member().inBand();
        // the prefix contains 0x00 bytes the toy codec rejects — success proves the codec never saw them
        assertThat(payload.as(codec)).isEqualTo("hello");
        assertThat(codec.reads).isEqualTo(1);
    }

    @Test
    void asOnAZeroRemainingPayloadParsesAnEmptyBuffer() {
        Payload payload = Payload.SchemaTagged.of(null, null, null,
                ByteBuffer.allocate(0), ByteBuffer.wrap(new byte[]{ 0 }), null);
        assertThat(payload.as(codec)).isEqualTo("");
        assertThat(codec.reads).isEqualTo(1);
    }

    @Test
    void carriesTheIdentityTripleAndTheFramingDescriptor() {
        SchemaTaggedFixture t = member();
        Payload inBand = t.inBand();
        assertThat(inBand.schemaId()).isEqualTo(t.id);
        assertThat(inBand.rawSchemaType()).isEqualTo("AVRO");
        assertThat(inBand.resolvedSchema()).isSameAs(t.resolvedSchema);
        assertThat(inBand.framing()).isNull(); // in-band framing re-emits through the member's bytes

        Payload outOfBand = t.outOfBand();
        assertThat(outOfBand.framing()).isSameAs(HEADER_FRAMING);

        Payload unframed = t.unframed();
        assertThat(unframed.framing()).isNull();
    }

    @Test
    void theIdentityTripleIsCarriedAsAUnit() {
        Object entryA = new Object();
        Object entryB = new Object();
        SchemaId idA = new ContentId(7);
        SchemaId idB = new ContentId(8);
        // A2: either or both of id and entry may be carried — any combination is well-formed
        Payload both = Payload.SchemaTagged.of(idA, "AVRO", entryA,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        Payload idOnly = Payload.SchemaTagged.of(idA, "AVRO", null,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        Payload entryOnly = Payload.SchemaTagged.of(null, "AVRO", entryA,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        Payload neither = Payload.SchemaTagged.of(null, null, null,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        Payload other = Payload.SchemaTagged.of(idB, "JSON", entryB,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);

        assertThat(both.schemaId()).isEqualTo(idA);
        assertThat(both.resolvedSchema()).isSameAs(entryA);
        assertThat(idOnly.schemaId()).isEqualTo(idA);
        assertThat(idOnly.resolvedSchema()).isNull();
        assertThat(entryOnly.schemaId()).isNull();
        assertThat(entryOnly.resolvedSchema()).isSameAs(entryA);
        assertThat(neither.schemaId()).isNull();
        assertThat(neither.rawSchemaType()).isNull();
        assertThat(neither.resolvedSchema()).isNull();
        // no cross-contamination between payloads — a pair never splits across instances
        assertThat(other.schemaId()).isEqualTo(idB);
        assertThat(other.rawSchemaType()).isEqualTo("JSON");
        assertThat(other.resolvedSchema()).isSameAs(entryB);
    }

    @Test
    void theResolvedSchemaReferenceIsNeverCopiedNorWrapped() {
        Object entry = new Object();
        Payload payload = Payload.SchemaTagged.of(new ContentId(3), "AVRO", entry,
                ByteBuffer.wrap(PAYLOAD), ByteBuffer.wrap(PAYLOAD), null);
        assertThat(payload.resolvedSchema()).isSameAs(entry);
    }

    @Test
    void toStringPrintsSizesOnly() {
        Payload payload = member().inBand();
        assertThat(payload).hasToString("Payload.SchemaTagged[payload=5, member=9]");
        assertThat(payload.toString()).doesNotContain("olleh").doesNotContain("AVRO");
    }
}
