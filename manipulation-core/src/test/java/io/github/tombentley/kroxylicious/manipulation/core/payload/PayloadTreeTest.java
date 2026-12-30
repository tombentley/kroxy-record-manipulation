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
 * Tests for the {@link Payload.Tree} case: the parsed, codec-tagged payload — memoized encode, retained
 * original member bytes, and the carried identity triple.
 */
class PayloadTreeTest {

    private static final byte[] MEMBER = framed("olleh");
    private static final SchemaId ID = new ContentId(42);
    private static final Object ENTRY = new Object();

    private final FramedTestCodec codec = new FramedTestCodec(42L);
    private final ReverseStringCodec bareCodec = ReverseStringCodec.jsonLike();
    private final PayloadContext context = PayloadContext.simple();

    private static byte[] framed(String payload) {
        byte[] p = payload.getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = ByteBuffer.allocate(5 + p.length);
        out.put((byte) 0x00);
        out.putInt(42);
        out.put(p);
        return out.array();
    }

    private static byte[] raw(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void rejectsANullCodecAndNullTree() {
        assertThatThrownBy(() -> Payload.Tree.of(null, "tree")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Payload.Tree.of(codec, null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void ofEncodesLazilyAndOnlyOnce() {
        Payload payload = Payload.Tree.of(codec, "hello");
        assertThat(codec.writes).isZero();
        ByteBuffer first = payload.bytes();
        assertThat(codec.writes).isEqualTo(1);
        ByteBuffer second = payload.bytes();
        assertThat(codec.writes).isEqualTo(1);
        assertThat(first).isNotSameAs(second);
        assertThat(Copying.copy(second)).isEqualTo(Copying.copy(first));
    }

    @Test
    void aRetainedOriginalIsServedVerbatimAndNeverReencoded() {
        ByteBuffer original = ByteBuffer.wrap(MEMBER);
        Payload payload = Payload.Tree.of(codec, "hello", original, ID, "AVRO", ENTRY);
        ByteBuffer bytes = payload.bytes();
        assertThat(codec.writes).isZero();
        assertThat(Copying.copy(bytes)).isEqualTo(MEMBER);
        assertThat(Copying.copy(payload.bytes())).isEqualTo(MEMBER);
        assertThat(codec.writes).isZero(); // unedited member: the framing never pays an encode
    }

    @Test
    void unframedBytesSlicesTheInBandPrefixBeforeAndAfterAnEdit() {
        // pre-edit: slice off the retained original
        Payload retained = Payload.Tree.of(codec, "hello", ByteBuffer.wrap(MEMBER), ID, "AVRO", ENTRY);
        assertThat(Copying.copy(retained.unframedBytes())).isEqualTo(raw("olleh"));
        // post-edit: re-encode through the shell, slice its prefix off again
        Payload edited = Payload.Tree.of(codec, "hello", null, ID, "AVRO", ENTRY);
        assertThat(Copying.copy(edited.unframedBytes())).isEqualTo(raw("olleh"));
        assertThat(codec.writes).isEqualTo(1);
    }

    @Test
    void framingIsDerivedFromTheCarriedFramedCodec() {
        Payload payload = Payload.Tree.of(codec, "hello");
        assertThat(payload.framing()).isSameAs(codec.framing());
        assertThat(payload.framing().prefixLength()).isEqualTo(5);
        Payload bare = Payload.Tree.of(bareCodec, "hello");
        assertThat(bare.framing()).isNull();
    }

    @Test
    void carriesTheIdentityTriple() {
        Payload payload = Payload.Tree.of(codec, "hello", ByteBuffer.wrap(MEMBER), ID, "AVRO", ENTRY);
        assertThat(payload.schemaId()).isEqualTo(ID);
        assertThat(payload.rawSchemaType()).isEqualTo("AVRO");
        assertThat(payload.resolvedSchema()).isSameAs(ENTRY);
    }

    @Test
    void theIdentityTripleMayBeAbsentOrPartiallyCarried() {
        Payload none = Payload.Tree.of(codec, "hello");
        assertThat(none.schemaId()).isNull();
        assertThat(none.rawSchemaType()).isNull();
        assertThat(none.resolvedSchema()).isNull();
        Payload idOnly = Payload.Tree.of(codec, "hello", null, ID, null, null);
        assertThat(idOnly.schemaId()).isEqualTo(ID);
        assertThat(idOnly.resolvedSchema()).isNull();
        Payload entryOnly = Payload.Tree.of(codec, "hello", null, null, "AVRO", ENTRY);
        assertThat(entryOnly.schemaId()).isNull();
        assertThat(entryOnly.rawSchemaType()).isEqualTo("AVRO");
        assertThat(entryOnly.resolvedSchema()).isSameAs(ENTRY);
    }

    @Test
    void theIdentityTripleNeverSplitsAcrossPayloads() {
        Object entryB = new Object();
        Payload a = Payload.Tree.of(codec, "a", null, ID, "AVRO", ENTRY);
        Payload b = Payload.Tree.of(codec, "b", null, new ContentId(8), "JSON", entryB);
        assertThat(a.schemaId()).isEqualTo(ID);
        assertThat(a.resolvedSchema()).isSameAs(ENTRY);
        assertThat(b.schemaId()).isEqualTo(new ContentId(8));
        assertThat(b.rawSchemaType()).isEqualTo("JSON");
        assertThat(b.resolvedSchema()).isSameAs(entryB);
    }

    @Test
    void tagCompatibleReadReusesTheTreeAndLeavesTheIdentityAlone() {
        Payload payload = Payload.Tree.of(bareCodec, "hello", null, ID, "AVRO", ENTRY);
        String tree = context.read(payload, bareCodec);
        assertThat(tree).isSameAs("hello");
        assertThat(bareCodec.reads).isZero();
        assertThat(bareCodec.writes).isZero();
        assertThat(payload.schemaId()).isEqualTo(ID);
    }

    @Test
    void incompatibleReadFallsBackThroughUnframedBytesForBareCodecs() {
        // a bare codec (not framing-aware) is handed the unframed payload — not the framing prefix
        ReverseStringCodec other = new ReverseStringCodec("other-schema");
        Payload payload = Payload.Tree.of(codec, "hello", ByteBuffer.wrap(MEMBER), ID, "AVRO", ENTRY);
        assertThat(payload.as(other)).isEqualTo("hello");
        assertThat(other.reads).isEqualTo(1);
    }

    @Test
    void incompatibleReadFallsBackThroughBytesForFramingAwareCodecs() {
        FramedTestCodec other = new FramedTestCodec(43L);
        Payload payload = Payload.Tree.of(codec, "hello", ByteBuffer.wrap(MEMBER), ID, "AVRO", ENTRY);
        assertThat(payload.as(other)).isEqualTo("hello");
        assertThat(other.reads).isEqualTo(1);
    }

    @Test
    void theRetainedOriginalSurvivesByteIndependentViews() {
        Payload payload = Payload.Tree.of(codec, "hello", ByteBuffer.wrap(MEMBER), ID, "AVRO", ENTRY);
        ByteBuffer first = payload.bytes();
        first.position(first.limit());
        assertThat(payload.bytes().remaining()).isEqualTo(MEMBER.length);
    }

    @Test
    void codecReturningNullFromWriteFailsWithALegibleError() {
        ReverseStringCodec broken = new BrokenCodec();
        Payload payload = Payload.Tree.of(broken, "hello");
        assertThatThrownBy(payload::bytes).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("BrokenCodec");
    }

    /** A named subclass so the failure message can name the codec class legibly. Tests only. */
    private static final class BrokenCodec extends ReverseStringCodec {
        private BrokenCodec() {
            super(null);
        }

        @Override
        public ByteBuffer write(String tree) {
            return null;
        }
    }

    @Test
    void rejectsABlankRawSchemaType() {
        assertThatThrownBy(() -> Payload.Tree.of(codec, "hello", null, ID, " ", ENTRY))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void toStringPrintsTheCodecOnly() {
        Payload payload = Payload.Tree.of(codec, "hello", null, ID, "AVRO", ENTRY);
        assertThat(payload).hasToString("Payload.Tree[codec=FramedTestCodec]");
        assertThat(payload.toString()).doesNotContain("AVRO").doesNotContain("ContentId");
    }
}
