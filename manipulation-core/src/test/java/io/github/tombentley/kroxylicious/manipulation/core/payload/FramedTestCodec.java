/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A toy {@link PayloadCodec} for the framing tests: like {@link ReverseStringCodec}, but re-emits the
 * framing around the bytes it writes. The framing is a five-byte in-band prefix: magic byte {@code 0x00},
 * a big-endian int32 schema id, then the payload — a miniature of the Confluent envelope. Counts its calls;
 * not thread-safe — tests only.
 */
class FramedTestCodec implements PayloadCodec<String>, FramedCodec {

    private final CodecTag tag;
    private final Framing framing;
    int reads;
    int writes;

    FramedTestCodec(long schemaId) {
        this.tag = new CodecTag(getClass(), schemaId);
        this.framing = new Framing() {
            @Override
            public String family() {
                return "confluent";
            }

            @Override
            public int prefixLength() {
                return 5;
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
                return "binary";
            }

            @Override
            public byte[] encode(Object schemaKey) {
                final int id;
                if (schemaKey instanceof Long longId) {
                    id = longId.intValue();
                }
                else if (schemaKey instanceof ContentId contentId) {
                    id = contentId.value();
                }
                else if (schemaKey instanceof GlobalId32 globalId) {
                    id = globalId.value();
                }
                else {
                    throw new io.github.tombentley.kroxylicious.manipulation.core.error.PermanentTransformException(
                            "the confluent framing encodes a registry content id (a Long, a ContentId or a "
                                    + "GlobalId32), not " + schemaKey);
                }
                ByteBuffer out = ByteBuffer.allocate(5);
                out.put((byte) 0x00);
                out.putInt(id);
                return out.array();
            }
        };
    }

    @Override
    public CodecTag tag() {
        return tag;
    }

    @Override
    public String read(ByteBuffer bytes) {
        reads++;
        byte[] b = new byte[bytes.remaining()];
        bytes.get(b);
        int len = b.length;
        byte[] payload = Arrays.copyOfRange(b, 5, len);
        for (byte x : payload) {
            if (x == 0) {
                throw new IllegalArgumentException("null byte is not a valid payload");
            }
        }
        return new StringBuilder(new String(payload, StandardCharsets.UTF_8)).reverse().toString();
    }

    @Override
    public ByteBuffer write(String tree) {
        writes++;
        String reversed = new StringBuilder(tree).reverse().toString();
        byte[] payload = reversed.getBytes(StandardCharsets.UTF_8);
        ByteBuffer out = ByteBuffer.allocate(5 + payload.length);
        out.put((byte) 0x00);
        out.putInt(((Long) tag.schemaKey()).intValue());
        out.put(payload);
        out.flip();
        return out;
    }

    @Override
    public Class<String> treeType() {
        return String.class;
    }

    @Override
    public Framing framing() {
        return framing;
    }
}
