/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.tombentley.kroxylicious.manipulation.schema.model.SchemaEntry;
import io.github.tombentley.kroxylicious.manipulation.schema.model.TreeType;
import io.github.tombentley.kroxylicious.manipulation.schema.model.exception.RegistryContentException;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.CodecTag;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ContentId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ParseOptions;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Payload;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadCodec;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.PayloadValidatingParser;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.Result;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.SchemaId;
import io.github.tombentley.kroxylicious.manipulation.spi.payload.ValidationProblem;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * Fixtures for the validation step's tests: a fixture codec for building {@link Payload.Tree} payloads, a
 * fixture tree type with any token, a configurable fixture parser implementing the tree-typed check, and
 * entry/member builders. No registry, no network, no format modules — the carried entry is the whole input.
 */
final class TestSupport {

    private TestSupport() {
    }

    /** A fixture tree type with any token, so same-token flavor ambiguity can be constructed directly. */
    record NamedTreeType(String name) implements TreeType {}

    /** A fixture codec: never decodes, encodes to nothing. The step never touches it. */
    static final class FixtureCodec implements PayloadCodec<Object> {

        private final CodecTag tag = new CodecTag(FixtureCodec.class, null);

        @Override
        public CodecTag tag() {
            return tag;
        }

        @Override
        public Object read(ByteBuffer bytes) {
            throw new IllegalStateException("the fixture codec never decodes");
        }

        @Override
        public ByteBuffer write(Object tree) {
            return ByteBuffer.allocate(0).asReadOnlyBuffer();
        }

        @Override
        public Class<Object> treeType() {
            return Object.class;
        }
    }

    /** What the fixture parser does with a validate call, beyond the happy path. */
    enum Misbehaviour {
        /** Conforms when the tree is not the {@link #FAILING_TREE failing tree}. */
        NONE,
        /** Dies with a {@link RuntimeException}, as a broken artifact might. */
        THROWS_RUNTIME,
        /** Dies with a {@link StackOverflowError}, as a hostile tree might drive it. */
        THROWS_STACK_OVERFLOW,
        /** Returns the outcome a parser never produces. */
        RETURNS_CLEAR,
    }

    /** The tree the fixture parser fails conformance on; anything else conforms. */
    static final String FAILING_TREE = "the-failing-tree";

    /**
     * A fixture validating parser: {@code validate} returns {@link Result.Problems} with one {@code fixture}
     * problem for {@link #FAILING_TREE} and {@link Result.Value} otherwise (or misbehaves as configured).
     * Counts validate calls.
     */
    static final class FixtureValidatingParser implements PayloadValidatingParser<Object> {

        private final Misbehaviour misbehaviour;
        private final AtomicInteger validateCalls = new AtomicInteger();

        FixtureValidatingParser() {
            this(Misbehaviour.NONE);
        }

        FixtureValidatingParser(Misbehaviour misbehaviour) {
            this.misbehaviour = misbehaviour;
        }

        int validateCalls() {
            return validateCalls.get();
        }

        @Override
        public Result<Object> parse(ByteBuffer buffer, ParseOptions options) {
            throw new UnsupportedOperationException("the fixture parser never parses on this path");
        }

        @Override
        public Result<Object> validate(Object tree, ParseOptions options) {
            validateCalls.incrementAndGet();
            return switch (misbehaviour) {
                case THROWS_RUNTIME -> throw new IllegalStateException("synthetic artifact failure");
                case THROWS_STACK_OVERFLOW -> throw new StackOverflowError("synthetic stack overflow");
                case RETURNS_CLEAR -> Result.clear();
                case NONE -> FAILING_TREE.equals(tree)
                        ? Result.problems(List.of(new ValidationProblem("fixture", "/", "violates 'fixture'")))
                        : Result.value(tree);
            };
        }
    }

    /** A fixture parser that implements {@link PayloadParser} only — no tree-typed check. */
    static final class FixtureParseOnlyParser implements PayloadParser<Object> {

        @Override
        public Result<Object> parse(ByteBuffer buffer, ParseOptions options) {
            throw new UnsupportedOperationException("the fixture parser never parses on this path");
        }
    }

    static SchemaId id(int value) {
        return new ContentId(value);
    }

    /** An entry carrying the given flavors (as compiled artifacts, or recorded failures). */
    static SchemaEntry entry(SchemaId id, String rawType,
                             Map<TreeType, ?> artifacts,
                             Map<TreeType, RegistryContentException> failures) {
        return SchemaEntry.of(id, rawType, artifacts, failures);
    }

    /** A single-flavor AVRO entry whose artifact is the given parser. */
    static SchemaEntry avroEntry(SchemaId id, PayloadParser<?> artifact) {
        return entry(id, "AVRO", Map.of(TreeType.AvroGeneric.INSTANCE, artifact), Map.of());
    }

    /** A tree member carrying the entry as its resolved schema (the built-ins' shape). */
    static Payload.Tree treeMember(Object tree, SchemaEntry entry) {
        return Payload.Tree.of(new FixtureCodec(), tree, null,
                entry.schemaId(), entry.rawSchemaType(), entry);
    }

    /** A tree member with no resolved schema (id-only — not a state the built-ins produce). */
    static Payload.Tree idOnlyTreeMember(Object tree, @Nullable SchemaId id) {
        return Payload.Tree.of(new FixtureCodec(), tree, null, id, "AVRO", null);
    }

    /** A tree member whose raw type disagrees with its entry's. */
    static Payload.Tree incoherentRawTypeMember(Object tree, SchemaEntry entry) {
        return Payload.Tree.of(new FixtureCodec(), tree, null,
                entry.schemaId(), "JSON", entry);
    }

    /** A tree member whose identity disagrees with its entry's. */
    static Payload.Tree incoherentIdMember(Object tree, SchemaEntry entry) {
        return Payload.Tree.of(new FixtureCodec(), tree, null,
                new ContentId(99), entry.rawSchemaType(), entry);
    }

    /** A bytes member (unresolved). */
    static Payload bytesMember() {
        return Payload.ofBytes(ByteBuffer.wrap("plain string".getBytes(StandardCharsets.UTF_8)));
    }

    /** A pre-parse member (resolved, not read). */
    static Payload schemaTaggedMember(SchemaEntry entry) {
        return Payload.SchemaTagged.of(entry.schemaId(), entry.rawSchemaType(), entry,
                ByteBuffer.wrap("bytes".getBytes(StandardCharsets.UTF_8)),
                ByteBuffer.wrap("bytes".getBytes(StandardCharsets.UTF_8)), null);
    }
}
