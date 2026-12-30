/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

import java.util.Objects;

/**
 * The <em>tree ecosystem</em> an artifact speaks — the kind of parsed tree a schema compiler produces, and
 * the kind of tree a {@code PayloadParser} built from it consumes. Avro and Protobuf have no usable common
 * top type; Jackson 2 and Jackson 3 trees differ; a tree type names the ecosystem, not the implementation.
 *
 * <p>The contract:</p>
 * <ul>
 *   <li><b>Value equality is the contract.</b> Implementations must be value-semantic (records) or
 *       singletons, with equality that holds across JVMs — entries keyed by tree type travel in caches and
 *       failure messages.</li>
 *   <li><b>{@link #name()} is a stable, lower-case, hyphenated token</b> (e.g. {@code avro-generic}) —
 *       never null, never empty, never carrying a class name. Tokens never reference tree classes: a
 *       {@code name()} must be printable, greppable and stable across processes and releases, and must not
 *       leak implementation details. Token names are unique across loaded compilers; {@link SchemaCompilers}
 *       fails configuration when two loaded compilers report the same token.</li>
 *   <li><b>Open, not sealed.</b> Third parties implement {@code TreeType} for their own ecosystem; the
 *       built-ins below are the vocabularies this project ships. Parametric built-ins
 *       ({@link AvroSpecific}, {@link ProtobufCompiled}) are <em>not config-selectable</em> — they exist so
 *       a wired compiler can name its exact tree; every instance of one shares the token, so two compilers
 *       reporting the same parametric token from different classes fail configuration (see
 *       {@link SchemaCompilers}).</li>
 * </ul>
 */
public interface TreeType {

    /**
     * The token identifying this tree ecosystem — stable, lower-case, hyphenated; never null; never
     * references a tree class.
     * @return the token (never null)
     */
    String name();

    /**
     * Jackson 2 tree ecosystem — artifacts are {@code com.fasterxml.jackson.databind.JsonNode}.
     */
    final class Jackson2 implements TreeType {

        /** The singleton. */
        public static final Jackson2 INSTANCE = new Jackson2();

        private Jackson2() {
        }

        @Override
        public String name() {
            return "jackson2";
        }
    }

    /**
     * Jackson 3 tree ecosystem — artifacts are {@code tools.jackson.databind.JsonNode} (token reserved for
     * the Jackson 3 line; no shipped compiler reports it yet).
     */
    final class Jackson3 implements TreeType {

        /** The singleton. */
        public static final Jackson3 INSTANCE = new Jackson3();

        private Jackson3() {
        }

        @Override
        public String name() {
            return "jackson3";
        }
    }

    /**
     * Avro generic tree ecosystem — artifacts are {@code org.apache.avro.generic.GenericRecord} datum
     * trees / resolved {@code Schema}s.
     */
    final class AvroGeneric implements TreeType {

        /** The singleton. */
        public static final AvroGeneric INSTANCE = new AvroGeneric();

        private AvroGeneric() {
        }

        @Override
        public String name() {
            return "avro-generic";
        }
    }

    /**
     * Avro specific tree ecosystem — the token is shared by every {@code AvroSpecific} wiring; the tree
     * type is parametric over the generated class so a wired compiler can name exactly which tree it
     * produces. Not config-selectable; every instance reports the token {@code avro-specific}.
     * @param specificClass the generated specific-record class (never null)
     */
    record AvroSpecific(Class<?> specificClass) implements TreeType {

        public AvroSpecific {
            Objects.requireNonNull(specificClass, "specificClass must not be null");
        }

        @Override
        public String name() {
            return "avro-specific";
        }
    }

    /**
     * Protobuf dynamic tree ecosystem — artifacts built against the dynamic message factory (no generated
     * code on the classpath).
     */
    final class ProtobufDynamic implements TreeType {

        /** The singleton. */
        public static final ProtobufDynamic INSTANCE = new ProtobufDynamic();

        private ProtobufDynamic() {
        }

        @Override
        public String name() {
            return "protobuf-dynamic";
        }
    }

    /**
     * Protobuf compiled tree ecosystem — the token is shared by every {@code ProtobufCompiled} wiring; the
     * tree type is parametric over the generated message class so a wired compiler can name exactly which
     * tree it produces. Not config-selectable; every instance reports the token
     * {@code protobuf-compiled}.
     * @param messageClass the generated message class (never null)
     */
    record ProtobufCompiled(Class<?> messageClass) implements TreeType {

        public ProtobufCompiled {
            Objects.requireNonNull(messageClass, "messageClass must not be null");
        }

        @Override
        public String name() {
            return "protobuf-compiled";
        }
    }
}
