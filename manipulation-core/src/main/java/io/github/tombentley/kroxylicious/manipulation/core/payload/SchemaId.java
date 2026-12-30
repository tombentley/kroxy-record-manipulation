/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

/**
 * The schema identity a payload or a codec tag carries: the link from a member's bytes to the
 * schema that produced them. Namespaced by the kind of id it is — a Confluent content id, an
 * Apicurio global id, a content hash of a configured schema file, and so on. Registries in the same
 * family mint the same id values, so an untyped primitive cannot distinguish them; this namespace can.
 * The wire framing stays wire: frames and headers carry the primitive; typed ids are minted at the
 * resolution seam, never per record.
 *
 * <p>The contract:</p>
 * <ul>
 *   <li><b>Value equality is the interface's contract.</b> Implementations must be immutable value types
 *       (records) whose value equality holds across JVMs — entries are cached, compared and logged, and
 *       cross-JVM equality matters the moment an id is serialised for a log or a test assertion.</li>
 *   <li><b>{@link #toString()} never returns null</b> and never carries control characters — it lands in
 *       logs and in failure messages. It is stable for a given id value and names the namespace and the
 *       value, e.g. {@code ContentId(7)}. It is not a parse format; do not build grammars on it.</li>
 *   <li><b>Ids namespace the kind, not the registry instance.</b> Two Confluent-family registries both mint
 *       {@code ContentId(7)}; cross-registry keying is a framing/codec concern, not this type's.</li>
 *   <li><b>Ids are typed, never raw primitives.</b> A {@code Long} cannot tell a registry content id from a
 *       Glue-class carrier; this type can. New framing families bring their own implementations.</li>
 *   <li><b>Never typed as a registry fault.</b> An id is a value, not an outcome; resolution failures are
 *       typed exceptions owned by the schema model.</li>
 * </ul>
 *
 * @see ContentId
 * @see GlobalId32
 * @see FileSchemaId
 */
public interface SchemaId {

    /**
     * Stable, printable description of the id's namespace and value — for logs and failure messages.
     * Never null; never carries control characters; a single line. Stable for a given id value; it is
     * not a parse format.
     * @return the description (never null; no control characters; single line)
     */
    @Override
    String toString();
}
