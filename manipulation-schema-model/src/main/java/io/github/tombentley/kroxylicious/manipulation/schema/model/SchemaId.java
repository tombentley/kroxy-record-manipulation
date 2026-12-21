/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schema.model;

/**
 * A registry-assigned schema id, namespaced by the kind of id it is — a Confluent content id, an Apicurio
 * global id, and so on. Registries in the same family mint the same id values, so an untyped {@code int}
 * cannot distinguish them; this namespace can. The wire framing stays wire: frames carry the primitive;
 * typed ids are minted at the registry fetch seam, never per record.
 *
 * <p>The contract:</p>
 * <ul>
 *   <li><b>Value equality is the interface's contract.</b> Implementations must be immutable value types
 *       (records) whose value equality holds across JVMs — entries are cached, compared and logged, and
 *       cross-JVM equality matters the moment an id is serialised for a log or a test assertion.</li>
 *   <li><b>{@link #describe()} never returns null</b> and never carries control characters — it lands in
 *       logs and in failure messages. It is stable for a given id value and names the namespace and the
 *       value, e.g. {@code ContentId(7)}. It is not a parse format; do not build grammars on it.</li>
 *   <li><b>Ids namespace the kind, not the registry instance.</b> Two Confluent-family registries both mint
 *       {@code ContentId(7)}; cross-registry keying is a framing/codec concern, not this type's.</li>
 *   <li><b>Never typed as a registry fault.</b> An id is a value, not an outcome; resolution failures are
 *       the exception types in {@code schema.model.exception}.</li>
 * </ul>
 */
public interface SchemaId {

    /**
     * Stable, printable description of the id's namespace and value — for logs and failure messages.
     * @return the description (never null; no control characters; single line)
     */
    String describe();
}
