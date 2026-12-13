/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.schemaregistry;

/**
 * The registry could not be reached or returned something unusable — a network failure, a non-success
 * status, an unreadable response, or a schema the registry holds that cannot be parsed or compiled.
 * The record itself is not at fault; retrying later may succeed.
 */
final class RegistryUnavailableException extends RuntimeException {

    RegistryUnavailableException(String message) {
        super(message);
    }

    RegistryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
