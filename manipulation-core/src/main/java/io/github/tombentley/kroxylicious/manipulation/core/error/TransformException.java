/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.error;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A failure raised by a step while processing a record. Unchecked.
 *
 * <p>Which kind of failure it is travels with the type and tells the calling flow whether the failure is
 * permanent or potentially transient; it does not dictate what the flow does about it.</p>
 *
 * <p>The hierarchy is sealed: the permitted set ({@link PermanentTransformException} and
 * {@link TemporaryTransformException}) is fixed for the SPI major. Nothing else may extend this class;
 * subclass a case instead — subclassing a case is additive, and is how plugins add structure of their own
 * (e.g. a {@code RegistryUnavailableException} for a failing registry).</p>
 */
public abstract sealed class TransformException extends RuntimeException
        permits PermanentTransformException, TemporaryTransformException {

    TransformException(String message, @Nullable Throwable cause) {
        super(message, cause);
    }
}
