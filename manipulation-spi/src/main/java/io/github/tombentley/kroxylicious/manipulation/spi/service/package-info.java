/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Plugin interfaces for named services shared by the Record Manipulation filter's plugins — objects with a
 * startup configuration, created when the filter starts and closed with it (for example a schema registry
 * client).
 *
 * <p>What a caller must know:</p>
 * <ul>
 *   <li><b>Configuration and reference.</b> A service is registered by implementation name in the filter's
 *       {@code services} configuration block and referred to by plugins through the initialization context
 *       ({@code serviceClient(Class, name)}), never by constructing it directly. Duplicate service names fail
 *       startup.</li>
 *   <li><b>Lifecycle.</b> {@code create} is called once per configured {@code services} entry, at filter
 *       startup, on the startup thread; a runtime exception fails startup instead of running misconfigured.
 *       The created service is closed by the filter at shutdown — after the configured steps (which may depend
 *       on it) have been closed, each in reverse order of creation. Services whose shutdown touches the
 *       network should tolerate {@code close()} being called once, from the filter's teardown thread.</li>
 *   <li><b>Discovery.</b> Implementations are plugins: annotated with {@code @Plugin} naming the
 *       {@code @Plugin} annotation's {@code configType} as the {@code create} config's type, and discovered
 *       through the proxy plugin framework's service loading — never through
 *       {@code META-INF/services} unless the implementation also ships a {@code ServiceLoader} file for a
 *       different consumer (for example a {@code SchemaCompiler}).</li>
 *   <li><b>Threading.</b> A service may be used concurrently by any number of plugin invocations in flight at
 *       once (different records, different partitions); implementations must be thread-safe. Acquisition of a
 *       service client through the initialization context happens at configuration time, not per record — the
 *       lookup itself is cheap and must stay cheap.</li>
 *   <li><b>Closing.</b> {@code close()} is invoked exactly once per created service, on every shutdown path.
 *       If more than one resource fails to close, the first failure is thrown with later failures suppressed;
 *       consumers that observe a service-typed {@code close()} must not rely on close ordering between
 *       named services.</li>
 * </ul>
 *
 * <p>Named services are created before the configured steps are configured, so a plugin's
 * {@code configure} may resolve its {@code serviceClient} immediately. Unspecified on purpose: the identity
 * of the thread calling {@code close()}, the order in which any two named services are closed relative to
 * each other, and any behaviour beyond what is stated here.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.spi.service;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
