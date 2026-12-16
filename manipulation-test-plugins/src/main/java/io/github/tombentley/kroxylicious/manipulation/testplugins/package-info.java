/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Test plugins for the record manipulation filter: steps and payload-scope plugins that are deterministic,
 * scripted or recording, used by the unit and integration test suites.
 *
 * <p><strong>Not for production.</strong> These plugins exist to exercise failure, timing and recording paths
 * in tests. They are shipped in the published jar so that integration tests running against an unmodified
 * proxy classpath can resolve them — they must never be configured in a real deployment: they do not conform
 * to the fail-closed posture of the shipped built-ins (for example, some deliberately fabricate failures or
 * add latency), and their behaviour is not covered by any compatibility promise.</p>
 *
 * <p>This module is internal to the project: it may change in any release, including gratuitously, and it is
 * not covered by the SPI-compatibility policy.</p>
 */
@ReturnValuesAreNonnullByDefault
@DefaultAnnotationForParameters(NonNull.class)
@DefaultAnnotation(NonNull.class)
package io.github.tombentley.kroxylicious.manipulation.testplugins;

import edu.umd.cs.findbugs.annotations.DefaultAnnotation;
import edu.umd.cs.findbugs.annotations.DefaultAnnotationForParameters;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.ReturnValuesAreNonnullByDefault;
