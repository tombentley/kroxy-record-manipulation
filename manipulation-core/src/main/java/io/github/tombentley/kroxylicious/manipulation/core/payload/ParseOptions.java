/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.core.payload;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * How a parse-and-check artifact is asked to work: how many problems to report, and the namespaced
 * format limits it must honour.
 *
 * <p>{@code maxProblems} bounds the number of problems the artifact retains and returns; a full list may
 * mean more exist. It is clamped to {@code 1..}{@link #MAX_PROBLEMS}: {@code 0} becomes {@code 1}, a value
 * above {@link #MAX_PROBLEMS} becomes {@link #MAX_PROBLEMS}, and a negative value is rejected with
 * {@link IllegalArgumentException}. Artifacts should hand a strict one-problem list to a fail-fast path
 * (e.g. a validator whose call accepts a failure-fast switch when the bound is {@code 1}).</p>
 *
 * <p>{@code formatLimits} carries namespaced {@code long} keys (e.g. {@code avro.maxDeclaredItems}).
 * {@code 0} disables a limit; its meaning is owned by the artifact that declares the key, not by this
 * type. Negative values are rejected with {@link IllegalArgumentException}. The map is defensive-copied and
 * unmodifiable. Which keys exist, and which of them an artifact honours, are declared by the artifact (e.g.
 * as its {@code formatLimitKeys()}); keys are matched at configure time against those declarations — an
 * unknown key is a configuration failure, never a record-time path. This type does not check
 * namespacing itself.</p>
 *
 * <p>Both parameters exist so the artifact is wiring-neutral: one shared, compiled artifact honours whatever
 * this call carries. Nothing else may reach an artifact's parse — no per-record knobs, and no configuration
 * other than through a {@code ParseOptions}.</p>
 */
public record ParseOptions(int maxProblems, Map<String, Long> formatLimits) {

    /**
     * The absolute ceiling on retained problems, for any artifact, whatever it is asked for.
     */
    public static final int MAX_PROBLEMS = 10;

    /**
     * The default: one problem, no format limits.
     */
    public static final ParseOptions DEFAULT = new ParseOptions(1, Map.of());

    /**
     * Clamps {@code maxProblems} to {@code 1..MAX_PROBLEMS} ({@code 0} becomes {@code 1}); rejects a negative
     * {@code maxProblems}; defensive-copies {@code formatLimits} into an unmodifiable map; rejects null keys
     * or values, empty keys, and negative limit values.
     * @param maxProblems how many problems to report; clamped to {@code 1..MAX_PROBLEMS} (never negative)
     * @param formatLimits the format limits to honour (never null; defensive-copied)
     * @throws IllegalArgumentException if {@code maxProblems} is negative, a key is empty, or a limit value is negative
     * @throws NullPointerException if {@code formatLimits}, a key, or a value is null
     */
    public ParseOptions {
        if (maxProblems < 0) {
            throw new IllegalArgumentException("maxProblems must not be negative: " + maxProblems);
        }
        if (maxProblems == 0) {
            maxProblems = 1;
        }
        else if (maxProblems > MAX_PROBLEMS) {
            maxProblems = MAX_PROBLEMS;
        }
        Objects.requireNonNull(formatLimits, "formatLimits must not be null");
        Map<String, Long> copy = new LinkedHashMap<>();
        for (Map.Entry<String, Long> entry : formatLimits.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey(), "formatLimits keys must not be null");
            if (key.isEmpty()) {
                throw new IllegalArgumentException("formatLimits keys must not be empty");
            }
            Long value = Objects.requireNonNull(entry.getValue(), "formatLimits values must not be null");
            if (value < 0) {
                throw new IllegalArgumentException(
                        "formatLimits values must not be negative (0 disables): " + key + "=" + value);
            }
            copy.put(key, value);
        }
        formatLimits = Collections.unmodifiableMap(copy);
    }
}
