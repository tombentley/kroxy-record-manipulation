/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

import io.github.tombentley.kroxylicious.manipulation.path.core.PathProgram;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * One configured domain-validation entry: a selector, a check, the static message a failure reports, the
 * machine token logs and {@code recordErrors} carry, and the match multiplicity the entry demands.
 *
 * <p>The selector is held as a compiled {@link PathProgram} — grammar errors are startup configuration
 * failures, never record-time failures. Construction is the only validation of the multiplicity:
 * {@code minMatches} is required (no default); {@code maxMatches} is optional ({@code null} = unbounded);
 * both are non-negative and {@code maxMatches} may not be less than {@code minMatches}.
 * {@code maxMatches: 0} is legal and asserts absence.</p>
 *
 * <p>{@code check} is the check source in the engine's language (CEL in this release), capped at
 * {@value #MAX_CHECK_SOURCE_BYTES} bytes of UTF-8 — the expression budget that, together with RE2-backed
 * regex and structural termination, bounds per-position work. {@code message} is the static operator-facing
 * failure text, verbatim in every problem the entry produces — it never contains payload content and the
 * engine cannot influence it. {@code code} is a machine token for logs and {@code recordErrors}, never a
 * metrics label; it defaults to {@value #DEFAULT_CODE}.</p>
 */
public record ValidationEntry(PathProgram program,
                              String check,
                              String message,
                              String code,
                              long minMatches,
                              @Nullable Long maxMatches) {

    /**
     * The code an entry carries when none is configured.
     */
    public static final String DEFAULT_CODE = "domain-validation";

    /**
     * The maximum size of the check source, in UTF-8 bytes.
     */
    public static final int MAX_CHECK_SOURCE_BYTES = 4096;

    /**
     * The maximum length of {@code code}, in UTF-16 units (mirrors the sink bound).
     */
    public static final int MAX_CODE_LENGTH = 64;

    /**
     * Validates the entry.
     * @param program the compiled selector (never null)
     * @param check the check source (never null, not blank, at most {@value #MAX_CHECK_SOURCE_BYTES} UTF-8 bytes)
     * @param message the static failure message (never null, not blank)
     * @param code the machine token; {@code null} selects {@value #DEFAULT_CODE} (not blank, at most
     *             {@value #MAX_CODE_LENGTH} UTF-16 units)
     * @param minMatches the required minimum match count ({@code >= 0})
     * @param maxMatches the optional maximum match count ({@code null} = unbounded; otherwise {@code >= minMatches})
     * @throws NullPointerException if {@code program}, {@code check} or {@code message} is null
     * @throws IllegalArgumentException if a bound is violated or a string is blank
     */
    public ValidationEntry {
        Objects.requireNonNull(program, "program must not be null");
        Objects.requireNonNull(check, "check must not be null");
        Objects.requireNonNull(message, "message must not be null");
        if (check.isBlank()) {
            throw new IllegalArgumentException("check must not be blank");
        }
        if (message.isBlank()) {
            throw new IllegalArgumentException("message must not be blank");
        }
        byte[] checkBytes = check.getBytes(StandardCharsets.UTF_8);
        if (checkBytes.length > MAX_CHECK_SOURCE_BYTES) {
            throw new IllegalArgumentException(
                    "check exceeds the " + MAX_CHECK_SOURCE_BYTES + "-byte source cap: " + checkBytes.length + " bytes");
        }
        code = code == null ? DEFAULT_CODE : code;
        if (code.isBlank()) {
            throw new IllegalArgumentException("code must not be blank");
        }
        if (code.length() > MAX_CODE_LENGTH) {
            throw new IllegalArgumentException("code exceeds " + MAX_CODE_LENGTH + " UTF-16 units: " + code.length());
        }
        if (minMatches < 0) {
            throw new IllegalArgumentException("minMatches must not be negative: " + minMatches);
        }
        if (maxMatches != null && maxMatches < minMatches) {
            throw new IllegalArgumentException(
                    "maxMatches (" + maxMatches + ") must not be less than minMatches (" + minMatches + ")");
        }
    }

    /**
     * The selector text this entry was compiled from — for error messages and diagnostics; never used to
     * evaluate anything.
     * @return the configured path text (never null)
     */
    public String path() {
        return program.source();
    }

    /**
     * Whether the entry's cardinality requirement is violated by {@code matchCount} matches.
     * @param matchCount the number of positions this entry selected in the member under check ({@code >= 0})
     * @return true when the count is below {@code minMatches} or above {@code maxMatches}
     */
    public boolean cardinalityFailed(long matchCount) {
        return matchCount < minMatches || (maxMatches != null && matchCount > maxMatches);
    }

    /**
     * Whether the check itself is due for this entry under {@code matchCount} matches — false exactly when
     * the minimum-cardinality rule fired (there is nothing to check, and no double report).
     * @param matchCount the number of positions this entry selected in the member under check ({@code >= 0})
     * @return true when {@code matchCount >= minMatches}
     */
    public boolean checkDue(long matchCount) {
        return matchCount >= minMatches;
    }
}
