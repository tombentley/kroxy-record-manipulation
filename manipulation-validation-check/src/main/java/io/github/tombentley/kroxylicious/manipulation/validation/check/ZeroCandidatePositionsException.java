/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.validation.check;

/**
 * A validation entry's selector can never match any position under the schema in play. Configuration failure,
 * reported at artifact-build time (and, with a pinned schema, at startup) — the artifact is poisoned: the
 * first record fails permanently naming the entry and the schema id, and so does every later record under
 * the same artifact.
 *
 * <p>A zero-candidate path is a typo'd configuration, never a legitimate absence: multiplicity rules
 * ({@code minMatches}/{@code maxMatches}) govern zero matches <em>in a record</em>; this exception governs a
 * path that has no candidate positions <em>in the schema at all</em>, whatever the multiplicity — including
 * {@code minMatches: 0}.</p>
 */
public final class ZeroCandidatePositionsException extends IllegalArgumentException {

    private final String path;
    private final String code;

    /**
     * Creates the exception.
     * @param path the entry's selector text (never null)
     * @param code the entry's code (never null)
     */
    public ZeroCandidatePositionsException(String path, String code) {
        super("validation entry '" + path + "' (code '" + code + "') can never match a position in the schema");
        this.path = path;
        this.code = code;
    }

    /**
     * The selector text of the poisoned entry.
     * @return the configured path (never null)
     */
    public String path() {
        return path;
    }

    /**
     * The poisoned entry's code.
     * @return the entry's code (never null)
     */
    public String code() {
        return code;
    }
}
