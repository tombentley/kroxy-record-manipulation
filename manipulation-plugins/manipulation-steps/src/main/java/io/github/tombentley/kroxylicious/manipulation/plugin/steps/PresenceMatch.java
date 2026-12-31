/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.EnumSet;
import java.util.List;
import java.util.Locale;

import io.kroxylicious.proxy.plugin.PluginConfigurationException;

import io.github.tombentley.kroxylicious.manipulation.core.payload.Payload;

/**
 * The shared {@code match} axis of the presence gates ({@code FailOnNull}, {@code RemoveMemberOnNull}): which
 * presence cases the gate acts on. One axis, two outcomes — the gates are deliberately minimal and this type
 * adds nothing beyond parsing and matching.
 *
 * <p>Accepted tokens are {@code null} and {@code empty}, matched case-insensitively. {@code match} absent
 * defaults to {@code [null]}; an empty list and any other token are rejected at configuration time with a
 * message naming the gate. A Java {@code null} entry — which is what YAML binding produces for an unquoted
 * {@code null} in a sequence, i.e. the documented {@code match: [null]} spelling — is treated as the
 * {@code null} token.</p>
 */
final class PresenceMatch {

    /** The presence cases a gate can act on. The byte-carrying cases never match a gate. */
    enum MemberCase {
        /** The absent member (tombstone, keyless record, null-valued header occurrence). */
        NULL,
        /** The zero-byte member. */
        EMPTY
    }

    private final EnumSet<MemberCase> cases;

    private PresenceMatch(EnumSet<MemberCase> cases) {
        this.cases = cases;
    }

    /**
     * The default: only the absent member matches.
     * @return a match acting on {@code null} only
     */
    static PresenceMatch defaultMatch() {
        return new PresenceMatch(EnumSet.of(MemberCase.NULL));
    }

    /**
     * Parses and validates a {@code match} configuration list.
     * @param match the raw list, or null when the key was absent (never null entries are rejected;
     *              null entries are treated as the {@code null} token)
     * @param gate the gate's implementation name, for legible error messages
     * @return the parsed match set
     * @throws PluginConfigurationException on an empty list or an unknown token
     */
    static PresenceMatch parse(List<String> match, String gate) {
        if (match == null) {
            return defaultMatch();
        }
        if (match.isEmpty()) {
            throw new PluginConfigurationException(gate + ": match must name at least one of 'null', 'empty' "
                    + "(e.g. match: [null], the default, or match: [null, empty])");
        }
        EnumSet<MemberCase> cases = EnumSet.noneOf(MemberCase.class);
        for (int i = 0; i < match.size(); i++) {
            String entry = match.get(i);
            String token = entry == null ? "null" : entry.trim().toLowerCase(Locale.ROOT);
            switch (token) {
                case "null" -> cases.add(MemberCase.NULL);
                case "empty" -> cases.add(MemberCase.EMPTY);
                default -> throw new PluginConfigurationException(gate + ": match entry " + i + " '" + entry
                        + "' is not 'null' or 'empty'; the valid match values are 'null' and 'empty'");
            }
        }
        return new PresenceMatch(cases);
    }

    /**
     * Whether the given presence case is in this gate's match set.
     * @param member the member (never null)
     * @return true when the member's case is matched
     */
    boolean matches(Payload member) {
        if (member instanceof Payload.Null) {
            return cases.contains(MemberCase.NULL);
        }
        if (member instanceof Payload.Empty) {
            return cases.contains(MemberCase.EMPTY);
        }
        return false;
    }

    /**
     * The match-set tokens as a legible list, for messages and tests (e.g. {@code [null]}).
     * @return the tokens, in enum order
     */
    String describe() {
        StringBuilder out = new StringBuilder("[");
        boolean first = true;
        for (MemberCase memberCase : cases) {
            if (!first) {
                out.append(", ");
            }
            out.append(memberCase == MemberCase.NULL ? "null" : "empty");
            first = false;
        }
        return out.append(']').toString();
    }
}
