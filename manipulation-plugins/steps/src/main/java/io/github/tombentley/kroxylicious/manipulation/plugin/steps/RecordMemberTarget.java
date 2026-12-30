/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.plugin.steps;

import java.util.Locale;
import java.util.Objects;
import java.util.regex.Pattern;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import edu.umd.cs.findbugs.annotations.Nullable;

/**
 * A record member target: which record member a plugin acts on — the key, the value, or every header
 * with an exact, configured name.
 *
 * <p>Spelled in configuration as one of:</p>
 * <ul>
 *   <li>{@code recordKey} — the record's key;</li>
 *   <li>{@code recordValue} — the record's value;</li>
 *   <li>{@code headersWithKey(<name>)} — every header with the exact name {@code <name>},
 *       case-sensitive, including null-valued occurrences. {@code <name>} is everything between the
 *       parentheses, trimmed; it must be non-empty and must not contain parentheses.</li>
 * </ul>
 *
 * <p>Keywords are case-insensitive ({@code RecordValue} and {@code recordkey} are accepted). Whitespace around the keyword
 * and around the argument is ignored. The grammar is two-level: a generic envelope
 * ({@code IDENT} or {@code IDENT(args?)}) parsed once, plus a per-function argument rule —
 * {@code recordKey} and {@code recordValue} take no argument; {@code headersWithKey} takes exactly
 * one. Adding a function means adding a rule, never changing the envelope.</p>
 *
 * <p>Instances are immutable value objects; equality is by kind and header name. The canonical
 * configuration spelling round-trips through Jackson ({@link #parse(String)} and {@link #toString()}).</p>
 */
public final class RecordMemberTarget {

    private static final Pattern IDENT = Pattern.compile("[A-Za-z][A-Za-z0-9]*");

    /**
     * Which member a target names.
     */
    public enum Kind {

        /** The record's key. */
        KEY,
        /** The record's value. */
        VALUE,
        /** Every header with the configured exact name. */
        HEADERS_WITH_KEY
    }

    private static final RecordMemberTarget KEY = new RecordMemberTarget(Kind.KEY, null);
    private static final RecordMemberTarget VALUE = new RecordMemberTarget(Kind.VALUE, null);

    /** The canonical spelling of the {@code recordKey} target. */
    public static final String RECORD_KEY = "recordKey";
    /** The canonical spelling of the {@code recordValue} target. */
    public static final String RECORD_VALUE = "recordValue";
    /** The canonical name of the header function. */
    public static final String HEADERS_WITH_KEY = "headersWithKey";

    private final Kind kind;
    @Nullable
    private final String headerName;

    private RecordMemberTarget(Kind kind, @Nullable String headerName) {
        this.kind = kind;
        this.headerName = headerName;
    }

    /**
     * Parses a member-target spelling. The envelope is {@code IDENT} or {@code IDENT(args?)}; the argument
     * rules and the valid forms are listed on the class. Matching is case-insensitive on the keyword; the
     * argument (a header name) is exact and case-sensitive.
     * @param value the configuration spelling (never null)
     * @return the parsed target
     * @throws NullPointerException if {@code value} is null
     * @throws IllegalArgumentException if {@code value} is not a valid target spelling
     */
    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    public static RecordMemberTarget parse(String value) {
        Objects.requireNonNull(value, "member target must not be null");
        String trimmed = value.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("member target must not be blank; expected one of 'recordKey', 'recordValue' or 'headersWithKey(<name>)'");
        }
        String name;
        @Nullable
        String args;
        int open = trimmed.indexOf('(');
        if (open < 0) {
            if (trimmed.indexOf(')') >= 0) {
                throw new IllegalArgumentException(
                        "member target '" + value + "' has an unmatched ')'; expected one of 'recordKey', 'recordValue' or 'headersWithKey(<name>)'");
            }
            name = trimmed;
            args = null;
        }
        else {
            if (!trimmed.endsWith(")") || trimmed.indexOf(')') != trimmed.length() - 1) {
                throw new IllegalArgumentException("member target '" + value + "' has mismatched parentheses; expected 'headersWithKey(<name>)'");
            }
            name = trimmed.substring(0, open).trim();
            args = trimmed.substring(open + 1, trimmed.length() - 1);
            if (args.indexOf('(') >= 0 || args.indexOf(')') >= 0) {
                throw new IllegalArgumentException("member target '" + value + "' has parentheses inside the argument; the header name must not contain parentheses");
            }
        }
        if (!IDENT.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "member target '" + value + "' is not a valid function name; expected one of 'recordKey', 'recordValue' or 'headersWithKey(<name>)'");
        }
        return switch (name.toLowerCase(Locale.ROOT)) {
            case "recordkey" -> {
                requireNoArguments(value, name, args, RECORD_KEY);
                yield KEY;
            }
            case "recordvalue" -> {
                requireNoArguments(value, name, args, RECORD_VALUE);
                yield VALUE;
            }
            case "headerswithkey" -> {
                if (args == null) {
                    throw new IllegalArgumentException("member target '" + value + "' requires exactly one argument; expected 'headersWithKey(<name>)'");
                }
                String headerName = args.trim();
                if (headerName.isEmpty()) {
                    throw new IllegalArgumentException("member target '" + value + "' has an empty header name; expected 'headersWithKey(<name>)'");
                }
                yield new RecordMemberTarget(Kind.HEADERS_WITH_KEY, headerName);
            }
            default -> throw new IllegalArgumentException(
                    "Unknown member target '" + value + "'; expected one of 'recordKey', 'recordValue' or 'headersWithKey(<name>)'");
        };
    }

    private static void requireNoArguments(String value, String name, @Nullable String args, String canonical) {
        if (args != null) {
            throw new IllegalArgumentException("member target '" + value + "': '" + canonical + "' takes no argument");
        }
    }

    /**
     * The configuration spelling of this target (the inverse of {@link #parse(String)}).
     * @return the spelling
     */
    @JsonValue
    public String toConfig() {
        return switch (kind) {
            case KEY -> RECORD_KEY;
            case VALUE -> RECORD_VALUE;
            case HEADERS_WITH_KEY -> HEADERS_WITH_KEY + "(" + headerName + ")";
        };
    }

    /**
     * {@return which member this target names}
     */
    public Kind kind() {
        return kind;
    }

    /**
     * The header name this target names, when {@link #kind()} is {@link Kind#HEADERS_WITH_KEY}; otherwise null.
     * @return the header name, or null
     */
    @Nullable
    public String headerName() {
        return headerName;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RecordMemberTarget target)) {
            return false;
        }
        return kind == target.kind && Objects.equals(headerName, target.headerName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, headerName);
    }

    @Override
    public String toString() {
        return toConfig();
    }
}
