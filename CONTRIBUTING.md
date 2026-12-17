# Contributing

Thanks for your interest! This project is developed in the open. Please keep contributions
small and reviewable. How work is proposed and executed (plans, ADRs) is described in
`dev/README.md`; settled architecture decisions are in `dev/adrs/`.

## Building

You need JDK 21+ and Maven 3.8.8+:

```shell
mvn verify
```

`mvn verify` runs the unit tests plus checkstyle, SpotBugs, the license-header check and
the import-order/format checks. To fix formatting and imports automatically:

```shell
mvn formatter:format impsort:sort
```

To build or test a single module (e.g. `mvn -pl manipulation-records test`), add `-am`
(also-make) or run a full `mvn install` first. Without the reactor, Maven resolves sibling
modules' `SNAPSHOT` jars from the local repository — which can be stale or even truncated
(jars containing only `META-INF/maven` entries have been observed), failing later with
confusing "Unknown plugin instance" or class-not-found errors far from the real cause.

## Testing

Tests are selected with JUnit 5 tags (`@Tag`) — the same `@Tag` mechanism the build uses via
the `test.groups` / `test.excludedGroups` properties in the parent pom:

- `mvn verify -Dtest.groups=integration` — run only tests tagged `integration`;
- `mvn verify -Dtest.excludedGroups=integration` — run everything except them;
- with both unset (the default), everything runs.

The integration tests in `manipulation-it` are tagged `integration`. Unit tests are
untagged by default; tag slow or environment-sensitive tests rather than maintaining
module-specific run lists. There is no per-module test matrix — this section is the
mechanism.

## Conventions

- **License headers.** Every new source file needs the header from `etc/license.txt`.
  `mvn verify` fails otherwise; `mvn license:format` fixes it.
- **Vendored files.** Files copied verbatim from other projects (e.g.
  `etc/eclipse-formatter-config.xml` from Kroxylicious) keep their original copyright
  headers and are excluded from the header check. Do not strip those headers.
- **Ported code.** Code ported from Kroxylicious retains its `Copyright Kroxylicious
  Authors.` header (Apache-2.0) — do not rewrite it away.
- **Package-info and nullness.** Every package under `src/main/java` ships a
  `package-info.java` with a short package Javadoc and the spotbugs nullness annotations
  that make `@NonNull` the default: `@ReturnValuesAreNonnullByDefault`,
  `@DefaultAnnotationForParameters(NonNull.class)` and `@DefaultAnnotation(NonNull.class)`
  (same convention as Kroxylicious). Opt out explicitly with
  `edu.umd.cs.findbugs.annotations.Nullable` — never jsr305. New packages and modules
  must include one from their first commit; new package-info files for new modules belong
  in the same change that adds their first source file.
- **Javadoc is the API contract.** Public Javadoc documents only what a caller must know
  to use the API correctly — including, where useful, what a caller must NOT assume.
  Implementation detail and rationale live in regular comments or not at all; unspecified
  behaviour is unspecified on purpose, so we can change it later. Keep it minimal: every
  documented promise is one we are stuck with. package-info files carry a short package
  Javadoc (optionally a minimal worked example), not a manual — prose guides live in the
  release docs. Commit messages and planning shorthand must not leak into public Javadoc:
  docs ship as standalone reference and must make sense to a reader who has read none of
  the planning documents.
- **Terminology.** The editable parts of a record are *record members* (key, value, headers); the unqualified
  word "field" is never used for them. Payload formats use their own vocabulary: *schema field*
  (Avro/Protobuf), *property* (JSON), *batch header field* / *message field* (Kafka wire formats),
  *instance field* (Java), *config field* (filter configuration). This list is binding on docs,
  code, config keys and log messages; normalize "field" to "record member" when importing text
  that uses it for a record part.
- **Commit messages.** Use conventional-commit-style prefixes where practical
  (`feat:`, `fix:`, `refactor:`, `docs:`, `test:`, `build:`), matching Kroxylicious practice.
- **Sign-off.** Every commit must carry a `Signed-off-by:` trailer (`git commit -s`),
  certifying the [Developer Certificate of Origin](https://developercertificate.org/).
- **No `kroxylicious-runtime` / `kroxylicious-api` changes.** This project must work with
  published Kroxylicious artifacts only. If you find you need a change upstream, raise it
  with the Kroxylicious project first.
- **Fail closed.** Error handling must fail the partition/request atomically — nothing
  partial is ever emitted. New plugins and code paths inherit this rule.
