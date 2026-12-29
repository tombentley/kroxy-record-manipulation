# AGENTS.md — agreements for working on this repository

This file records the conventions that are not negotiable when changing this repository — specifically the
per-module README requirement, in detail. Everything else defers to `CONTRIBUTING.md`.

## The module README rule

**Every module in this repository carries a `README.md`, and every future module must carry one from its first
commit.** For this rule, "module" means any of:

- each entry in `<modules>` of the parent `pom.xml` (today: `manipulation-records`, `manipulation-spi`,
  `manipulation-sdk`, `manipulation-budget`, `manipulation-filter`, `manipulation-plugins`,
  `manipulation-format-json-jackson2`, `manipulation-format-avro-generic`, `manipulation-schema-model`,
  `manipulation-framing-confluent`,
  `manipulation-avro-mask`,
  `manipulation-schema-registry`,
  `manipulation-path-core`,
  `manipulation-json-path`, `manipulation-avro-path`,
  `manipulation-validation-check`, `manipulation-json-validate`, `manipulation-avro-validate`,
  `manipulation-test-plugins`, `manipulation-it`, `docs`);
- everything under `demo/` (`demo/rig/`, the shared infrastructure, and each scenario directory —
  standalone demonstrations, not reactor modules).

Adding a module to the reactor, or adding a new top-level demo or docs directory, **without** a `README.md` is
incomplete work. Removing or moving a module requires deleting or moving its `README.md` in the same change.

## The common structure

Every module `README.md` uses exactly these sections, in this order:

1. **What this module does** — two to four sentences: the module's role, its layer, what it owns.
2. **Public API** — one of: *covered API* (name the covered packages; link `docs/spi-compatibility.adoc`),
   *internal* (state plainly: not covered by the SPI-compatibility policy, may change in any release),
   *not an API at all* (test scaffolding, demos, docs). Name the Proxy User-facing identifier where one exists
   (e.g. the plugin type name). Javadoc is the contract — say so explicitly.
3. **Requirements** — a table of the requirement IDs (`UC-*`, `FR-*`, `NFR-*`) the module owns or collaborates on,
   with as-built wording (one line each) and evidence pointers (class, test, or `docs/` anchor). Rules:
   - Keep IDs stable across edits — they are the cross-module traceability.
   - If an upstream requirement wording is wrong or imprecise, correct it **inline** and record the correction in
     a footnote in the same table. Never silently copy a known-false statement into these files.
   - Never invent IDs. If a behaviour is not covered by the requirements document, say so rather than minting one.
   - Modules with no requirements to own (`manipulation-it`, `manipulation-test-plugins`, `docs/`, demo) state that
     explicitly and instead describe what they verify or demonstrate.
4. **Threat model** — after requirements, before design. Mandatory shape:
   - Who/what is **trusted** (Proxy User, proxy runtime, and every plugin on the classpath — first- and third-party,
     anywhere on it; the Proxy User owns the classpath, and that ownership is the project's accepted top-level risk),
     and **untrusted** (Kafka clients, the schema registry, record bytes — attacker-controllable input).
     There is no semi-trusted tier.
   - Where trust boundaries are assumed to exist, and where deliberately not (no sandboxing of plugins; the
     Proxy User's configuration file is trusted; no mitigation for retention of views past their validity window).
   - A threats × mitigations table. Entries with no mitigation say "**no mitigation**" and why that was accepted.
     An empty threat table is never acceptable; "nothing to threaten" is stated as such (e.g. `manipulation-it`).
5. **Architecture and decisions** — the load-bearing decisions in this module and *why*, including dependency-
   direction rules, and deliberate limitations.
6. **Using it** — short. Point at the Javadoc as the source of truth for the client contract; do not restate it.
   Restating Javadoc here guarantees drift, and drift is how the contract lies.
7. **See also** — sibling modules by name (no relative links between module READMEs — that link graph is a
   maintenance tax), plus absolute links to `docs/*.adoc` pages.

There is no per-module Testing section. Test selection uses JUnit 5 tags — see `CONTRIBUTING.md`.

Length is a design constraint: aim for ~80–120 lines. A module whose README needs to be longer is telling you its
Javadoc or its docs page is thin — fix those instead.

## Rules for keeping them honest

- **Javadoc is the contract; the README is the map.** Where they disagree, Javadoc wins — fix the README, not the
  Javadoc.
- **Update the README in the same change** that alters the module's public surface, its threat model, its
  requirements ownership, or its dependency direction. A README that trails the code is a bug in the change.
- **Every package under `src/main/java` carries `package-info.java`** with the spotbugs nullness annotations that
  make `@NonNull` the default (CONTRIBUTING.md). If a README references client-facing semantics that are not yet
  in Javadoc, move them into the relevant `package-info.java` rather than leaving them in the README.
- **The root `README.md` stays a table, not an index**: it states that per-module READMEs exist; it does not link
  to them.
- `docs/` and `demo/` READMEs follow the same skeleton with the obvious adaptations (no public API; requirements
  section describes what they verify or demonstrate).

## Scope note

The skeleton above is part of the review surface of this file. Changing the section list, the ordering, or the
rules about Javadoc-vs-README precedence is a deliberate, standalone change to this file — not something to slip
into a feature change.
