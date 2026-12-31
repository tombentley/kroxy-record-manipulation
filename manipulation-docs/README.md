# docs

The three reference documents for the project, as AsciiDoc. Everything else that describes behaviour should either
live here, or in the module's Javadoc — never in a third place that can drift.

## What this module does

Holds the Proxy User and plugin developer reference, plus the policy document that governs the published API.
These are the documents a reader who has seen none of the planning materials uses. This directory is also a reactor
module (`manipulation-docs`): the AsciiDoctor Maven plugin renders the pages to HTML on every build, so broken
includes, cross-references and admonitions fail the build. Pages under `_`-prefixed directories are internal and
are not rendered as entry documents.

## Public API

**None — these are documents.** Their contractual role is different per page (see below). The pages carry stable
anchors (`[#anchor-id]`) that are link targets from other documentation pages, module READMEs and code comments —
treat anchor renames as breaking changes and never move an existing anchor without leaving a redirect note. Javadoc
never links to these files; both are relocatable collections of documents, and a path embedded in a published
artifact rots silently. Where a contract needs naming from Javadoc, name the policy or the page by its title.

## Requirements

The docs track the requirements document; when a requirement changes, the doc that carries it changes in the same
commit. Ownership:

| Page | Audience | Carries |
|---|---|---|
| `proxy-user-reference.adoc` | Proxy Users | Everything in `RecordManipulationConfig`: selection semantics, error handling, resource control, metrics, startup validation — and what the filter refuses to do |
| `plugin-developer-guide.adoc` | Plugin developers | The SPI contract from a developer's seat: lifecycle, threading, failure semantics, named services, the zero-marshalling rule, codec development, packaging |
| `spi-compatibility.adoc` | Maintainers, plugin developers | The freeze policy for `manipulation.core.**` (minus `core.internal.**`); what the japicmp gate checks |

The two guides are modular documentation: assemblies (`proxy-user-reference.adoc`, `plugin-developer-guide.adoc`)
that `include::` concept (`con-*`), procedure (`proc-*`) and reference (`ref-*`) modules from `_modules/`, with
content shared verbatim factored into `_snippets/`. The remaining page is standalone. No module carries an anchor
that another module owns, and no module appears in the rendered table of contents on its own — the assemblies are
the entry documents.

## Threat model

There is nothing to threaten in the software sense — this directory holds documents. The risks are editorial, and
they are the ones that make the rest of the repository's promises actionable:

| Threat | Mitigation |
|---|---|
| A reader trusts the happy path without its caveat (e.g. plaintext `basicAuthUserInfo`, id-only enforcement, `passthrough` being opt-in, framed steps without a deframing step) | **Fail-closed docs rule** — where behaviour is unsafe, these pages say so explicitly and prominently, next to the feature, not in a footnote |
| Planning shorthand leaking in (plan IDs, review dispositions, PR archaeology), which makes the pages unreadable standalone | **No-leak rule** — planning archaeology stays in the records (`dev/plans/` and git history); every page must stand alone for a reader who has seen none of them |
| Docs drifting from the code they describe (config reference vs `RecordManipulationConfig`, failure tables vs produced codes) | **Same-change rule** — when a requirement changes, the page(s) carrying it change in the same commit; each section names the enforcing code (class, config key, metric) so drift is greppable; the build renders the pages with `attribute-missing: warn` and fails on any AsciiDoctor warning |
| Javadoc and docs contradicting each other | **Javadoc wins** — docs pages point at Javadoc as the contract; on conflict, the doc page is wrong |
| A snippet or module included but never rendered (or silently empty) | **Build catches it** — `_modules` and `_snippets` are internal to the render; a typo'd `include::` path or a broken module fails `mvn verify` |

## Architecture and decisions

- **Javadoc is the contract; these pages are the map.** API semantics live in Javadoc (distributable, versioned
  with the artifact); these documents teach, cross-reference and contextualise. When the two disagree, Javadoc
  wins and the docs page is wrong.
- **Modular docs and the IBM Style Guide.** The two guides follow the
  [modular docs method](https://redhat-documentation.github.io/modular-docs/) and the
  [IBM Style Guide](https://www.ibm.com/docs/en/ibm-style): concepts explain, procedures do (gerund headings,
  imperative steps, `Prerequisites`, `Verification`), references look up (tables, no pedagogy), snippets share
  text. Both guides are assemblies with generated tables of contents (`:toc: left`). New modules and pages follow
  the same standards.
- **AsciiDoc, assemblies as entry documents.** The three pages are the only rendered entry documents;
  `_modules/` and `_snippets/` are intentionally unrenderable. Rendering is part of the reactor build
  (`manipulation-docs`, bound to `package`), not a separate CI job; the pages are written to read acceptably as
  source and as rendered HTML.
- **Anchors are append-only.** Modules carry explicit `[#anchor]` ids; the assemblies define the rendered
  document's structure, so an anchor's position in the table of contents is an editorial decision, but its spelling
  is a compatibility promise. `[#steps]` resolves to the steps configuration reference (it previously resolved to
  "Member targets" by construction error; existing link targets intended the former).
- **Requirements live close to their enforcers.** Each section names the code that enforces it (class, config key,
  metric), so drift is mechanically detectable by grep.

## Using it

Read the page for your audience (see the table). If you are changing behaviour, change the requirement wording in
the module README and in this documentation set in the same change — not "later". To render the pages locally:

```shell
mvn -pl manipulation-docs package
# html in manipulation-docs/target/html/
```

## See also

- [CONTRIBUTING.md](../CONTRIBUTING.md) — house rules (Javadoc-is-the-contract, terminology, fail closed)
- [dev/upgrading-kroxylicious.md](../dev/upgrading-kroxylicious.md) — the maintainer playbook for bumping the `kroxylicious.version` pin (moved out of this set: it is for maintainers, not for readers of the reference)
- The module READMEs — one per reactor module, carrying Public API / Requirements / Threat model
