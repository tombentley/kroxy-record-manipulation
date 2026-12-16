# docs

The four reference documents for the project, as AsciiDoc. Everything else that describes behaviour should either
live here, or in the module's Javadoc — never in a third place that can drift.

## What this directory does

Holds the Proxy User and plugin developer reference, plus the two policy documents that govern the published API. These
are the documents a reader who has seen none of the planning materials uses.

## Public API

**None — these are documents.** Their contractual role is different per page (see below). The pages carry stable
anchors (`[#anchor-id]`) that are link targets from Javadoc, code comments and other docs — treat anchor renames as
breaking changes and never move an existing anchor without leaving a redirect note.

## Requirements

The docs track the requirements document; when a requirement changes, the doc that carries it changes in the same
commit. Ownership:

| Page | Audience | Carries |
|---|---|---|
| `proxy-user-reference.adoc` | Proxy Users | Everything in `RecordManipulationConfig`: selection semantics, error handling, resource control, metrics, startup validation — and what the filter refuses to do |
| `plugin-developer-guide.adoc` | Plugin developers | The SPI contract from a developer's seat: lifecycle, threading, failure semantics, the zero-marshalling rule, codec development, packaging |
| `spi-compatibility.adoc` | Maintainers, plugin developers | The freeze policy for `manipulation-records` and the four `spi.*` packages; what the japicmp gate checks |
| `upgrading-kroxylicious.adoc` | Maintainers | How to move the `kroxylicious.version` pin safely: what drifts, what breaks, how to verify |

## Threat model

There is nothing to threaten in the software sense — this directory holds documents. The risks are editorial, and
they are the ones that make the rest of the repository's promises actionable:

| Threat | Mitigation |
|---|---|
| A reader trusts the happy path without its caveat (e.g. plaintext `basicAuthUserInfo`, unsupported header framing, id-only enforcement, `passthrough` being opt-in) | **Fail-closed docs rule** — where behaviour is unsafe, these pages say so explicitly and prominently, next to the feature, not in a footnote |
| Planning shorthand leaking in (plan IDs, review dispositions, PR archaeology), which makes the pages unreadable standalone | **No-leak rule** — planning archaeology stays in the records (`plan*.md`, `review*.md`); every page must stand alone for a reader who has seen none of them |
| Docs drifting from the code they describe (config reference vs `RecordManipulationConfig`, failure tables vs produced codes) | **Same-change rule** — when a requirement changes, the page(s) carrying it change in the same commit; each section names the enforcing code (class, config key, metric) so drift is greppable |
| Javadoc and docs contradicting each other | **Javadoc wins** — docs pages point at Javadoc as the contract; on conflict, the doc page is wrong |

## Architecture and decisions

- **Javadoc is the contract; these pages are the map.** API semantics live in Javadoc (distributable, versioned
  with the artifact); these documents teach, cross-reference and contextualise. When the two disagree, Javadoc
  wins and the docs page is wrong.
- **AsciiDoc, one file per audience.** Rendering is not currently part of CI; the pages are written to read
  acceptably as source and as rendered HTML.
- **Documentation style is the modular docs method and the IBM Style Guide.** Every page in this set must
  conform to the [modular docs method](https://redhat-documentation.github.io/modular-docs/) and the
  [IBM Style Guide](https://www.ibm.com/docs/en/ibm-style). The existing pages do not yet — bringing them into
  line is planned as a separate piece of work. New pages and page edits follow the standards from now on.
- **Requirements live close to their enforcers.** Each section names the code that enforces it (class, config key,
  metric), so drift is mechanically detectable by grep.

## Using it

Read the page for your audience (see the table). If you are changing behaviour, change the requirement wording in
the module README and in this documentation set in the same change — not "later".

## See also

- [CONTRIBUTING.md](../CONTRIBUTING.md) — house rules (Javadoc-is-the-contract, terminology, fail closed)
- The module READMEs — one per reactor module, carrying Public API / Requirements / Threat model
