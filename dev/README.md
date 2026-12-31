# The development process

This directory describes how work is proposed, executed and closed out in this repository. `dev/` is
deliberately separate from `manipulation-docs/`, which holds the user- and contributor-facing guides; nothing in
`dev/` is published, and the process here applies to every change to the repository.

Three artifact types, each with a strict job and a clear lifespan:

| Artifact | Lifespan | Job |
|---|---|---|
| `AGENTS.md` (repo root) | Permanent | The rules: coding standards, build commands, repo conventions |
| `dev/adrs/` | Permanent | The why: short, numbered Architecture Decision Records |
| `dev/plans/` | Ephemeral | The how: active execution plans, deleted when the work lands |

Governance lives at the root. Don't create module-level rule files unless a module genuinely has
special constraints. Other maintainer-facing documents that are not part of the published reference
set live here too, e.g. `upgrading-kroxylicious.md` (how to bump the Kroxylicious dependency pin).

## Every PR is one of

1. **A fix** — no plan required. Trivial bug fixes and single-file tweaks are all there is to this.
2. **Adding a plan** — the PR contains only a new plan file in `dev/plans/`.
3. **Work on a task in a named plan** — the PR executes one task from a plan in `dev/plans/`, and names
   that plan.
4. **Removing a plan** — the final PR for a piece of work deletes its plan; it may also add decisions
   distilled from the work to `dev/adrs/`.

## Plans

Plan files are named `dev/plans/YYYY-MM-feature-name.md` (year-month of creation, then a short
kebab-case name). Aim for **under 3,000 words** (`wc -w`
over the whole file — headings, tables and code blocks count); **5,000 words is the absolute
ceiling, exceptional cases only**. If an idea needs more than that, it is not one plan — split it
into multiple plans that land independently. What to fill in:

- **Goal and non-goals** — explicit non-goals keep the work bounded.
- **Module impact** — which modules change, and any new dependencies or API-contract changes.
- **Task breakdown** — 2–5 small, independently mergeable steps.
- **Acceptance criteria** — concrete behaviours that can be turned into tests.

Skip the plan for trivial fixes and single-file tweaks. Otherwise, use one whenever work touches
multiple modules or takes more than half a day.

The lifecycle:

1. **Add the plan in its own PR.** The PR contains only the plan file. Reviewers check module
   boundaries, data models and edge cases before any code is written. Once approved, merge it into
   `main`.
2. **Execute one task per PR.** Each PR names the plan it executes. If reality forces a design change
   mid-flight, update the plan file in the same PR so reviewers see the deviation.
3. **Delete the plan in the final PR.** Git history preserves the audit trail; removing the plan from
   `main` keeps stale instructions out of the hands of future readers and agents.
4. **Distill durable decisions.** Before merging the final PR, ask: did this work introduce a new
   architectural pattern, library or rule? If so, add a short ADR in `dev/adrs/` (or a one-line update
   to `AGENTS.md`) in that PR.

## Branching

Merge intermediate PRs into `main` directly; avoid long-lived feature branches. Long-lived branches
accumulate cross-module drift (parent/child POMs, refactored interfaces) and produce large final diffs
that defeat small-review discipline. If a feature isn't ready for users after an early PR, merge it to
`main` unwired — build the module and its tests first, wire it up (or flip the feature flag) in the
final PR.

## ADRs

`dev/adrs/` holds short, numbered records named `NNNN-short-title.md` (zero-padded, sequential). They
exist so settled decisions don't get relitigated.

- **ADRs are append-only.** Never rewrite an old ADR. If a decision is reversed, add a new ADR and
  change one line at the top of the old one to `Status: Superseded by NNNN`.
- **Fix the rule, not just the code.** When a frustrating mistake happens during a PR, add a one-line
  rule to `AGENTS.md` in the same PR.

`dev/plans/2026-12-post-merge-mop-up.md` predates this process and keeps its original shape; it is
deleted when 0.1.0 (#12) is cut. The other pre-process plans were retired into ADRs 0001–0019.
