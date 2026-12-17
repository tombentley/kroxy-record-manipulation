# 0008. SPI compatibility: a dynamically baselined japicmp gate, enabled at the freezing release; the freezing release is designated, not numbered

Status: Accepted
Date: 2026-12-17 (decided 2026-12-10; freeze undesignated from 0.1.0 on 2026-12-16; CI gate
disabled until the freezing release on 2026-12-17)
Origin: `dev/plans/2026-12-record-manipulation-filter.md` P4, P18; `dev/plans/2026-12-spi-redesign.md`
G3, G4 (deleted; see git history); `7e1886c`, `b9310df`, `a835171`

## Context

Once external plugins exist, the SPIs are public API for good. An API gate pinned to a hard-coded
baseline goes stale, and one that calls Maven Central before any release exists makes CI flaky.
0.1.0 was originally the freeze point, but the SPIs were still changing materially in review.

## Decision

- The policy lives in `docs/spi-compatibility.adoc`. From the freezing release, the covered modules
  (ADR 0007) change only additively within a major. The `0.x` line is **not** "anything goes".
- The `api-compat` Maven profile (japicmp) runs on the covered modules only. The binary-incompatible
  veto is unconditional, and the semver change-level analysis runs for `0.x` as it would post-1.0.
  Breaking on purpose happens only in a MAJOR: either a reviewed change to the profile, or a
  one-build `-Djapicmp.skip=true` whose justification is recorded in the release notes. The gate
  is never silenced in an ordinary change.
- **The baseline is resolved dynamically, never pinned in the pom**
  (`etc/resolve-api-compat-reference-version.sh`): the latest strict-semver tag, else a published
  GitHub release (resolved via Central metadata). With no release at all, the gate is inert and
  Central is never consulted. Once the gate is enabled and a release exists, a resolution failure
  fails CI.
- **The freezing release is designated by the project owner and is not tied to a version number.**
  0.1.0 is no longer named as the freeze anywhere.
- **The CI gate is disabled until the freezing release** (decided 2026-12-17). Left as it was, the
  gate would activate on the *first published release*, whatever it is, and veto SPI changes the
  policy still permits before the freeze. The `api-compat-reference` job in
  `.github/workflows/ci.yml` carries `if: ${{ false }}`, and the build job runs without it. The
  profile and the resolver script stay intact; the gate can be run locally at any time.

## Consequences

- Before the freezing release, SPI breaks are legal but must be listed for the release notes.
- **Enabling the gate is a step in cutting the freezing release.** In the first commit after the
  freezing release is tagged and published, delete the `if: ${{ false }}` line. Not before: until
  then the previous release is pre-freeze, and the freezing release may break it on purpose.
- Still undecided, for the #12 review: whether `0.x` may permit breaking minors (G3).
