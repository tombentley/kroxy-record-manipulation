# Plan — Post-merge mop-up (revised 2026-12-15)

**Status:** partially executed 2026-12-15 — SPI redesign (S1–S7) and the `manipulation-format-json` → `manipulation-format-json-jackson2` rename (`7571916`) and the plan-doc retirement (`379ff27`) land on `origin/main` via PR #15 (`schema-registry-enforcer`, reviewed by Rob); `2026-12-schema-registry-enforcer.md` superseded by header; issues filed (#16–#24; #14 updated). **Everything else executes after PR #15 merges.** `2026-12-spi-redesign.md` and `2026-12-schema-registry-enforcer-revised-spi.md` are complete; kept as the record.

**Governing constraint:** 0.1.0 (issue #12) is the release boundary. Anything marked **0.1.0** blocks the release notes for #12; the rest is ordinary follow-on work.

**Migration note (2026-12-15):** local `main` in the primary worktree is irrelevant — `origin/main` is `b9310df` (pre-SPI) and nothing there sees the S-phases except through PR #15. The S1–S7 commits, the `format-json-jackson2` rename (`7571916`) and the plan-doc retirement (`379ff27`) all live on `schema-registry-enforcer` (== `origin/spi+validation` + the two new commits) and land on `origin/main` when Rob merges #15. Local `main` is to be reset to `origin/main`; do not build on it.

---

## 1. Landing sequence (in order, after Rob approves #15)

1. User pushes `schema-registry-enforcer` → the PR #15 branch updates (adds `7571916` + `379ff27`). No `main` push involved.
2. User merges #15 into `origin/main`. No conflicts expected — the rename is already in the branch.
3. Post-merge verification:
   - CI green on `main` (all modules; in-VM ITs).
   - Confirm `FailClosedIT` green with the `"temporary"` fixture and `SchemaRegistryEnforceIT` green.
   - Verify `mvn -q verify` on `main` fresh.
   - Sweep living documents: `git grep -i 'dependen'`, `git grep -i 'manipulation-payload-spi'`, `git grep -i '\bmanipulation-format-json\b'` — historical mentions inside `dev/plans/` and `review*.md` stay; living docs must name `format-json-jackson2`. (docs/spi-compatibility.adoc's "was developed as the manipulation-payload-spi module" line is intentional history — keep.)
   - Demo (`demo/schema-registry-enforce/run-demo.sh`) needs podman (KRaft + `cp-schema-registry`) — unavailable in this sandbox; verify via CI or by the user; demo already spells `recordMembers:` correctly.
   - Close PR #13 as superseded by #15.
4. `review1.md`, `review2.md`, the files in `dev/plans/` are records — never rewritten; only `2026-12-schema-registry-enforcer.md` received the permitted supersession header (2026-12-15).

## 2. 0.1.0 release — #12 (release boundary; do at the release review)

Breaking/notable lines to fold into #12's body (each landed; collect here; **#12 body not yet updated**):

- **Module merge (S1/S-B M1, restructured 2026-12-15):** `manipulation-payload-spi` removed; contract packages are `io.github.tombentley.kroxylicious.manipulation.spi.{record,payload,error}`; `kroxylicious-api` is `provided` on `manipulation-spi`.
- **Sealed hierarchy (S2a):** `Category` + `category()` + factories removed; `PermanentTransformException`/`TemporaryTransformException`; metric label `category=dependency` → `temporary`.
- **ApplyTo (S2b/S2c):** `absent` → `onAbsentMember`; `to:` → `recordMember:`; `header(<name>)` → `headersWithKey(<name>)`; keyword case-insensitivity; member-target grammar settled.
- **`CodecTag` (S3):** `codecId` deleted; `CodecTag(Class<? extends PayloadCodec<?>>, Object schemaKey)`; shading rule load-bearing; `JsonCodec` tag `(JsonCodec.class, null)`.
- **Exception propagation (S4):** nested payload-scope failures keep their case through `ApplyTo`/`Chain`; unknown types remain permanent.
- **Record context (S5, landed):** `PayloadContext.topic()/partition()/subject()/headers()`; `StageInput.topic()/partition()/subject()` (abstract; effectively frozen from the freezing release); `subject()` is `io.kroxylicious.identity.Subject`; one new provided dep `kroxylicious-identity-api` on `manipulation-spi`; headers accumulated-as-of-step; out-of-band ⇒ null/empty.
- **`Chain` plugin (S6):** composite payload plugin; case-preserved attribution `chain step k (pluginName)`; cycle guard; zero-marshalling reuse documented with its caveats.
- **`manipulation-framing-confluent` module (S7/F1):** new unfrozen module — `ConfluentFraming`, registry client/cache (async, coalesced), `SchemaEntry` as an open container with pluggable `SchemaCompiler`s (AVRO/JSON built-ins), shared content/transport exceptions. Apicurio = same family (ccompat URL config, contentId default); legacy v2 8-byte prefix unsupported (fail-closed, documented); header framing unsupported until #17.
- **`manipulation-format-json` → `manipulation-format-json-jackson2`** (`7571916`): module + artifactId + packages `…format.json.jackson2`. **Fold into release notes.**
- **PR #13/#15 content:** `requestTimeout`/`negativeCacheTtl` Durations, `onAbsentMember`, `recordMembers`, content-vs-transport split (D3 4xx permanent; D2 remote-`$ref` disallowed — call out loudly), poison cache (D1), 404 negative caching, header-framed records fail closed.
- **`ScriptedFailurePlugin`** `category: dependency|permanent` → `temporary|permanent`.

Also in #12: `docs/spi-compatibility.adoc` read-through against the merged module (packages, not modules); javadoc rendering check; module-list grep — now `records`, `spi`, `sdk`, `budget`, `format-json-jackson2`, `framing-confluent`, `schema-registry`, `plugins`, `test-plugins`, `it`; api-compat activation in the 0.1.0 release commit itself (G4); "no known incompatibilities beyond the listed breaks" statement; docs-publication decision (GitHub Pages vs release artifacts); Kafka client version matrix for the ITs; JMH benchmarks decision (`manipulation-benchmarks`); revisit "nothing is stable until the first release" wording; 0.x policy (G3) stays a **#12-review decision** (no separate issue filed — decide holistically there).

## 3. Issues filed 2026-12-15 (from the plan)

| # | Issue | Plan ref |
|---|---|---|
| #14 | (updated) Codec memo — assumptions moved; (a) drop-as-satisfied-by-composition, (b) memo with recast enforcer, (c) record-scope channel; benchmark-gated | §3, A |
| #16 | Recast `SchemaRegistryEnforce` as payload plugin + benchmark suite (framing codecs land here; `SchemaValidation` re-review) | §3 |
| #17 | Header-framed wire format (`HeaderIdFraming`, parameterized name + id width; `headersWithKey` support) | §3, D |
| #18 | Subject/topic enforcement (verify ccompat endpoint, then route 1 vs 2; S5 already unblocks route 2's SPI side) | §3, C |
| #19 | Config naming norms (member-target axis settled; feeds #12) | §3, B |
| #20 | Format-specific validator configuration (`validateFormats: true` sketch) | §3, E |
| #21 | Metrics for the enforcer / framing module | §3, F |
| #22 | Remote `$ref` allow-list — demand-gated; D2 stands | §3, G |
| #23 | Filter-level retry/backoff for temporary failures — post-0.1.0 | §3, H |
| #24 | Third-party codec development guide hardening (shading rule) | §3 |

Deliberately **not** filed: G3 decision support (stays a #12-review decision), G6 Apicurio legacy v2 (decided: no — fail closed), direction() accessor (G1 gate — consumer required).

## 4. Post-merge verification & landing

- Release branch cut per repo convention (direct commits on `main` for docs-level fixes; PRs for code).
- `api-compat` activation in the 0.1.0 release commit (`-Dapi.compat.reference.version=<last released>` wired into release docs).
- Tag `0.1.0`; release notes = the §2 list; announce the SPI-visible breaks loudly (plugins rebuild once for 0.1.0; cheapest it will ever be).

## 5. Explicitly not doing

- The cross-step **memo** — revisited only under re-scoped #14 with chain-deployment evidence in hand.
- Recasting the enforcer **in the validation PR** — already decided (V-D1); #16 is the follow-up, with numbers.
- Record-scope **topic exposure** beyond what S5 added — that's #18's decision, gated on endpoint verification.
- Rewriting `review1.md`/`review2.md`/`2026-12-record-manipulation-filter.md` — records stay records.
- Any change here that would need the freeze to be wrong — if something shows up that breaks the just-frozen contract, it waits for the next MINOR/MAJOR, no exceptions.

## 6. Baseline facts (verified 2026-12-15, pre-merge)

- PR #15 branch (`schema-registry-enforcer`) = `fc4bb7d` (S1–S7 + restructure + open `SchemaEntry`) + 11 V-phase commits (`8174d51`…`1d1a5a5`) + the `format-json-jackson2` rename (`7571916`) + plan-doc retirement (`379ff27`). Enforcer on the revised SPI; framing-module registry client (async, coalesced); demo spellings correct; 36 baseline tests + new module/plugin tests green. `mvn -q verify` green (ITs in-VM, no container runtime).
- Sweeps clean: `dependen` (only legitimate prose), `manipulation-payload-spi` (only plan-history + the intentional spi-compatibility line), `.github`/`etc` carry no module names, `.idea/` untracked (leave alone).
- `docs/plugin-developer-guide.adoc` already recommended `format-json-jackson2` as the naming-convention example — the rename makes the docs true.
