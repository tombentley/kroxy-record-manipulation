# manipulation-test-plugins

Deterministic, scripted and recording plugins for the test suites: failure injection, latency injection, payload
transform examples and invocation recording — everything the tests need to look inside the pipeline without a
real deployment.

## What this module does

Implementations of the record- and payload-scope SPI used only from tests:

- **ScriptedFailurePlugin** — always fails with the configured category (`permanent`/`temporary`), optionally on a
  specific step; while a failure is standing this step is not invoked (the default `recover` leaves the failure
  standing). The workhorse for exercising the pipeline, the block `onError` arms and the fetch-side arms.
- **LatencyPlugin** — completes after a configured delay. For window/ordering and coalescing tests.
- **RecordingPlugin** — records which records/members it saw (name, order) for later assertions.
- **EchoPayload / UpperCasePayload / FailingPayload** — minimal payload-scope steps for codec and `ApplyTo`/
  `Chain` tests (uppercase-encode, fail with a configured category, echo). All presence-aware: absent and
  zero-byte members pass through unchanged.
- **HeaderStamp** — payload-scope header editing for the `ApplyTo`/`Chain` header-operation tests: stamps a
  (possibly null-valued) header or strips its last occurrence, leaving the member unchanged.

## Public API

**Not for production.** **Internal to this project.** These plugins are shipped in the published jar only so that
integration tests running against the unmodified proxy classpath can resolve them by implementation name. They are
not covered by any compatibility promise, they may change gratuitously in any release, and their behaviour deliberately
violates the fail-closed posture of the shipped built-ins (they fabricate failures and inject latency on demand).
Never configure them outside tests.

Javadoc is the contract for what each plugin does (see each class).

## Requirements

This module owns **UC-10** — build and unit-test a plugin or codec without a proxy. The scripted, recording
and latency-injecting plugins stand in for real deployments so `manipulation-it` and the unit suites can assert
FR-ERR-01…06, FR-PIPE-03, FR-ERR-04, NFR-SAFE-01 and friends end-to-end deterministically. It must not leak
into shipped behaviour: requirement coverage is only as good as the discipline to never use it outside tests.

## Threat model

**Trusted:** the test harness and the test developer. **Untrusted:** nobody — this module has no ingress, no parsing
and no network access.

| Threat | Mitigation |
|---|---|
| Proxy User accidentally configures `ScriptedFailurePlugin` in production (records always failing, or silently passing through failures) | **No technical mitigation** — the plugin is in the jar; the class javadoc and the module README scream "not for production"; deployments must not install this artifact. This is a packaging, not a code, control |
| Test plugin masks real failure semantics (absorb/cooperate confusion across versions) | Test plugins get zero compatibility promise; the built-in plugins (`manipulation-plugins`) carry the Proxy User-facing semantics |
| Fabricated failures pollute metrics/logs in tests | Test-scoped process; `target/surefire-reports` and logs are thrown away |
| A test plugin becomes a covert channel (records saw a member) | RecordingPlugin exists precisely to observe members — in tests only; it never leaves the test JVM |

**Not a boundary:** there is no sandboxing between the test plugins and the proxy — same address space, same
privileges, by construction (that is what makes them useful).

## Architecture and decisions

- **Shipped in the jar, deliberately.** The alternative — a separate test-only artifact on the test classpath —
  complicates the in-VM ITs, which run a real proxy on the unmodified classpath. The cost (anyone can configure
  these) is accepted and documented here and in the package documentation.
- **Deterministic over realistic.** Each plugin does exactly one thing, legibly, with no randomness, no I/O and no
  clock dependence beyond `LatencyPlugin`'s explicit delay.
- **Failure injection by category, not by exception-type gymnastics.** `category: permanent|temporary` maps straight
  onto the SPI failure model so tests assert the *categorisation channel*, not incidental exception shapes.

## Using it

Only from tests — in unit tests via the plugin entry points directly, or in ITs by configuring them in the YAML the
test proxy boots (see any `manipulation-it` test for the shape). If you are not writing a test, you are in the
wrong module.

## See also

- `manipulation-it` — the integration suites that consume these plugins
- `manipulation-plugins` — the production built-ins whose behaviour these plugins must not be confused with
