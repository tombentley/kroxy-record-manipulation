# demo

Interactive, CLI-driven walkthroughs of the Record Manipulation filter: real Kafka, a real schema
registry, the real proxy — stood up in seconds, poked at freely, torn down cleanly. Each scenario is a
directory with its own README (the walkthrough), a proxy configuration, and pre-canned records that are
valid, or invalid in exactly one specific way.

Not a module of the reactor; not published; not a set of integration tests or production templates.
They exist so a reader can build an intuition for what the system does — the happy path, the edge cases,
and how (and when) it fails — and then go off-script.

## Public API

**None.** Nothing in `demo/` is an API, nothing is linked against, and the scripts deliberately hard-wire
a demo topology (localhost ports, single virtual cluster, single manipulation). For the configuration
contract see the Proxy User reference (see *See also*).

## Requirements

This directory owns no requirements; it collects what the scenarios demonstrate, end to end:

| ID | What is demonstrated | Where |
|---|---|---|
| UC-3 / FR-SR-01…04 | Conformance validation against a live registry (Avro + JSON Schema); `INVALID_RECORD`; tombstone default; named service | `schema-registry-validate/` |
| — | Domain (business-rule) validation of JSON: unframed (schemaless) and framed (JSON Schema, registry-backed, composed after conformance) — predicates vs multiplicity; CEL compiled at startup | `json-domain-validation/` |
| — | Framed Avro domain validation composed after conformance: predicates vs multiplicity; union `null`-branch coverage with a `this` cross-field invariant; map-position cardinality | `avro-domain-validation/` |
| — | Avro artifact poisoning at first record (uncovered candidate, unreachable sub-check, zero candidates); `kind: any` rescue; startup vs record-time detection | `avro-domain-validation-exhaustiveness/` |
| — | Payload-scope transformation: JSONPath redaction in flight; no-op paths; not-JSON fail-closed | `json-property-deletion/` |
| — | Payload-scope transformation on framed Avro, on the fetch path: per-consumer redaction by SASL subject (`SaslInspection` + `clientSubject`); replacements coerced to the position's schema; deep scans; detection-time split | `avro-redaction/` |
| — | Payload-scope transformation on framed JSON, on the fetch path: per-consumer redaction by SASL subject; replacements spliced verbatim (no coercion); the schemaless head-of-pipeline shape; the dead-mask warning tier — one WARN, never poisoning | `json-redaction/` |
| — | Record-scope transformation: static header stamping with `replace`/`whenAbsent` policies | `inject-header/` |
| FR-ERR-03 | Failure detection: startup binding (unknown plugin/key, missing `minMatches`, CEL compile) vs record-time (`UNKNOWN_SERVER_ERROR` vs `INVALID_RECORD`) | `proxy-misconfiguration/` |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running
it, the proxy runtime, and every plugin on its classpath (the Proxy User owns the classpath; that
ownership is the project's accepted top-level risk). **Untrusted:** the broker, the registry, the record
bytes, and (in `proxy-misconfiguration`) hostile configurations.

| Threat | Mitigation |
|---|---|
| Unauthenticated broker/registry/proxy on localhost ports reachable from the host network | **No mitigation** by design — localhost only, do not expose, do not reuse the topology; `down.sh` removes the containers |
| "Reusing" any of this as a production template | Hand-wired topology; every README says so; configs are deliberately hard-wired with no credentials model |
| Proxy accepting any local connection without authentication | **No mitigation** — nothing is hardened because nothing is meant to be long-lived |
| Destructive resets | `up.sh` reuses running containers (nothing is deleted on re-run); `down.sh` removes them; `work/` is disposable — all documented, none surprising in a rig |

**Not a boundary:** most scenarios manipulate on the produce path (INTO_CLUSTER) — nothing here stops a
producer pointed at 9092 directly; `avro-redaction` and `json-redaction` manipulate on the fetch path instead, and their honest
limit is the same shape. **Not a boundary:** the demo pins `kroxylicious-runtime` **0.25.1** to match the
project's `kroxylicious.version` pin.

## Architecture and decisions

- **Shared rig, self-describing scenarios.** `demo/rig/` provides the broker, the registry, the proxy
  launcher, the record tool and the registrar; each scenario directory carries only its config, schemas,
  fixtures and walkthrough. No container definitions live in scenarios; no scenario needs new ports.
- **Apicurio by default, Confluent optionally.** Apicurio serves the Confluent-compatibility API
  (`/apis/ccompat/v7`, 4-byte CONFLUENT_PAYLOAD framing) that the proxy already speaks; the choice is a
  launch flag (`--registry apicurio|confluent`), not a config-file rewrite.
- **One templated config per scenario.** Configs carry `__REGISTRY_URL__`; `up.sh` substitutes the
  selected registry's base URL into a resolved copy in `work/`. Registry choice is a runtime decision.
- **Reuse vs clean slate.** `up.sh` recreates only missing pieces; schemas and topics survive a proxy
  restart. `--fresh` recreates the containers for a clean slate. `down.sh` stops the proxy and removes
  the containers. Switching registries needs `down.sh` or `--fresh` (the rig will not adopt a Confluent
  registry when you asked for Apicurio).
- **Fixed localhost ports**: 9092 (broker, PLAINTEXT), 9093 (broker, SCRAM-SHA-512 SASL_PLAINTEXT with two
  dummy users for subject-targeted scenarios), 9094 (broker, internal KRaft controller), 8080 (Apicurio),
  8081 (Confluent SR), 9199 (proxy). If one is taken, stop the offender — there is no port remapping by
  design. `KAFKA_IMAGE`/`APICURIO_IMAGE`/`CONFLUENT_IMAGE` can point at different images; those paths are
  not tested.
- **Fixtures are source-controlled text** (JSON), never binaries. Frames and Avro payloads are generated
  on demand by `demo/rig/record`; invalid documents differ from valid ones in exactly one specific way.
- **Scenario-to-scenario references by path only** (e.g. `proxy-misconfiguration` reuses the flagship
  config). Fixtures are never shared across scenarios — copies may drift; paths should not.
- **Every scenario carries both a happy and an unhappy path.** Detection time (startup vs record-time)
  is part of what is being taught; each scenario's requirements table says which.

## Using it

Prerequisites: **podman** (or Docker — socket permitting; the scripts are not tested against it),
**curl**, **jq**, **JDK 21+**, **Maven 3.8.8+**, and `mvn install -DskipTests` in the repository root once
(without the plugin jars in `~/.m2`, the proxy dies at startup with `Unknown plugin instance`). Run every
command from the repository root.

```shell
demo/rig/up.sh --registry apicurio --config demo/schema-registry-validate/proxy-config.yaml
source demo/rig/work/registry.env
AVRO_ID=$(demo/rig/register-schema.sh orders-avro-value AVRO demo/schema-registry-validate/schemas/order.avsc)
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-valid.json > /tmp/order.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key ord-1 --schema-id "$AVRO_ID" --value-file /tmp/order.bin
demo/rig/down.sh
```

For the guided version, read `demo/schema-registry-validate/README.md` — it walks through this and every
failure mode in about ten minutes.

### The scenarios

| Scenario | What it teaches |
|---|---|
| `schema-registry-validate/` | The flagship: framed Avro + JSON Schema conformance against a live registry; crafted rejections; tombstones and the fail-closed variant; registry ids, subjects, curl |
| `json-domain-validation/` | Business-rule validation of JSON in both modes: unframed (schemaless, no registry) and framed (JSON Schema in a registry, composed after conformance) — predicates vs multiplicity (`minMatches`/`maxMatches`); CEL compiled at startup |
| `avro-domain-validation/` | Business-rule validation on framed Avro (registry-backed), composed after conformance in a `Chain`: union `null`-branch coverage, cross-field `this` invariants, map-position cardinality |
| `avro-domain-validation-exhaustiveness/` | The Avro-unique failure mode: schema-relative verdicts at artifact build — artifact poisoning at the first record, permanent and cached; the `kind: any` rescue |
| `json-property-deletion/` | Payload-scope transformation: JSONPath redaction in flight; no-op paths; not-JSON fail-closed |
| `inject-header/` | Record-scope transformation: static header stamping with `replace`/`whenAbsent` — the `ApplyTo` contrast |
| `proxy-misconfiguration/` | When and how a broken proxy config is detected: startup (unknown plugin/key, missing `minMatches`, CEL error) vs record-time (registry down → retriable; unknown id → permanent), and how to read the log |
| `avro-redaction/` | Per-consumer fetch-path redaction of framed Avro: pristine in the topic, redacted on the way out for one SCRAM subject; masked records still schema-valid under the same schema id; where a broken mask dies — startup (`withBase64`), first record (zero-candidate poison), every record (uncoercible literal) |
| `json-redaction/` | Per-consumer fetch-path redaction of framed JSON: same shape as `avro-redaction`, verbatim splice instead of coercion; the schemaless (`ReadJson`-at-head) shape; where a broken mask dies — startup (uncompilable path), the first record (one WARN, records flow — never poisoning) |

Suggested order: `schema-registry-validate` → `json-domain-validation` → `avro-domain-validation` →
`avro-domain-validation-exhaustiveness` → `avro-redaction` → `json-redaction` → `json-property-deletion` and
`inject-header` (either order) → `proxy-misconfiguration`. Any scenario works standalone.

### Writing a new scenario (the contract)

Every plugin we add (Avro/Protobuf masking, domain validation for Avro/Protobuf, field encryption, …)
will land as **several** scenarios here, not one. Use this checklist:

1. **One directory per scenario**, named for the plugin and the point: `demo/<plugin>-<point>/`; the
   index table above is ordered; new scenarios append to it.
2. **Hold to the skeleton** the other module READMEs use (see `AGENTS.md`): what it does, public API
   (none), requirements (demonstrates — never owns — plus an evidence table), threat model, architecture
   and decisions, using it, see also.
3. **Happy and unhappy paths, always.** At minimum one scenario showing the plugin working, one showing
   it failing in the ways a Proxy User will actually meet (config error at startup, record failure at
   produce time, dependency down). Cover both detection times; know why they differ.
4. **Pre-canned documents**, in `records/`, one file per document; every invalid document differs from a
   valid one in exactly one specific way, and the walkthrough says which. Never commit binary fixtures —
   generate frames with `demo/rig/record`.
5. **Reuse the rig.** No new containers, no new ports, no Java client code except through
   `demo/rig/record` (extend it there if a scenario genuinely needs more). Configs carry
   `__REGISTRY_URL__` iff they need a registry; otherwise they run registry-free by design.
6. **Config variants as files** (`proxy-config.fail-closed-tombstones.yaml`), not as prose edits the user
   must make by hand — the walkthrough swaps files, not readers.
7. **Verify on a fresh machine** (or at least a fresh mind): `down.sh`, then follow your own README top to
   bottom. If a step needs something not in *Prerequisites*, fix the README, not the reader.
8. **Update** this index, the root `README.md`'s demo mention, and `AGENTS.md`'s module list.

## See also

- [Proxy User reference](../manipulation-docs/proxy-user-reference.adoc) — the configuration surface the scenarios
  exercise, and the failure semantics they demonstrate
- [CONTRIBUTING.md](../CONTRIBUTING.md) — build, test, and contribution mechanics
- `AGENTS.md` — the module rules the scenario READMEs follow
- `demo/rig/README.md` — the shared infrastructure in detail
