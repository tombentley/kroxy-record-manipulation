# demo/schema-registry-validate

One-off demo: the payload-scope `SchemaRegistryValidate` step rejecting records whose values don't conform to a
Confluent Schema Registry schema, while conforming records and tombstones pass through.

## What this directory does

A self-contained, throwaway demonstration — not a build module of the reactor, not published, not usable as a
template for production. It stands up a real KRaft broker and a real Schema Registry in podman, an in-process
Kroxylicious proxy on the host, and a client producing through the proxy, then prints accept/reject per record.
It demonstrates the payload-scope validation path end to end — one `ApplyTo` targeting `recordValue` nesting
`SchemaRegistryValidate` — with the default presence behaviour: the tombstone passes through, no gate configured.

## Public API

**None.** Nothing here is an API, nothing is linked against, and the scripts deliberately hard-wire a demo topology
(localhost ports, a single virtual cluster, a single `RecordManipulation` filter with one service and one step).

## Requirements

This demo owns no requirements; it demonstrates, end to end, the validation path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| UC-3 / FR-SR-01…03 | Framed, schema-conformant records are accepted; unframed and non-conformant payloads are rejected with `INVALID_RECORD` naming the guilty step | `run-demo.sh` (expected output documented in the script) |
| FR-SR-02 | Tombstone (absent value) passes through — the default; reached by composition, no gate configured | `DemoClient.java`, `proxy-config.yaml` |
| FR-SR-04 | `SchemaRegistryClientFactory` as a named service | `proxy-config.yaml` |
| FR-ERR-03 | `onError: respond` short-circuits; guilty partition carries `INVALID_RECORD` | `proxy-config.yaml`, `DemoClient.java` |

To fail tombstones instead — the fail-closed form — change nothing but the `via:` block in `proxy-config.yaml`:

```yaml
                  via:
                    plugin: Chain
                    config:
                      steps:
                        - plugin: FailOnNull        # tombstones fail here, before validation runs
                        - plugin: SchemaRegistryValidate
                          config:
                            service: registry
```

A stale `onAbsentMember` (or `recordMembers`) key copied forward into the YAML fails binding at startup — an
unknown-key error naming the key — so a stale configuration is loud, never silently ignored
(see `docs/_modules/ref-plugin-schema-registry-validate.adoc`).

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it, the
proxy runtime, and every plugin on its classpath (the filter, the gates, the format modules — classpath ownership
is the project's top-level accepted risk, not an assumption this demo adds to). **Untrusted:** the broker, the
Schema Registry, and the record bytes, including the deliberately hostile hand-framed ones.

| Threat | Mitigation |
|---|---|
| Local ports (9092/8081/9199) hold an unauthenticated broker/registry/proxy reachable by anything on the host network | **No mitigation** by design — everything is bound to localhost; do not expose these ports, do not reuse the topology; `teardown.sh` must be run to remove containers |
| Demo proxy accepting any local connection without authentication | **No mitigation** — the demo trusts every local connection completely; nothing is hardened because nothing is meant to be long-lived |
| Anyone "reusing" the YAML/scripts as a production template | Hand-wired demo topology (single cluster, single step, no credentials model); documented as untrusted template material in this README and inline in `proxy-config.yaml` |
| `_schemas` topic auto-created as `cleanup.policy=delete` breaking registry start | Script pre-creates it with `compact` — bypass is deliberate and scripted, not a tolerance of the default |
| Port 9093 occupied on the developer's machine leading to confusing binds | Proxy uses 9199 and says so in the config comments |
| Registry requiring credentials here / not reflecting production auth | **No credentials anywhere in the demo** — HTTP Basic with no auth server; the production auth surface is documented in the Proxy User reference instead |
| Registry-served schema or payload abusing the validator (huge/declared-items bombs, hostile regex) | Out of scope for the rig — the demo payloads are small and hand-checked; the production bounds (`avroMaxDecodedItems`, fail-fast, synthesized messages) are documented in the Proxy User reference and the module READMEs |

**Not a boundary:** the demo client hand-frames values (magic byte + BE int32 id + payload) on purpose — so that
records which would never arrive from a conformant client reach the proxy. This is necessary to exercise the reject
path and is documented as intentional, not a vulnerability.
**Not a boundary:** this demo pins `kroxylicious-runtime` **0.25.1** to match the project's `kroxylicious.version`
pin — as the record model is internal and unstable, mixing versions is how you get `Unknown plugin instance` at startup.

## Architecture and decisions

- **Validation is a payload-scope step, nested in `ApplyTo`.** The record-scope `SchemaRegistryEnforce` is deleted;
  this demo shows the replacement shape: `ApplyTo` (member target `recordValue`) nesting `SchemaRegistryValidate`.
  The plugin never edits the record — on success the member passes reference-identical.
- **No gate configured ⇒ tombstones pass** — the default, reached by composition, not by a special case: the member
  transits the pipeline as `Payload.Null` and the plugin returns it reference-identical without inspection or
  framing. Fail-closed is opt-in and explicit — prepend `FailOnNull` in a `Chain` (see Requirements above).
- **Zero-byte value members are rejected** — not conformant (`SchemaConformanceException`); only the *absent* case
  passes.
- **Client hand-frames.** Without it, a serialiser would silently produce *conformant* frames and the demo would
  demonstrate nothing.
- **Format modules are co-installed.** The built-in Avro/JSON Schema compilers are discovered by the proxy runtime
  through its plugin registry, not wired in by the filter — `manipulation-format-avro-generic` and
  `manipulation-format-json-jackson2` must be on the proxy classpath (the demo's `pom.xml` co-installs them) or no
  compiler is loaded for `AVRO`/`JSON` and every framed member fails permanently at record time.
- **Standalone classpath build.** `pom.xml` is not a module of the parent reactor; it builds just enough
  classpath (proxy + manipulation plugin jars from `~/.m2`) to run the proxy in-process on the host.
- **`DemoProxy.java` launcher** — Kroxylicious does not publish a runnable app for this version, so the demo
  launches the proxy from a minimal `main`.
- **Documented gotchas** (see `run-demo.sh` and the comments in the YAML): `_schemas` compact policy, port
  9199 (not 9093, occupied on the developer's machine), `startup()` never completes in this launcher shape
  (wait on the port, not a log line).
- **Podman, not CI.** This demo is verified manually by an operator with Podman, as the previous demo was;
  Podman is not available in CI and the scripts are not run there.

## Using it

```shell
mvn install -DskipTests   # in the repo root, so the plugin jars are in ~/.m2
./run-demo.sh
./teardown.sh              # when done
```

Expected client output: conforming Avro and JSON records accepted; truncated Avro payload, JSON `amount` as a
string, and an unframed payload rejected with `INVALID_RECORD` naming the failing step; tombstone accepted. The
console consumer at the end shows only the three accepted records in `orders`. Requires podman.

Layout: `proxy-config.yaml` · `DemoProxy.java` · `DemoClient.java` · `order.avsc` / `order.schema.json` ·
`run-demo.sh` · `teardown.sh`.

## See also

- [docs/proxy-user-reference.adoc](../../docs/proxy-user-reference.adoc) — the Proxy User's reference
- `manipulation-schema-registry` — the plugin and service factory this demo exercises
- `manipulation-plugins` — the presence gates (`FailOnNull`, `RemoveMemberOnNull`, `SynthesizeIfNull`) for the gate form above
