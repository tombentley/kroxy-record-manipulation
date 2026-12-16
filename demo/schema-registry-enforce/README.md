# demo/schema-registry-enforce

One-off demo: the `SchemaRegistryEnforce` step rejecting records whose values don't conform to a Confluent Schema
Registry schema, while conforming records and tombstones pass through.

## What this directory does

A self-contained, throwaway demonstration — not a build module of the reactor, not published, not usable as a
template for production. It stands up a real KRaft broker and a real Schema Registry in podman, an in-process
Kroxylicious proxy on the host, and a client producing through the proxy, then prints accept/reject per record.

## Public API

**None.** Nothing here is an API, nothing is linked against, and the scripts deliberately hard-wire a demo topology
(localhost ports, a single virtual cluster, a single `RecordManipulation` filter with one step and one service).

## Requirements

Demonstrates, end to end, the enforcement path:

| ID | What it demonstrates | Evidence |
|---|---|---|
| UC-3 / FR-SR-01…03 | Framed, schema-conformant records are accepted; unframed and non-conformant payloads are rejected with `INVALID_RECORD` naming the guilty step | `run-demo.sh` (expected output documented in the script) |
| FR-SR-02 | Tombstone (absent value) passes per `onAbsentMember: skip` | `DemoClient.java` |
| FR-ERR-03 | `onError: respond` short-circuits; guilty partition carries `INVALID_RECORD` | `proxy-config.yaml`, `DemoClient.java` |
| FR-SR-04 | `SchemaRegistryClientFactory` as a named service | `proxy-config.yaml` |

*Corrected wordings:* none.

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface:

| Threat | Mitigation |
|---|---|
| Local ports (9092/8081/9199) hold an unauthenticated broker/registry/proxy reachable by anything on the host network | **No mitigation** by design — everything is bound to localhost; do not expose these ports, do not reuse the topology; `teardown.sh` must be run to remove containers |
| Demo proxy accepting any local connection without authentication | **No mitigation** — the demo trusts every local connection completely; nothing is hardened because nothing is meant to be long-lived |
| Anyone "reusing" the YAML/scripts as a production template | Hand-wired demo topology (single cluster, single step, inline credentials model); documented as untrusted template material in this README and inline in `proxy-config.yaml` |
| `_schemas` topic auto-created as `cleanup.policy=delete` breaking registry start | Script pre-creates it with `compact` — bypass is deliberate and scripted, not a tolerance of the default |
| Port 9093 occupied on the author's machine leading to confusing binds | Proxy uses 9199 and says so in the config comments; `nodeIdRanges` correctly belongs to the operator CR, not the proxy config |
| Registry requiring credentials here / not reflecting production auth | **No credentials anywhere in the demo** — HTTP Basic with no auth server; the production auth surface is documented in the operator reference instead |

**Not a boundary:** the demo client hand-frames values (magic byte + BE int32 id + payload) on purpose — so that
records which would never arrive from a conformant client reach the proxy. This is necessary to exercise the reject
path and is documented as intentional, not a vulnerability.
**Not a boundary:** this demo pins `kroxylicious-runtime` **0.25.1** to match the project's `kroxylicious.version`
pin — as the record model is internal and unstable, mixing versions is how you get `Unknown plugin instance` at startup.

## Architecture and decisions

- **Client hand-frames.** Without it, a serialiser would silently produce *conformant* frames and the demo would
  demonstrate nothing.
- **Standalone classpath build.** `pom.xml` is not a module of the parent reactor; it builds just enough
  classpath (proxy + manipulation plugin jars from `~/.m2`) to run the proxy in-process on the host.
- **`DemoProxy.java` launcher** — Kroxylicious does not publish a runnable app for this version, so the demo
  launches the proxy from a minimal `main`.
- **Documented gotchas** (see `run-demo.sh` and the comments in the YAML): `_schemas` compact policy, port
  9093 occupied on the author's machine (hence 9199), `nodeIdRanges` belongs to an operator CR not the proxy config,
  `startup()` never completes in this launcher shape (wait on the port, not a log line).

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

## Testing

Manual. The demo is verified by running it; CI does not run podman. The rejection semantics it exercises are
covered continuously by `manipulation-it`'s `SchemaRegistryEnforceIT` instead.

## See also

- [docs/operator-reference.adoc](../../docs/operator-reference.adoc) — the operator's reference
- `manipulation-schema-registry` — the plugin and service factory this demo exercises
