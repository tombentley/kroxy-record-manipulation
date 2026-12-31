# demo/rig

The shared infrastructure every demo under `demo/` runs on: a real KRaft broker, a real schema registry
(Apicurio by default, Confluent Schema Registry optionally), and the Record Manipulation proxy — all on
localhost, driven by two shell scripts and one tiny Java record tool.

Not a module of the reactor; not published; the scripts deliberately hard-wire a demo topology (localhost
ports, one virtual cluster, single manipulation). Do not reuse it as a deployment.

## Public API

**None.** Nothing here is an API; the scripts and the two Java sources are demo scaffolding. If you are
looking for the configuration contract, see the Proxy User reference (see *See also*).

## Requirements

This directory owns no requirements; it provides what the scenarios demonstrate with:

| ID | What it provides | Evidence |
|---|---|---|
| — | A one-command local world (broker, registry, proxy) any scenario can target | `up.sh`, `down.sh` |
| — | A registry choice: Apicurio (`--registry apicurio`, default) or Confluent (`--registry confluent`) | `up.sh` |
| — | A SASL_PLAINTEXT listener (`:9093`, SCRAM-SHA-512) with two dummy users (`analytics`, `fraud-investigator`), bootstrapped idempotently on every `up.sh` run | `up.sh`, `lib.sh` |
| — | Faithful production of framed/tombstone/non-conformant records, Avro encoding, framed-Avro consuming/decoding, and framed-JSON consuming (the registry's `schemaType` decides the decode; pretty-printed as JSON) (including SASL clients) | `record` (SendRecord) |
| — | One-call schema registration printing the id for shell capture | `register-schema.sh` |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the registry, the record
bytes, and the scenario configurations handed to the proxy (some are deliberately hostile).

| Threat | Mitigation |
|---|---|
| Local ports (9092/9093/9094/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — everything binds localhost; do not expose these ports, do not reuse the topology; `down.sh` removes the containers. (9093 is the SASL_PLAINTEXT listener — authenticated, but with the dummy users below; 9094 is the internal KRaft controller, not a client listener) |
| Demo SCRAM-SHA-512 credentials (`analytics` / `fraud-investigator`) committed to this repository | **No mitigation** by design — they exist so the avro-redaction scenario can show subject-targeted redaction against a throwaway localhost broker. They are not secrets, are worthless anywhere else, and must never be reused; rotating them means editing `lib.sh` and recreating the broker |
| Proxy accepting any local connection without authentication | **No mitigation** — the demo trusts every local connection; nothing is hardened because nothing is meant to be long-lived |
| Anyone "reusing" the scripts/configs as a production template | Hand-wired topology, throwaway dummy credentials (see above); documented as untrusted template material here and in every scenario README |
| Apicurio default storage (in-memory H2) loses every schema when its process exits | Accepted for the demo — registration is part of every walkthrough; noted in the scenarios; use `kafkasql` storage if persistence is wanted |
| Registry/proxy logging payload bytes | Bounded, escaped problem messages by construction (see the reference's failure-message rules); the demo still treats logs as sensitive |

**Not a boundary:** `up.sh` reuses already-running containers by default; `--fresh` recreates them.
Switching `--registry` while a registry is already running requires `down.sh` (or `--fresh`) — the rig
will not adopt a Confluent registry when you asked for Apicurio. Likewise, a broker container created
before the SASL_PLAINTEXT listener existed is rejected loudly (`down.sh` or `--fresh` recreates it) —
the rig will not silently reuse a broker that would refuse every SASL client.
**Not a boundary:** the demo pins `kroxylicious-*` artifacts to **0.25.1** in `pom.xml` to match the project's
`kroxylicious.version` pin — mixing versions is how you get `Unknown plugin instance` at startup.

## Architecture and decisions

- **Two scripts, one wrapper, one registrar.** `up.sh` builds the classpath from `~/.m2` (via `pom.xml`;
  run `mvn install -DskipTests` in the repo root first), (re)creates only what's missing, and starts the
  proxy with the scenario's config. `down.sh` stops the proxy and removes the containers. `record` wraps
  the SendRecord tool; `register-schema.sh` wraps the registry REST call.
- **SendRecord is the only client-side Java.** The stock console producer cannot emit true tombstones, and
  pre-crafted binary frames have no CLI path; the pre-canned Avro fixtures need a real encoder. Framed Avro
  and framed JSON also have no CLI decode path the walkthroughs can use, so the same tool carries `consume`
  (from-earliest, schema-by-id off the registry — framed JSON members, `schemaType: JSON` in the registry
  response, are pretty-printed as JSON; AVRO members decode against the registered AVRO schema as before)
  and `decode-avro` (offline, for the fixtures). Everything else — producing unframed bytes and the registry
  REST API — is CLI (`podman exec`, `curl`, `jq`).
- **A SASL_PLAINTEXT listener on `:9093`, next to the PLAINTEXT one on `:9092`.** The apache/kafka image's
  built-in default binds the KRaft controller on `:9093`, so the rig passes an explicit listener config and
  moves the controller to `:9094` (internal; not a client listener). The SASL listener speaks SCRAM-SHA-512;
  the two dummy users (`analytics`, `fraud-investigator` — password == username) are re-applied on every
  `up.sh` run with `kafka-configs --alter --entity-type users` over the unauthenticated PLAINTEXT port
  (idempotent; the broker stays the only stateful party). The broker itself gets a generated
  `work/kafka_server_jaas.conf` (dummy entry, mounted read-only): the apache/kafka image's configure
  script refuses to start an SASL listener without `KAFKA_OPTS` naming a JAAS file, and the entry is a
  formality — SCRAM servers authenticate against broker metadata, and the inter-broker listener is
  PLAINTEXT, so nothing ever reads those credentials. Clients still need no JAAS files; they opt in
  with `--sasl-mechanism SCRAM-SHA-512 --sasl-jaas-config 'org.apache.kafka.common.security.scram.ScramLoginModule required username="..." password="...";'` on `record send`/`record consume`.
- **The proxy logs WARN+ to stdout** via `log4j2.xml` in this directory (captured in `work/proxy.log`).
  Kroxylicious's own default logging is ERROR-only, which would hide the per-failure `Manipulation failed`
  lines the walkthroughs point at. The demo root logger is WARN, deliberately minimal — not a template for
  a real logging setup.
- **`__REGISTRY_URL__` placeholder in scenario configs.** `up.sh` substitutes the selected registry's base
  URL (`http://localhost:8080/apis/ccompat/v7` for Apicurio — the 4-byte CONFLUENT_PAYLOAD framing the
  proxy speaks unchanged — or `http://localhost:8081` for Confluent) into a resolved copy in `work/`. One
  config per scenario; the registry is chosen at launch, not baked into files.
- **The proxy launcher (`proxy/DemoProxy.java`) is minimal** — Kroxylicious publishes no runnable
  distribution at this version; the two files are the whole application.
- **Localhost-only, fixed ports** (Kafka 9092 PLAINTEXT, 9093 SASL_PLAINTEXT, controller 9094, Apicurio
  8080, Confluent SR 8081, proxy 9199) — a deliberate simplification for a single-developer rig. Containers
  run with `--network host` by default; images and the network mode are overridable via
  `KAFKA_IMAGE`/`APICURIO_IMAGE`/`CONFLUENT_IMAGE` and `RIG_NETWORK_MODE` for what-if experiments. In an
  osbx sandbox (whose pasta network namespace cannot reach host-bound ports) export
  `RIG_NETWORK_MODE=container:<the-sandbox-container>` first: the rig's containers then share the sandbox's
  own netns and localhost works everywhere again. A broker already running under a different network mode
  is rejected loudly (`down.sh` or `--fresh` recreates it).
- **Work files are disposable.** `work/` (classpath, compiled classes, resolved config, `proxy.log`,
  `registry.env`, the generated broker JAAS) is git-ignored; `rm -rf demo/rig/work` resets it.

## Using it

```shell
mvn install -DskipTests          # once, in the repo root
demo/rig/up.sh --config demo/schema-registry-validate/proxy-config.yaml   # + a registry, because this config asks for one
demo/rig/down.sh                                                        # when done
```

On success `up.sh` prints a numbered `Next:` block: `source demo/rig/work/registry.env` first (when the
config needs a registry — the walkthroughs use `$REGISTRY_URL`), then the walkthrough itself
(`<scenario>/README.md`), then the teardown command.

Layout: `up.sh` · `down.sh` · `lib.sh` · `record` · `register-schema.sh` · `proxy/DemoProxy.java` ·
`send/SendRecord.java` · `pom.xml` · `log4j2.xml` · `.gitignore`.

The scenarios document themselves — start with `demo/README.md`.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — configuration surface, failure semantics,
  startup validation, and the Apicurio/ccompat notes
- `demo/README.md` — the index of scenarios and how to write a new one
- `manipulation-it` — what the project's own integration tests verify, in case you want the non-demo proof
