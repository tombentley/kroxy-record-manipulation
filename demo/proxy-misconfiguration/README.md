# demo/proxy-misconfiguration

Guided, interactive walkthrough: **when, and how loudly, the proxy tells you the configuration is wrong** —
which mistakes die at startup, what record-time failure modes remain after startup succeeds, and how the
failure surfaces (exit code, log line, client exception).

Run everything below from the repository root. You need: podman, curl, jq, JDK 21+, Maven — and
`mvn install -DskipTests` once in the repository root. Parts A and C need no registry; Part B does.

## What you'll see

- That configuration mistakes are a **startup** problem, each with a distinct, greppable error naming the
  offender (the plugin, the key, the entry, the check).
- That startup success does **not** mean records will flow: a registry outage or an unknown schema id is a
  *record-time* failure — and the two are different beasts (`UNKNOWN_SERVER_ERROR`, retriable, vs
  `INVALID_RECORD`, permanent).
- How to read `demo/rig/work/proxy.log` like an operator — and what the producer observes in each case.

## Public API

**None.** Hard-wired demo topology; the configurations under `broken/` are deliberately invalid and exist to
be rejected.

## Requirements

This demo owns no requirements; it demonstrates the failure-detection contract:

| ID | What it demonstrates | Evidence |
|---|---|---|
| — | Unknown plugin names fail startup, naming the step | Part A1; `broken/unknown-plugin.yaml` |
| — | Unknown/stale config keys fail startup, naming the key; never silently ignored | Part A2, A5; `broken/unknown-config-key.yaml`, `broken/stale-on-absent-member.yaml` |
| — | A missing required key (`minMatches`) fails startup naming the entry | Part A3; `broken/missing-min-matches.yaml` |
| — | Check compilation happens at startup, not mid-traffic | Part A4; `broken/cel-syntax-error.yaml` |
| FR-ERR-03 | `onError: respond` short-circuits; temporary failures → retriable `UNKNOWN_SERVER_ERROR`, permanent → `INVALID_RECORD`; broker never sees rejected records | Part B; `demo/schema-registry-validate/proxy-config.yaml` |
| — | A framed config without its resolving step starts cleanly, then fails every framed record at record time with `INVALID_RECORD` naming the missing step | Part B4; `broken/missing-schema-resolution.yaml` |

## Threat model

This is a demo rig, not a deployment — it **is** the threat surface. **Trusted:** the Proxy User running it,
the proxy runtime, and every plugin on its classpath. **Untrusted:** the broker, the registry, the record
bytes, and — uniquely here — *the configuration itself is expected to be hostile* (that's the point).

| Threat | Mitigation |
|---|---|
| Local ports (9092/8080/8081/9199) unauthenticated broker/registry/proxy reachable from the host network | **No mitigation** by design — localhost only; `demo/rig/down.sh` removes the containers |
| Anyone copying a `broken/` config into production | Each file says `Deliberately broken demo config` in its header; none of them is a deployment shape; the failure mode is the feature |
| Registry outage (Part B) — records stuck | `retries: 0` and a 15 s timeout keep the demo fast and the failure visible; producers block/retry rather than silently drop |
| Operator pasting the wrong ACCEPTED output for Part B | Part B tells you exactly which exception to expect in each sub-case |

**Not a boundary:** Part B restarts a registry whose storage is in-memory H2 — the schema registry **loses
its data on restart** in this demo. That is a property of the demo rig, not of Apicurio in general (use
`kafkasql` storage for durability) and not of Confluent Schema Registry (its data lives on the broker's
`_schemas` topic and survives). Part B makes this asymmetry visible on purpose.

## Architecture and decisions

- **Fail fast at startup, fail closed at record time, never silently ignore either.** Startup rejection
  covers plugin instantiation, config binding (unknown keys, missing required keys), and check compilation.
  Whatever survives startup can only fail *per record*, and that failure fails the partition fail-closed.
- **`up.sh` treats "proxy died during startup" as a first-class outcome** — it watches the proxy PID,
  dumps the log tail, and exits 1. That is the mechanism Part A uses; there is no special harness.
- **Startup order is observable**: invalid configs that need a registry (Part A5) start the registry first —
  the proxy then dies, which is itself informative.
- **`onError: respond` maps permanent → `INVALID_RECORD` (a.k.a. `InvalidRecordException`), temporary →
  `UNKNOWN_SERVER_ERROR` (retriable).** Part B exercises both against the same flagship config.

## Using it — the walkthrough

### Part A — configuration mistakes that die at startup

For each case: run `up.sh`, observe it exit 1, read the log tail it prints. None of Part A needs the
registry (A5 starts one anyway, to show ordering).

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/unknown-plugin.yaml; echo "exit=$?"
```

1. **Unknown plugin** (`unknown-plugin.yaml`) — the step names `JsonDomainValidat`. Startup fails; the log
   names the unknown plugin. Nothing is produced; nothing reaches the broker. `up.sh` exits 1.

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/unknown-config-key.yaml; echo "exit=$?"
```

2. **Unknown config key** (`unknown-config-key.yaml`) — `minMatch` for `minMatches`. Startup fails; the log
   names the unknown key. Same shape of failure for a *stale* key carried forward from an older config —
   try A5 to see `onAbsentMember` named.

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/missing-min-matches.yaml; echo "exit=$?"
```

3. **Missing required key** (`missing-min-matches.yaml`) — forgetting `minMatches` is the canonical authoring
   mistake; the entry is rejected at binding, naming the entry's path.

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/cel-syntax-error.yaml; echo "exit=$?"
```

4. **CEL syntax error** (`cel-syntax-error.yaml`) — checks are compiled at plugin initialisation; the proxy
   never reaches "waiting for port"; the log carries a compilation error naming the validation entry.

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/stale-on-absent-member.yaml; echo "exit=$?"
```

5. **Stale key from the retired era** (`stale-on-absent-member.yaml`) — `onAbsentMember` on
   `SchemaValidation`. The rig starts the registry first (this config references `__REGISTRY_URL__`),
   then the proxy dies at binding naming the key — watch the startup order in the output.

In all five cases the last lines of `demo/rig/work/proxy.log` are the evidence; `up.sh` already printed
them. Grep it yourself:

```shell
grep -iE 'exception|unrecogniz|unknown|invalid|fail' demo/rig/work/proxy.log | tail -10
```

### Part B — record-time failures: temporary vs permanent

Part A was all startup. Now start the rig healthy, with the flagship schema-registry configuration:

```shell
demo/rig/down.sh          # removes anything from Part A
demo/rig/up.sh --registry apicurio --config demo/schema-registry-validate/proxy-config.yaml
source demo/rig/work/registry.env
AVRO_ID=$(demo/rig/register-schema.sh orders-avro-value AVRO demo/schema-registry-validate/schemas/order.avsc)
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-valid.json > /tmp/order.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-1 --schema-id "$AVRO_ID" --value-file /tmp/order.bin
```

```text
ACCEPTED partition=0 offset=…
```

**B1 — the registry goes away** (temporary failure). Use a schema id the proxy has never seen, so the
lookup actually consults the registry:

```shell
podman stop demo-registry
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-2 --schema-id 999 --value-file /tmp/order.bin
```

```text
REJECTED UnknownServerException: …
```

The proxy answered every partition with `UNKNOWN_SERVER_ERROR` — retriable, and the broker never saw the
request. (With `retries` > 0 the client would retry; a registry that comes back within the retry window
recovers by itself.)

**Caching wrinkle — worth feeling once.** Produce with `AVRO_ID` *while the registry is down*:

```shell
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-2b --schema-id "$AVRO_ID" --value-file /tmp/order.bin
```

Still `ACCEPTED` — the proxy caches positive id lookups for the life of the process; it never consulted
the registry. Restart the proxy (`demo/rig/down.sh && demo/rig/up.sh --registry apicurio --config demo/schema-registry-validate/proxy-config.yaml`)
and the same command now fails with `UnknownServerException` — the cache lives in the proxy, not the broker.
Bring the registry back first (`podman start demo-registry`) if you want the proxy to come up healthy
(it does not need the registry to start — only record-time lookups do).

**B2 — an id nobody registered** (permanent failure):

```shell
podman start demo-registry
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-3 --schema-id 999 --value-file /tmp/order.bin
```

```text
REJECTED InvalidRecordException: …
```

Permanent, fail-closed — and negative-cached: run it again and it fails instantly without the registry
being consulted. (If you restarted the proxy during B1's wrinkle, `AVRO_ID` is now unregistered too — the
fresh registry lost it — so `AVRO_ID` fails the same way. The registry's data does not survive its own
restart in this demo; see the threat model note.)

**B3 — recover**: re-register against the (empty) registry, take the id it hands you, and produce:

```shell
AVRO_ID=$(demo/rig/register-schema.sh orders-avro-value AVRO demo/schema-registry-validate/schemas/order.avsc)
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-5 --schema-id "$AVRO_ID" --value-file /tmp/order.bin
```

```text
ACCEPTED partition=0 offset=…
```

**B4 — a framed config without its resolving step.** The fifth case is not a startup failure — it is the one
that *looks* healthy until traffic arrives. A framed pipeline whose resolving step was forgotten starts
cleanly (plugin names, keys and schemas all valid), and then fails **every** framed record at record
time with `INVALID_RECORD` — the failure message names the missing step:

```shell
demo/rig/down.sh          # removes anything from Part B
demo/rig/up.sh --registry apicurio --config demo/proxy-misconfiguration/broken/missing-schema-resolution.yaml
demo/rig/record encode-avro --schema demo/schema-registry-validate/schemas/order.avsc \
  --value-json demo/schema-registry-validate/records/order-valid.json > /tmp/order.bin
demo/rig/record send --bootstrap localhost:9199 --topic orders --key rec-resolution --schema-id "$AVRO_ID" --value-file /tmp/order.bin
```

```text
REJECTED InvalidRecordException: … resolving step … SchemaResolution …
```

The binding-time cross-check (refusing a framed config without a resolving step at startup) is a deliberate
follow-up; fail-closed at record time is the honest interim (ADR 0027). Fix forward by adding the
`SchemaResolution` and `ReadAvro` steps back — the flagship `proxy-config.yaml` is the worked example.

### Part C — fix forward

Pick any broken config from Part A, fix it, and watch the proxy come up healthy. The shortest loop is A3
(`missing-min-matches.yaml`): add `minMatches: 1` under the entry, then

```shell
demo/rig/up.sh --config demo/proxy-misconfiguration/broken/missing-min-matches.yaml
```

and produce an order missing its postcode (`demo/json-domain-validation/records/order-no-postcode.json`) — the
proxy starts cleanly and *the record* (not the config) is what fails now. That's the whole contract in one
edit: configuration mistakes die at startup; record-shaped problems die at record time; neither is silent.

Off-script ideas: `--timeout` the wait on an obviously-doomed config; watch `podman logs demo-registry`
while Part B runs; move `onError: { policy: respond }` to `fail` and watch the connection drop instead of
the partition error; set `negativeCacheTtl: 0s` on the `registry` service and watch B2 consult the
registry every time.

## See also

- [Proxy User reference](../../manipulation-docs/proxy-user-reference.adoc) — what is validated at startup, failure
  semantics (`respond`/`fail`/`drop`/`passthrough`), and the Apicurio notes
- `demo/schema-registry-validate` — the flagship scenario Part B builds on
- `demo/json-domain-validation` — where the `minMatches` rule Part A3 abuses is explained properly
- `demo/rig` — the shared Kafka/registry/proxy infrastructure
