# One-off demo: SchemaRegistryEnforce

Shows the `SchemaRegistryEnforce` manipulation step rejecting records whose values
don't conform to a Confluent Schema Registry schema, while conforming records and
tombstones pass through.

## What it runs

- `apache/kafka` KRaft broker in podman, host network, `localhost:9092`
- `confluentinc/cp-schema-registry` in podman, host network, `localhost:8081`
- kroxylicious proxy on the host, `localhost:9199`, classpath built from the local
  Maven repo (kroxylicious-runtime 0.25.1 + the manipulation plugin jars)
- Schemas registered under subjects `orders-avro-value` (AVRO) and `orders-json-value` (JSON)
- A Java client produces through the proxy and prints accept/reject per record

The client hand-frames values (magic byte `0x00` + big-endian schema id + payload) so
records reach the proxy without any client-side serializer masking the result. This is
necessary to demonstrate the case where the records are not schema-valid.

## Layout

- `proxy-config.yaml` — proxy config: single virtual cluster, `RecordManipulation`
  filter with a `SchemaRegistryEnforce` step on the value, `onError: respond`
- `DemoProxy.java` — minimal launcher (kroxylicious-app is not published for 0.25.1)
- `DemoClient.java` — produce attempts through the proxy
- `order.avsc`, `order.schema.json` — the two schemas
- `pom.xml` — standalone build for the classpath; not a module of the parent reactor
- `run-demo.sh` — full cycle: containers, topic, schema registration, proxy, client
- `teardown.sh` — stop proxy, remove containers

## Gotchas baked into the scripts

- The broker auto-creates `_schemas` with `cleanup.policy=delete`, which makes the
  registry refuse to start. The script pre-creates it and flips it to `compact`.
- `SchemaRegistryClientFactory` in `proxy-config.yaml` points at `http://localhost:8081`.
- `nodeIdRanges` belongs to the operator CR, not the proxy config; the proxy config
  rejects unknown keys at startup.
- `startup()` on the proxy's returned future never completes in this launcher shape;
  the script waits for the port to accept connections, not for a log line.
- Ports: 9092 (broker), 8081 (registry), 9199 (proxy). Another process on the host
  held 9093 at the time of writing, so the proxy uses 9199.

## Run it

    mvn install -DskipTests   # in the repo root, so the plugin jars are in ~/.m2
    ./run-demo.sh
    ./teardown.sh             # when done

Expected client output: the conforming Avro and JSON records are accepted, the
truncated Avro payload, the JSON `amount` as a string, and the unframed payload are
rejected with `INVALID_RECORD` naming the failing step, and the tombstone is accepted.
The console consumer at the end shows only the three accepted records in `orders`.
