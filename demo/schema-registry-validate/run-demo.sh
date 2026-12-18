#!/bin/bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# One-off demo: kroxylicious SchemaRegistryValidate rejecting non-conforming records, tombstones passing.
# Requires: podman, java 21, mvn, curl, jq. Builds the proxy classpath from the local repo.
set -euo pipefail
cd "$(dirname "$0")"
DEMO_DIR=$PWD
KAFKA_IMAGE=docker.io/apache/kafka:latest
SR_IMAGE=docker.io/confluentinc/cp-schema-registry:latest

log() { printf '\n=== %s\n' "$*"; }

log "starting Kafka (the Kafka quickstart container, host network so localhost:9092 works everywhere)"
podman rm -f demo-kafka >/dev/null 2>&1 || true
podman run -d --name demo-kafka --network host "$KAFKA_IMAGE" >/dev/null
for i in $(seq 1 60); do
    if podman exec demo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then break; fi
    sleep 2
done
podman exec demo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic orders --partitions 1 --replication-factor 1
# pre-create SR's internal topic compacted; broker auto-creation would give it cleanup.policy=delete
podman exec demo-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic _schemas --partitions 1 --replication-factor 1
# --create --config doesn't stick on this broker image; enforce compact explicitly
podman exec demo-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name _schemas --add-config cleanup.policy=compact

log "starting Confluent Schema Registry on localhost:8081"
podman rm -f demo-sr >/dev/null 2>&1 || true
podman run -d --name demo-sr --network host -e SCHEMA_REGISTRY_HOST_NAME=localhost \
    -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://localhost:9092 "$SR_IMAGE" >/dev/null
for i in $(seq 1 90); do
    if curl -sf http://localhost:8081/subjects >/dev/null 2>&1; then break; fi
    sleep 2
done
curl -sf http://localhost:8081/subjects >/dev/null

log "registering Avro and JSON schemas (subjects orders-avro-value / orders-json-value)"
AVRO_ID=$(curl -sf -X POST http://localhost:8081/subjects/orders-avro-value/versions \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    -d "$(jq -Rs '{schemaType:"AVRO", schema: .}' order.avsc)" | jq .id)
JSON_ID=$(curl -sf -X POST http://localhost:8081/subjects/orders-json-value/versions \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    -d "$(jq -Rs '{schemaType:"JSON", schema: .}' order.schema.json)" | jq .id)
echo "AVRO schema id (subject orders-avro-value): $AVRO_ID"
echo "JSON schema id (subject orders-json-value): $JSON_ID"
echo "note: validation is by schema id, not subject; subjects are just for realism"

log "building proxy classpath"
mvn -q -B -f pom.xml dependency:build-classpath -Dmdep.outputFile=cp.txt
CP=$(cat cp.txt)
mkdir -p classes
javac -cp "$CP" -d classes DemoProxy.java DemoClient.java

log "starting demo proxy on localhost:9199 (targeting Kafka on localhost:9092)"
pkill -f 'DemoProxy proxy-config.yaml' >/dev/null 2>&1 || true
nohup java -cp "classes:$CP" DemoProxy proxy-config.yaml > proxy.log 2>&1 &
echo $! > proxy.pid
for i in $(seq 1 60); do
    if (exec 3<>/dev/tcp/127.0.0.1/9199) 2>/dev/null; then exec 3>&- 3<&-; break; fi
    sleep 1
done
(exec 3<>/dev/tcp/127.0.0.1/9199) 2>/dev/null

log "producing to the proxy (localhost:9199)"
java -cp "classes:$CP" DemoClient localhost:9199 "$AVRO_ID" "$JSON_ID" order.avsc

log "records in topic orders (read directly from the broker, bypassing the proxy)"
podman exec demo-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --timeout-ms 5000 2>/dev/null | cat -v || true

log "done. proxy.log has proxy-side logs; ./teardown.sh removes containers and stops the proxy"
