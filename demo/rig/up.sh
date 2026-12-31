#!/bin/bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Demo rig: stand up Kafka (PLAINTEXT on :9092, SCRAM-SHA-512 SASL_PLAINTEXT on :9093; the KRaft
# controller moves to :9094) (+ schema registry, if the config wants one) + the demo proxy, on localhost.
# Two dummy SCRAM users ('analytics', 'fraud-investigator') are bootstrapped into the broker on every run.
#
#   up.sh [--registry apicurio|confluent] [--config PATH] [--timeout SECONDS]
#
#   --registry       Which registry to start (default: apicurio). Only started when the resolved proxy
#                    config contains the __REGISTRY_URL__ placeholder, or --with-registry is given.
#   --config         Proxy configuration file. Relative paths resolve against the directory you ran this
#                    from (the walkthroughs run from the repository root). A __REGISTRY_URL__ token in
#                    the file is replaced with the registry base URL before launch. No --config starts
#                    just the broker (+ registry with --with-registry).
#   --with-registry  Start the registry even without --config (e.g. for poke-around with curl/jq).
#   --fresh          Remove and recreate the Kafka and registry containers (a clean slate — the default
#                    reuses running containers, so schemas and topics survive a proxy restart).
#   --timeout        Seconds to wait for the proxy port before giving up (default: 90).
#
# Everything is bound to localhost; containers are named demo-kafka / demo-registry and are
# removed by down.sh. Requires: podman, curl, jq, JDK 21+, Maven, and the reactor installed
# (mvn install -DskipTests in the repo root) so the plugin jars are in ~/.m2.
set -euo pipefail
INVOKE_DIR=$PWD   # the caller's cwd — --config paths resolve against this, not against demo/rig/
cd "$(dirname "$0")"
RIG_DIR=$PWD
WORK="$RIG_DIR/work"
. "$RIG_DIR/lib.sh"
DEMO_ROOT=$(dirname "$RIG_DIR")   # the demo/ directory; RIG_DIR is demo/rig/

# print_next_steps — the one thing every demo run should tell the user, so a working rig
# doesn't leave them staring at a prompt wondering where the walkthrough went.
print_next_steps() {
    echo
    local n=0
    local readme=""
    if [ -n "$CONFIG" ]; then
        readme="$(dirname "$CONFIG")/README.md"
    fi
    if [ -z "$readme" ] || [ ! -f "$readme" ]; then
        readme="$DEMO_ROOT/README.md"   # no README next to the config — point at the index instead
    fi
    case "$readme" in
        "$INVOKE_DIR"/*) readme="${readme#"$INVOKE_DIR"/}" ;;   # spell it relative to the caller, like the docs
    esac
    local registry_env="$WORK/registry.env"
    case "$registry_env" in
        "$INVOKE_DIR"/*) registry_env="${registry_env#"$INVOKE_DIR"/}" ;;
    esac
    printf '    Next:\n'
    if [ "$NEEDS_REGISTRY" = 1 ]; then
        n=$((n+1))
        printf '      %d. source %s   # exports $REGISTRY_URL (%s)\n' "$n" "$registry_env" "$REGISTRY_URL"
    fi
    n=$((n+1))
    if [ -n "$CONFIG" ]; then
        printf '      %d. read %s — the walkthrough for this config\n' "$n" "$readme"
    else
        printf '      %d. read %s — the scenario index; each scenario is self-describing\n' "$n" "$readme"
    fi
    printf '    tear down with demo/rig/down.sh when you are done.\n'
}

REGISTRY=apicurio
CONFIG=""
TIMEOUT=90
WITH_REGISTRY=0
FRESH=0
while [ $# -gt 0 ]; do
    case "$1" in
        --registry)      REGISTRY="${2:?--registry needs a value}"; shift 2 ;;
        --config)        CONFIG="${2:?--config needs a value}";     shift 2 ;;
        --timeout)       TIMEOUT="${2:?--timeout needs a value}";   shift 2 ;;
        --with-registry) WITH_REGISTRY=1;                           shift   ;;
        --fresh)         FRESH=1;                                   shift   ;;
        -h|--help)       sed -n '2,27p' "$0"; exit 0 ;;   # header comment block above
        *) fail "unknown argument: $1 (try --help)" ;;
    esac
done
case "$REGISTRY" in apicurio|confluent) ;; *) fail "--registry must be apicurio or confluent" ;; esac
mkdir -p "$WORK"

if [ -n "$CONFIG" ]; then
    case "$CONFIG" in
        /*) ;;                                     # absolute path — fine as given
        *)  CONFIG="$INVOKE_DIR/$CONFIG" ;;        # relative to where the user ran this, not to demo/rig/
    esac
    [ -f "$CONFIG" ] || fail "config not found: $CONFIG"
    CONFIG=$(realpath "$CONFIG")
fi

# --- 1. classpath + demo tools -------------------------------------------------
log "building the demo classpath from ~/.m2 (run 'mvn install -DskipTests' in the repo root first)"
mvn -q -B -f "$RIG_DIR/pom.xml" dependency:build-classpath -Dmdep.outputFile="$WORK/cp.txt"
CP=$(cat "$WORK/cp.txt")
mkdir -p "$WORK/classes"
javac -proc:none -nowarn -cp "$CP" -d "$WORK/classes" "$RIG_DIR/proxy/DemoProxy.java" "$RIG_DIR/send/SendRecord.java"
note "proxy launcher and record tool compiled into demo/rig/work/classes"

# --- 2. Kafka ------------------------------------------------------------------
if [ "$FRESH" = 1 ]; then
    podman rm -f "$DEMO_KAFKA" >/dev/null 2>&1 || true
fi
if kafka_ready >/dev/null 2>&1; then
    log "Kafka already running; reusing (schemas/topics survive a proxy restart; --fresh for a clean slate)"
    if ! kafka_sasl_listener_configured; then
        fail "the running '$DEMO_KAFKA' container has no SASL_PLAINTEXT listener (it predates it).
       The avro-redaction scenario needs :${KAFKA_SASL_PORT}. Run demo/rig/down.sh (or pass --fresh) and bring the rig up again."
    fi
    if ! kafka_network_mode_matches; then
        fail "the running '$DEMO_KAFKA' container was started with network mode '$(podman inspect -f '{{.HostConfig.NetworkMode}}' "$DEMO_KAFKA")',
       but RIG_NETWORK_MODE is '$RIG_NETWORK_MODE' — its ports are bound in another network namespace.
       Run demo/rig/down.sh (or pass --fresh) and bring the rig up again."
    fi
else
    log "starting Kafka ($KAFKA_IMAGE, network mode '$RIG_NETWORK_MODE')"
    podman rm -f "$DEMO_KAFKA" >/dev/null 2>&1 || true
    # Explicit env config: overriding any of it means the image's built-in server.properties is not used,
    # so every required setting is spelled out. The image's default controller listener is :9093, so the
    # KRaft controller moves to :9094 to leave :9093 for SASL_PLAINTEXT. CLUSTER_ID is left to the image's
    # built-in default. PLAINTEXT (localhost:9092) stays unauthenticated; SASL_PLAINTEXT (localhost:9093)
    # speaks SCRAM-SHA-512 with the two dummy demo users bootstrapped below.
    #
    # The image's /etc/kafka/docker/configure runs under `set -o nounset` and demands KAFKA_OPTS as soon
    # as an advertised listener is SASL (missing, it dies with the cryptic '!1: unbound variable'); it
    # must point at a JAAS file with a KafkaServer entry, or the SASL listener cannot start. The entry is
    # a formality for SCRAM: the server authenticates clients against broker metadata (the users
    # bootstrapped below), and the inter-broker listener is PLAINTEXT, so the dummy username/password
    # below are used by no one. Clients need no JAAS — they pass sasl.jaas.config inline (see lib.sh).
    printf '%s\n' \
        'KafkaServer {' \
        '    org.apache.kafka.common.security.scram.ScramLoginModule required' \
        '    username="kafka-inter-broker"' \
        '    password="never-used-inter-broker-is-plaintext";' \
        '};' > "$WORK/kafka_server_jaas.conf"
    podman run -d --name "$DEMO_KAFKA" --network "$RIG_NETWORK_MODE" \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="PLAINTEXT://:${KAFKA_PORT},SASL_PLAINTEXT://:${KAFKA_SASL_PORT},CONTROLLER://:${KAFKA_CONTROLLER_PORT}" \
        -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:${KAFKA_PORT},SASL_PLAINTEXT://localhost:${KAFKA_SASL_PORT}" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT" \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:${KAFKA_CONTROLLER_PORT}" \
        -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
        -e KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-512 \
        -e KAFKA_OPTS="-Djava.security.auth.login.config=/etc/kafka/secrets/kafka_server_jaas.conf" \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
        -v "$WORK/kafka_server_jaas.conf:/etc/kafka/secrets/kafka_server_jaas.conf:ro" \
        "$KAFKA_IMAGE" >/dev/null
    wait_for "Kafka" 60 kafka_ready
fi
# Idempotent SCRAM user bootstrap: re-applying the same config rewrites the same dynamic config in the
# metadata log, so this is safe on every run (including against a reused container). Bootstrapped over the
# unauthenticated PLAINTEXT listener. Dummy credentials, committed to the repo on purpose.
for credential in "$DEMO_ANALYTICS_USER:$DEMO_ANALYTICS_PASSWORD" "$DEMO_FRAUD_INVESTIGATOR_USER:$DEMO_FRAUD_INVESTIGATOR_PASSWORD"; do
    user="${credential%%:*}"
    password="${credential#*:}"
    podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:${KAFKA_PORT} \
        --alter --entity-type users --entity-name "$user" --add-config "SCRAM-SHA-512=[password=$password]" >/dev/null \
        || fail "SCRAM user bootstrap failed for '$user'"
done
note "SCRAM-SHA-512 users '$DEMO_ANALYTICS_USER' and '$DEMO_FRAUD_INVESTIGATOR_USER' bootstrapped (PLAINTEXT bootstrap, SASL port :${KAFKA_SASL_PORT})"
podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:${KAFKA_PORT} \
    --create --if-not-exists --topic orders --partitions 1 --replication-factor 1
# the JSON-Schema sibling of orders — the flagship demo routes its JSON-Schema members here because a
# pipeline names one read step, and the AVRO and JSON readers cannot both read one member
podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:${KAFKA_PORT} \
    --create --if-not-exists --topic orders-json --partitions 1 --replication-factor 1
note "topic 'orders' and 'orders-json' ready"

# --- 3. registry (only if the config asks for one) ------------------------------
NEEDS_REGISTRY=0
if [ -n "$CONFIG" ] && grep -q '__REGISTRY_URL__' "$CONFIG"; then
    NEEDS_REGISTRY=1
fi
if [ "$WITH_REGISTRY" = 1 ]; then
    NEEDS_REGISTRY=1
fi
rm -f "$WORK/registry.env"
REGISTRY_URL=""
if [ "$FRESH" = 1 ]; then
    podman rm -f "$DEMO_REGISTRY" >/dev/null 2>&1 || true
fi
if [ "$NEEDS_REGISTRY" = 1 ]; then
    REGISTRY_URL=$(registry_url "$REGISTRY")
    if registry_ready "$REGISTRY" >/dev/null 2>&1; then
        log "the $REGISTRY registry is already running; reusing (--fresh for a clean slate)"
        printf 'export REGISTRY_URL=%s\nexport REGISTRY=%s\n' "$REGISTRY_URL" "$REGISTRY" > "$WORK/registry.env"
        note "registry ready at $REGISTRY_URL (written to demo/rig/work/registry.env)"
    else
        log "starting the $REGISTRY registry"
        podman rm -f "$DEMO_REGISTRY" >/dev/null 2>&1 || true
        if [ "$REGISTRY" = apicurio ]; then
            # Default storage is embedded H2 in memory — no external database, no extra Kafka topics.
            # Schemas vanish when the container is removed (or the registry process exits); use
            # kafkasql storage if you want them to survive.
            podman run -d --name "$DEMO_REGISTRY" --network "$RIG_NETWORK_MODE" "$APICURIO_IMAGE" >/dev/null
        else
            # The Confluent registry stores its data on the Kafka cluster (_schemas topic).
            podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:${KAFKA_PORT} \
                --create --if-not-exists --topic _schemas --partitions 1 --replication-factor 1
            podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:${KAFKA_PORT} \
                --alter --entity-type topics --entity-name _schemas --add-config cleanup.policy=compact
            podman run -d --name "$DEMO_REGISTRY" --network "$RIG_NETWORK_MODE" \
                -e SCHEMA_REGISTRY_HOST_NAME=localhost \
                -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://localhost:${KAFKA_PORT} \
                "$CONFLUENT_IMAGE" >/dev/null
        fi
        wait_for "$REGISTRY registry" 90 registry_ready "$REGISTRY"
        printf 'export REGISTRY_URL=%s\nexport REGISTRY=%s\n' "$REGISTRY_URL" "$REGISTRY" > "$WORK/registry.env"
        note "registry ready at $REGISTRY_URL (written to demo/rig/work/registry.env)"
    fi
else
    note "config does not reference __REGISTRY_URL__ — no registry started"
fi

# --- 4. proxy --------------------------------------------------------------------
if [ -z "$CONFIG" ]; then
    if [ "$NEEDS_REGISTRY" = 1 ]; then
        log "no --config given; broker and registry are up, proxy not started"
    else
        log "no --config given; broker is up, proxy not started"
    fi
    print_next_steps
    exit 0
fi

log "starting the demo proxy on localhost:${PROXY_PORT}"
RESOLVED="$WORK/proxy-config.resolved.yaml"
sed "s|__REGISTRY_URL__|$REGISTRY_URL|g" "$CONFIG" > "$RESOLVED"
pkill -f "DemoProxy " >/dev/null 2>&1 || true   # never leave an old proxy holding the port
sleep 1                                       # let the old JVM release 9199 before the new bind
rm -f "$WORK/proxy.pid"
nohup java -Dlog4j2.configurationFile="$RIG_DIR/log4j2.xml" -cp "$WORK/classes:$CP" DemoProxy "$RESOLVED" > "$WORK/proxy.log" 2>&1 &
echo $! > "$WORK/proxy.pid"

for ((i = 1; i <= TIMEOUT; i++)); do
    if (exec 3<>"/dev/tcp/127.0.0.1/${PROXY_PORT}") 2>/dev/null; then
        exec 3>&- 3<&-
        note "proxy ready on localhost:${PROXY_PORT} (log: demo/rig/work/proxy.log)"
        print_next_steps
        exit 0
    fi
    if ! proxy_alive "$WORK/proxy.pid"; then
        note "proxy exited during startup; last log lines:"
        tail -n 40 "$WORK/proxy.log" >&2 || true
        if grep -q 'plugin instance for name' "$WORK/proxy.log"; then
            note "hint: an unknown plugin name is called out above — either a typo in the config, or stale/missing plugin jars (run 'mvn install -DskipTests' in the repo root if you expected a built-in plugin)" >&2
        else
            note "if this failure was the point (e.g. a deliberately broken config), the scenario README next to your config explains what you should be seeing" >&2
        fi
        exit 1
    fi
    sleep 1
done
note "proxy did not open port ${PROXY_PORT} within ${TIMEOUT}s; last log lines:"
tail -n 40 "$WORK/proxy.log" >&2 || true
exit 1
