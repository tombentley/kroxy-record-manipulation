#!/bin/bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Shared helpers for the demo rig: container names, ports, wait loops.
# Sourced by up.sh / down.sh — not meant to be run directly.

DEMO_KAFKA=demo-kafka
DEMO_REGISTRY=demo-registry

KAFKA_IMAGE="${KAFKA_IMAGE:-docker.io/apache/kafka:latest}"
APICURIO_IMAGE="${APICURIO_IMAGE:-docker.io/apicurio/apicurio-registry:latest}"
CONFLUENT_IMAGE="${CONFLUENT_IMAGE:-docker.io/confluentinc/cp-schema-registry:latest}"

# Network mode for the rig's containers (Kafka and the registry alike). The default, 'host', matches the
# documented topology: everything binds localhost on the host. Override it when the place you run the rig
# from has a network namespace of its own and cannot reach host-bound ports — notably an osbx sandbox
# (pasta networking: the sandbox claims the host's interfaces, so host-netns listeners are unreachable):
# RIG_NETWORK_MODE='container:<running-container>' runs the rig's containers inside <running-container>'s
# netns instead, and localhost works again for the proxy, the record tool and the probes alike.
RIG_NETWORK_MODE="${RIG_NETWORK_MODE:-host}"

KAFKA_PORT=9092
KAFKA_SASL_PORT=9093
# The apache/kafka image's built-in default binds the KRaft controller on :9093, so the rig moves it to
# :9094 to make room for the SASL_PLAINTEXT listener the avro-redaction scenario needs (see README).
KAFKA_CONTROLLER_PORT=9094
APICURIO_PORT=8080
CONFLUENT_PORT=8081
PROXY_PORT=9199

# Dummy SCRAM-SHA-512 credentials for the SASL_PLAINTEXT listener, deliberately committed to the repo
# (see the README's threat model). They exist so demos can show subject-targeted behaviour against a
# throwaway localhost broker; they are not secrets and must not be reused anywhere.
DEMO_ANALYTICS_USER=analytics
DEMO_ANALYTICS_PASSWORD=analytics
DEMO_FRAUD_INVESTIGATOR_USER=fraud-investigator
DEMO_FRAUD_INVESTIGATOR_PASSWORD=fraud-investigator

log()  { printf '\n=== %s\n' "$*"; }
note() { printf '    %s\n' "$*"; }
fail() { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# wait_for <description> <attempts> <command...>
wait_for() {
    local what="$1" attempts="$2"
    shift 2
    for ((i = 1; i <= attempts; i++)); do
        if "$@" >/dev/null 2>&1; then
            return 0
        fi
        sleep 2
    done
    fail "$what did not become ready in time"
}

# Registry base URL for the currently selected registry. Registry selection is explicit:
#   apicurio   -> http://localhost:8080/apis/ccompat/v7   (Apicurio Registry, Confluent-compatibility API)
#   confluent  -> http://localhost:8081                   (Confluent Schema Registry)
registry_url() {
    case "$1" in
        apicurio)  echo "http://localhost:${APICURIO_PORT}/apis/ccompat/v7" ;;
        confluent) echo "http://localhost:${CONFLUENT_PORT}" ;;
        *) fail "unknown registry: $1 (expected apicurio or confluent)" ;;
    esac
}

# kafka_ready
kafka_ready() { podman exec "$DEMO_KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:${KAFKA_PORT} --list; }

# kafka_sasl_listener_configured
# A broker container created before the SASL_PLAINTEXT listener was introduced has no :9093 — clients would
# get connection-refused while up.sh reports success. Fail loudly instead, with the fix.
kafka_sasl_listener_configured() {
    local env
    env=$(podman inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$DEMO_KAFKA") || return 1
    grep -q 'KAFKA_LISTENERS=.*SASL_PLAINTEXT' <<< "$env"
}

# kafka_network_mode_matches
# A running broker created under a different RIG_NETWORK_MODE (e.g. 'host' vs 'container:...') binds its
# ports in a different network namespace — reusing it would look healthy to up.sh while no client could
# connect. Fail loudly instead, with the fix.
kafka_network_mode_matches() {
    local mode resolved id
    mode=$(podman inspect -f '{{.HostConfig.NetworkMode}}' "$DEMO_KAFKA") || return 1
    resolved="$RIG_NETWORK_MODE"
    # podman normalizes 'container:<name>' to 'container:<id>' at create time; do the same before comparing
    case "$resolved" in
        container:*)
            if id=$(podman inspect -f '{{.Id}}' "${resolved#container:}" 2>/dev/null); then
                resolved="container:$id"
            fi
            ;;
    esac
    [ "$mode" = "$resolved" ]
}

# registry_ready <registry>
registry_ready() { curl -sf "$(registry_url "$1")/subjects"; }

# proxy_alive <pidfile>
proxy_alive() { [ -f "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null; }
