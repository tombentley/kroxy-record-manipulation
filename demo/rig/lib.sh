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

KAFKA_PORT=9092
APICURIO_PORT=8080
CONFLUENT_PORT=8081
PROXY_PORT=9199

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

# registry_ready <registry>
registry_ready() { curl -sf "$(registry_url "$1")/subjects"; }

# proxy_alive <pidfile>
proxy_alive() { [ -f "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null; }
