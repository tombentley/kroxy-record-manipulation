#!/bin/bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Register a schema with the demo registry and print its id on stdout (all progress/diagnostics
# go to stderr), so it can be captured:
#
#   source demo/rig/work/registry.env          # written by up.sh
#   AVRO_ID=$(demo/rig/register-schema.sh orders-avro-value AVRO demo/schema-registry-validate/schemas/order.avsc)
#
#   usage: register-schema.sh <subject> <AVRO|JSON> <schema-file>
set -euo pipefail

if [ $# -ne 3 ]; then
    echo "usage: register-schema.sh <subject> <AVRO|JSON> <schema-file>" >&2
    exit 2
fi
SUBJECT="$1"
SCHEMA_TYPE="$2"
SCHEMA_FILE="$3"

# If REGISTRY_URL is unset, fall back to the file up.sh writes — so the walkthroughs work even
# without 'source demo/rig/work/registry.env'. (Note: the file exports the vars; sourcing it is
# still the documented way to make $REGISTRY_URL available in *this* shell for ad-hoc curls.)
SELF_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
if [ -z "${REGISTRY_URL:-}" ] && [ -f "$SELF_DIR/work/registry.env" ]; then
    . "$SELF_DIR/work/registry.env"
fi
: "${REGISTRY_URL:?REGISTRY_URL is not set — is the rig up? ('demo/rig/up.sh --config …' writes demo/rig/work/registry.env) or export it}"
[ -f "$SCHEMA_FILE" ] || { echo "schema file not found: $SCHEMA_FILE" >&2; exit 2; }
case "$SCHEMA_TYPE" in
    AVRO|JSON) ;;
    *) echo "schema type must be AVRO or JSON (got: $SCHEMA_TYPE)" >&2; exit 2 ;;
esac

BODY=$(jq -n --arg t "$SCHEMA_TYPE" --rawfile s "$SCHEMA_FILE" '{schemaType: $t, schema: $s}')
RESP=$(curl -sf -X POST "$REGISTRY_URL/subjects/$SUBJECT/versions" \
    -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    -d "$BODY") || { echo "schema registration failed (is the registry up? is the URL right?)" >&2; exit 1; }

ID=$(printf '%s' "$RESP" | jq -r '.id // empty')
[ -n "$ID" ] || { echo "unexpected registry response: $RESP" >&2; exit 1; }
echo "registered $SCHEMA_TYPE schema as subject '$SUBJECT' with id $ID" >&2
echo "$ID"
