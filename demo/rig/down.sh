#!/bin/bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Demo rig: stop the demo proxy and remove the demo containers. Keeps demo/rig/work/
# (build outputs and proxy.log); delete it manually if you want a truly clean slate.
set -euo pipefail
cd "$(dirname "$0")"
RIG_DIR=$PWD
WORK="$RIG_DIR/work"
. "$RIG_DIR/lib.sh"

if [ -f "$WORK/proxy.pid" ]; then
    kill "$(cat "$WORK/proxy.pid")" 2>/dev/null || true
    rm -f "$WORK/proxy.pid"
    note "demo proxy stopped"
fi
pkill -f "DemoProxy " >/dev/null 2>&1 || true

podman rm -f "$DEMO_KAFKA" "$DEMO_REGISTRY" >/dev/null 2>&1 || true
rm -f "$WORK/registry.env"
if [ -d "$WORK" ]; then
    note "demo/rig/work/ kept (build outputs, proxy.log); 'rm -rf demo/rig/work' for a clean slate"
fi
echo "demo containers removed, proxy stopped"
