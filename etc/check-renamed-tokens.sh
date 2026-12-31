#!/usr/bin/env bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

# Grep gate: the pre-rename SPI names must not resurface.
#
# The record-axis input view was renamed StageInput -> StepInput and the record-axis
# initialisation context was renamed TransformInitializationContext -> RecordInitializationContext
# (see dev/adrs/0020-skip-on-failure.md). This is a mechanical gate, not a substitute for
# review: it fails the build if a retired token reappears anywhere tracked.
#
# dev/adrs and dev/plans are append-only records of past decisions and work; the retired names
# appear there legitimately and are not searched. Tracked files under target/ and manipulation-docs/target/
# do not exist (build output is gitignored); git grep searches tracked files only.
# This script is excluded from the search: it necessarily names the retired tokens.

if git grep -n -i -E 'stageinput|transforminitializationcontext' -- ':!dev/adrs' ':!dev/plans' ':!etc/check-renamed-tokens.sh'; then
    cat >&2 <<'EOF'
error: retired SPI name(s) found (see matches above).
The names are StepInput and RecordInitializationContext (dev/adrs/0020-skip-on-failure.md).
dev/adrs and dev/plans are excluded (append-only history); everywhere else must use the new names.
EOF
    exit 1
fi
printf 'renamed-token gate: no retired SPI names outside dev/adrs and dev/plans\n'
