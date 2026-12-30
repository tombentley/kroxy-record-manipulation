#!/usr/bin/env bash
#
# Copyright Record Manipulation Contributors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

# Resolves the version of this project's last release, for the API-compatibility (japicmp) gate.
#
# Prints the resolved version on stdout and human-readable diagnostics on stderr.
# Exit status is 0 when a version was resolved *or* when no release exists yet (in which case
# stdout is empty and the gate stays inactive). Exit status is 1 when release information was
# expected but could not be resolved — a silent skip is never acceptable once a release exists.
#
# Resolution order:
#   1. the latest strict-semver git tag (an optional leading "v" is stripped), e.g. 0.1.0 or v0.2.0
#   2. if no such tag exists: the GitHub Releases API for this repository. If no published
#      (non-draft) release exists, there is nothing to compare against: stdout is empty, the
#      gate stays inactive, and Maven Central is never consulted
#   3. only if a published GitHub release exists: the published Maven metadata on Maven Central
#      for manipulation-core, to resolve the released version. A release is known to exist at
#      this point, so any failure to resolve it (network failure, unparsable metadata, a
#      missing or unstable advertisement) is fatal rather than a silent skip.
#
# The arguments exist for local testing; CI calls the script with no arguments.
#   $1  repository to read tags from (default: .)
#   $2  metadata URL to query (default: Maven Central for manipulation-core)
#   $3  releases URL to query (default: the GitHub Releases API for this repository)
#
# GITHUB_TOKEN (or GH_TOKEN) is used for the GitHub Releases API when set; without it the
# API is queried anonymously.

repo_dir="${1:-.}"
metadata_url="${2:-https://repo1.maven.org/maven2/io/github/tombentley/kroxylicious/manipulation/manipulation-core/maven-metadata.xml}"
releases_url="${3:-https://api.github.com/repos/tombentley/kroxy-record-manipulation/releases}"

log() { printf '%s\n' "$*" >&2; }

auth_token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"

# http_get <url> <output-file> [github-auth]
# Prints the HTTP status code (000 if the request could not be made at all).
# Retries transient failures (curl errors, HTTP 429 and 5xx) up to 3 attempts with backoff.
http_get() {
    local url="$1" out="$2" use_auth="${3:-}" attempt code
    local -a headers=()
    if [ "$use_auth" = "github-auth" ] && [ -n "$auth_token" ]; then
        headers=(-H "Authorization: Bearer ${auth_token}" -H "Accept: application/vnd.github+json")
    fi
    for attempt in 1 2 3; do
        if code=$(curl -sS -o "$out" -w '%{http_code}' ${headers[@]+"${headers[@]}"} "$url" 2>/dev/null); then
            case "$code" in
                429 | 5??)
                    if [ "$attempt" -lt 3 ]; then
                        log "warning: ${url} returned HTTP ${code} (attempt ${attempt}/3); retrying"
                        sleep $((attempt * 2))
                        continue
                    fi
                    ;;
            esac
            printf '%s\n' "$code"
            return 0
        fi
        if [ "$attempt" -lt 3 ]; then
            log "warning: could not fetch ${url} (attempt ${attempt}/3); retrying"
            sleep $((attempt * 2))
        fi
    done
    printf '000\n'
}

# 1. Latest strict-semver git tag.
tag=$(git -C "$repo_dir" tag -l 2>/dev/null | grep -E '^v?[0-9]+\.[0-9]+\.[0-9]+$' | sed 's/^v//' | sort -V | tail -n 1 || true)
if [ -n "$tag" ]; then
    printf '%s\n' "$tag"
    log "api-compat reference: ${tag} (git tag)"
    exit 0
fi

tmp=$(mktemp)
trap 'rm -f "$tmp" "${tmp2:-}"' EXIT

# 2. No semver tag: ask GitHub whether any release exists before touching Maven Central.
http_code=$(http_get "$releases_url" "$tmp" github-auth)
case "$http_code" in
    200) ;;
    *)
        log "error: could not fetch ${releases_url} (HTTP ${http_code}); cannot tell whether a release exists; refusing to skip the API-compat gate"
        exit 1
        ;;
esac

if command -v jq >/dev/null 2>&1; then
    if ! published=$(jq '[.[] | select(.draft == false)] | length' "$tmp"); then
        log "error: ${releases_url} returned a document that could not be parsed as a release list"
        exit 1
    fi
else
    published=$(grep -oE '"draft"[[:space:]]*:[[:space:]]*false' "$tmp" | wc -l)
fi

if [ "$published" = "0" ]; then
    log "no released version found (no release tags; no published GitHub releases); the API-compat gate stays inactive until the first release"
    exit 0
fi
log "found ${published} published GitHub release(s); resolving the released version from Maven Central"

# 3. A release is known to exist: Maven Central must resolve. A silent skip is not acceptable.
tmp2=$(mktemp)
http_code=$(http_get "$metadata_url" "$tmp2")
case "$http_code" in
    200) ;;
    404)
        log "error: a published GitHub release exists, but ${metadata_url} is HTTP 404 — the release artifacts are not on Maven Central; refusing to skip the API-compat gate"
        exit 1
        ;;
    *)
        log "error: could not fetch ${metadata_url} (HTTP ${http_code}); refusing to skip the API-compat gate"
        exit 1
        ;;
esac

version=$(grep -oP '<release>\s*\K[^<\s]+' "$tmp2" | head -n 1 || true)
if [ -z "$version" ]; then
    # No <release> marker (older deploys): fall back to the highest stable version advertised.
    version=$(grep -oP '<version>\s*\K[^<\s]+' "$tmp2" | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | tail -n 1 || true)
fi
if [ -z "$version" ]; then
    log "error: ${metadata_url} advertises no stable release (only SNAPSHOTs, or an unparsable document)"
    exit 1
fi

printf '%s\n' "$version"
log "api-compat reference: ${version} (published Maven metadata)"
