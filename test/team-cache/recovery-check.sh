#!/usr/bin/env bash
# Read-only checks for the installed standard team-cache rehearsal.
set -euo pipefail
export LC_ALL=C
unset CDPATH
die() { printf 'team recovery check: %s\n' "$*" >&2; exit 1; }

# macOS and GNU stat use different format options.
if [[ $(uname -s) == Darwin ]]; then
    info() { stat -f '%z:%l' "$1"; }
else
    info() { stat -c '%s:%h' -- "$1"; }
fi

checked_file() {
    local path=$1 limit=$2 details
    [[ -f $path && ! -L $path && -O $path ]] || die "missing or unsafe file: $path"
    details=$(info "$path")
    [[ $details =~ ^([0-9]{1,10}):1$ ]] && ((BASH_REMATCH[1] <= limit)) ||
        die "size or link count outside limits: $path"
}

owned_directory() {
    [[ -d $1 && ! -L $1 && -O $1 ]] || die "expected an owned directory: $1"
}

bundle() (
    cd -- "$1"
    checked_file bundle.sha256 4096
    local -a names=(forge-service forge-team-cache forge-team-backend.target
        forge-team-extra.target forge-team-owner@.service forge-team-pool.service
        forge-team-voter@.service)
    local variant name
    shopt -s dotglob nullglob
    for variant in A B; do
        owned_directory "$variant"
        local -a entries=("$variant"/*)
        [[ ${#entries[@]} == ${#names[@]} ]] || die "expected exactly seven files in $variant"
        for name in "${names[@]}"; do
            checked_file "$variant/$name" $((256 * 1024 * 1024))
            [[ -s $variant/$name ]] || die "empty bundle file: $variant/$name"
        done
        [[ -x $variant/forge-service && -x $variant/forge-team-cache ]] ||
            die "non-executable program in $variant"
    done
    # Never let a supplied digest list choose files to read.
    local -a files=(A/* B/*)
    if command -v sha256sum >/dev/null; then
        sha256sum -- "${files[@]}"
    else
        shasum -a 256 -- "${files[@]}"
    fi | cmp -s bundle.sha256 - || die 'bundle manifest differs from the complete A/B pair'
    if cmp -s A/forge-service B/forge-service; then
        die 'A and B must be distinct executable builds'
    fi
    printf '%s\n' FORGE_STANDARD_RECOVERY_BUNDLE_PASS
)

record() {
    checked_file "$1" 65536
    jq -ce -s 'if length == 1 and (.[0] | type == "object") then .[0]
        else error("expected one JSON object") end' "$1"
}

phase() (
    local phase=$1 kind port
    owned_directory "$phase"
    cd -- "$phase"
    for kind in bootstrap.sha256 voters.txt volumes.txt early.bazel late.bazel; do
        checked_file "$kind" 4096
    done
    {
        for kind in status capacity receipts actions; do
            record "$kind.json" || return 1
        done
        for kind in early late; do
            for port in 19000 19101 19102 19103; do
                record "$kind.$port.json" || return 1
            done
        done
    } | jq -ce -s --arg phase "$phase" --rawfile bootstrap bootstrap.sha256 \
        --rawfile voters voters.txt --rawfile volumes volumes.txt --rawfile early early.bazel --rawfile late late.bazel \
        -f "$rules" || die "invalid evidence for $phase"
)

evidence() (
    cd -- "$1"
    checked_file incomplete.exit 4
    checked_file incomplete.out 1024
    checked_file incomplete.err 4096
    printf '1\n' | cmp -s incomplete.exit - &&
        [[ ! -s incomplete.out ]] &&
        grep -Fq 'all enrolled owner directories are required' incomplete.err ||
        die 'missing expected incomplete-copy refusal'
    [[ ! -e must-not-exist && ! -L must-not-exist ]] ||
        die 'incomplete-copy destination exists'
    {
        local label
        for label in a b rollback restore; do
            phase "$label" || return 1
        done
        for label in capture archive-before restore-copy activated archive-after; do
            record "$label.json" || return 1
        done
    } | jq -er -s --arg phase pair --arg bootstrap '' --arg voters '' --arg volumes '' --arg early '' --arg late '' \
        -f "$rules" || die 'recovery evidence did not reconcile'
)

[[ $# == 2 && $2 == /* ]] || die 'usage: recovery-check.sh bundle|evidence ABS_DIRECTORY'
owned_directory "$2"
case $1 in
    bundle) bundle "$2" ;;
    evidence)
        command -v jq >/dev/null || die 'jq is required for evidence checks'
        rules=$(cd -- "$(dirname -- "$0")" && pwd -P)/recovery-evidence.jq
        evidence "$2"
        ;;
    *) die 'expected bundle or evidence' ;;
esac
