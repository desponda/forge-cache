#!/usr/bin/env bash
set -euo pipefail
umask 077

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
if [[ $(uname -s) == Darwin ]]; then
    sha256sum() { shasum -a 256 "$@"; }
fi

dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
write_fixture "$dir"
check_fixture "$dir"

# A same-length mutation cannot pass as the expected output.
printf '%s\n' 'forge disposable Bazel v1 affected-a 1' >"$dir/affected-a.txt"
if check_fixture "$dir"; then
    printf '%s\n' 'fixture accepted changed bytes' >&2
    exit 1
fi

write_fixture "$dir"
if ((BASH_VERSINFO[0] >= 4)); then
    read -r _ bytes digest _ < <(expected_outputs)
    log=$dir/failed-upload
    sample() {
        printf 'WARNING: Remote Cache: %s errors during bulk transfer:\n' "$1"
        printf "java.io.IOException: Error while uploading artifact with digest '%s/%s'\n" "$digest" "$bytes" "$2" 444
    }
    sample 2 "3c${digest:2}" >"$log"
    check_refused_uploads "$log"
    for args in "2 3d" "2 70" "3 3c"; do
        read -r count prefix <<<"$args"
        sample "$count" "$prefix${digest:2}" >"$log"
        if check_refused_uploads "$log"; then
            printf '%s\n' 'accepted wrong slot, duplicate or missing upload failure' >&2
            exit 1
        fi
    done
fi

# A correct digest and length cannot pass with a false slot assignment.
expected_outputs() {
    printf '%s\n' '1 39 70396d7671bc70903b88489ab4c319053aa5cd825f8dec81831ecd1f2c68e19b affected-a'
}
if check_fixture "$dir"; then
    printf '%s\n' 'fixture accepted a false shard assignment' >&2
    exit 1
fi
printf '%s\n' FORGE_DISPOSABLE_FIXTURE_PASS
