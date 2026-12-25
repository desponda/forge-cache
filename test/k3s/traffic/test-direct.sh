#!/bin/sh
set -efu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
. "$fixture/direct.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }

# Deliberately model only the allowed direct exec and receipt contract.
kc() (
    [ "$#" = 11 ] && [ "$1:$2:$4:$5:$6:$7:$8:$9" = \
        '8:exec:-c:cache:--:/usr/local/bin/guest-load:verify:19092' ] ||
        fail "Unexpected exec command: $*"
    case "$3" in pod/forge-owner[1-3]-0) ;; *) fail "Non-owner exec: $3";; esac
    printf '%s %s %s\n' "$3" "${10}" "${11}" >>"$out/exec"
    case "${fault:-}:$3:${10}" in
        missing:pod/forge-owner2-0:1028) fail 'Blob missing on owner';;
        wrong-port:pod/forge-owner2-0:1028) set -- "$@" 19000;;
        *) set -- "$@" 19092;;
    esac
    printf '{"mode":"verify","port":%s,"first":%s,"count":%s}\n' "${12}" "${10}" "${11}"
)

validate() (
    [ "$#" = 5 ] && [ "$1:$2:$3" = load:verify:19092 ] || fail "Unexpected validation: $*"
    actual=$(cat)
    expected=$(printf '{"mode":"verify","port":19092,"first":%s,"count":%s}' "$4" "$5")
    [ "$actual" = "$expected" ] || fail 'Unexpected receipt'
    printf '%s %s\n' "$4" "$5" >>"$out/validations"
)

identity() (
    uid="uid-$1"
    container="container-$1"
    binding="claim-$1 pv-$1 volume-$1"
    case "${fault:-}:$1:$2" in
        changed-volume:forge-owner3-0:direct-after) binding="$binding-new";;
        changed-container:forge-owner3-0:direct-after) container="$container-new";;
    esac
    printf '%s %s 0\n' "$uid" "$container" >"$out/$2.$1.container"
    printf '%s %s\n' "$uid" "$binding"
)

new_fixture() {
    out="$scratch/$1"
    mkdir "$out"
    # Deliberately omit a final newline. An acknowledged isolated tail still
    # has to be read on all three owners.
    printf '1024 2\n1028 1' >"$out/ranges"
}

new_fixture good
direct_recovery >"$out/stdout"
printf '{"owners":3,"seed_objects":32,"acknowledged_objects":3,"acknowledged_ranges":2,"verified_copies":105}\n' \
    >"$out/expected"
cmp "$out/expected" "$out/stdout"
cmp "$out/expected" "$out/direct.summary.json"
for pod in forge-owner1-0 forge-owner2-0 forge-owner3-0; do
    printf 'pod/%s 0 32\npod/%s 1024 2\npod/%s 1028 1\n' "$pod" "$pod" "$pod"
    for range in 0.32 1024.2 1028.1; do
        [ -s "$out/direct.$pod.$range.load.json" ]
    done
done >"$out/expected-exec"
cmp "$out/expected-exec" "$out/exec"
[ "$(wc -l <"$out/validations" | tr -d ' ')" = 9 ]

reject() {
    if direct_recovery >"$out/stdout" 2>"$out/stderr"; then
        fail "Unexpected direct recovery success: $out"
    fi
    [ ! -s "$out/stdout" ] && [ ! -e "$out/direct.summary.json" ]
}

for fault in missing wrong-port changed-volume changed-container; do
    new_fixture "$fault"
    reject
    [ -s "$out/exec" ]
done
unset fault

for invalid in '' '1024 0' '1024 129' '1152 1' '1023 1' '01024 1' '1024 1 extra' \
    '1028 1\n1024 1' '1024 3\n1026 1' '1024 1\n1025 1'; do
    out=$(mktemp -d "$scratch/bad.XXXXXX")
    printf '%b' "$invalid" >"$out/ranges"
    reject
    [ ! -e "$out/exec" ]
done

printf 'Direct recovery shell mocks passed\n'
