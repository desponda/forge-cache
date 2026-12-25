#!/bin/sh
set -efu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
. "$fixture/direct.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }

# Model the control guest's direct command. Any kubectl call here is a bug.
kc() { fail "Unexpected kubectl call: $*"; }
timeout() (
    [ "$#" = 8 ] && [ "$1:$2:$3:$4:$5" = '-k:2:10:guest-load:verify-owner' ] ||
        fail "Unexpected direct command: $*"
    case "$6" in 19101|19102|19103) ;; *) fail "Non-owner port: $6";; esac
    printf '%s %s %s\n' "$6" "$7" "$8" >>"$out/exec"
    port=$6
    case "${fault:-}:$6:$7" in
        missing:19102:1028) fail 'Blob missing on owner';;
        timeout:19102:1028) exit 124;;
        wrong-port:19102:1028) port=19101;;
        routed-receipt:19102:1028) port=19000;;
    esac
    printf '{"mode":"verify","port":%s,"first":%s,"count":%s}\n' "$port" "$7" "$8"
)

validate() (
    [ "$#" = 5 ] && [ "$1:$2" = load:verify ] || fail "Unexpected validation: $*"
    case "$3" in 19101|19102|19103) ;; *) fail "Non-owner receipt port: $3";; esac
    actual=$(cat)
    expected=$(printf '{"mode":"verify","port":%s,"first":%s,"count":%s}' "$3" "$4" "$5")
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
for slot in 1 2 3; do
    port=1910$slot
    pod=forge-owner$slot-0
    printf '%s 0 32\n%s 1024 2\n%s 1028 1\n' "$port" "$port" "$port"
    for range in 0.32 1024.2 1028.1; do
        printf '{"mode":"verify","port":%s,"first":%s,"count":%s}\n' \
            "$port" "${range%.*}" "${range#*.}" >"$out/expected-receipt"
        cmp "$out/expected-receipt" "$out/direct.$pod.$range.load.json"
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

for fault in missing timeout wrong-port routed-receipt changed-volume changed-container; do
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
