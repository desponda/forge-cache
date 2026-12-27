#!/usr/bin/env bash
# Trusted loopback trial. Requires the large-enabled disposable live CLI.
set -euo pipefail
umask 077
export LC_ALL=C PATH=/usr/bin:/bin
unset CDPATH

usage() {
    printf '%s\n' 'Usage: bash large-growth.sh ABS_FORGE ABS_BAZEL EXISTING_EMPTY_EXT4_SCRATCH [BASE_PORT]'
}
fail() { printf 'disposable large growth: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ $# != 3 && $# != 4 ]]; then usage >&2; exit 2; fi
((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
    fail 'requires Bash 4.4 or later'
[[ $(uname -s) == Linux && $EUID != 0 ]] || fail 'requires unprivileged Linux'
forge=$1 bazel=$2 scratch=$3 base=${4:-19000}
for tool in "$forge" "$bazel"; do
    [[ $tool == /* && -f $tool && -x $tool ]] || fail 'expected absolute executable paths'
done
[[ $(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]') == 7f454c46 ]] &&
    grep -aFq 'A-server.jar' "$bazel" || fail 'expected standalone Linux Bazel'
[[ $scratch == /* && -d $scratch && ! -L $scratch && -O $scratch && -w $scratch ]] ||
    fail 'scratch must be an owned writable absolute directory'
scratch=$(realpath -e -- "$scratch")
contents=$(find "$scratch" -mindepth 1 -maxdepth 1 -print -quit) || fail 'cannot list scratch'
[[ $scratch != / && -z $contents && $(findmnt -n -T "$scratch" -o FSTYPE) == ext4 ]] ||
    fail 'scratch must be empty and on ext4'
available=$(df -Pk -- "$scratch" | awk 'END {print $4}')
[[ $available =~ ^[0-9]+$ ]] && ((available >= 2097152)) || fail 'scratch needs 2 GiB free'
[[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65530)) ||
    fail 'base port must be in 1024..65530'

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/fixture.sh"
source "$here/child.sh"
launcher_pid=$BASHPID
source "$here/large-growth-build.sh"
declare -A ports=(
    [edge0]=$base [edge1]=$((base + 1)) [cas0]=$((base + 2)) [cas1]=$((base + 3))
    [ac0]=$((base + 4)) [ac1]=$((base + 5))
)
declare -A jobs=() births=() pins=() seen=()
actors=(edge0 edge1 ac0 ac1 cas0 cas1)
run=$(mktemp -d -- "$scratch/forge-large-growth.XXXXXXXX")
printf 'Evidence directory %s\n' "$run"
workspace=$run/workspace layout=$run/layout state=$run/growth phase=setup
mkdir -- "$run"/{home,tmp,workspace,spool0,spool1}
clean=(env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/home" TMPDIR="$run/tmp" TOKIO_WORKER_THREADS=2)

dial() {
    timeout -k 1s 1s env -i PATH=/usr/bin:/bin LC_ALL=C /bin/bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1"
}
closed() {
    local error rc=0
    error=$(dial "$1" 2>&1) || rc=$?
    [[ $rc == 1 && $error == *'Connection refused'* ]] || fail "expected closed loopback port $1"
}
stop_all() {
    local actor pid deadline rc=0
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        if [[ $pid ]] && same_child "$pid" "${births[$actor]-}"; then
            kill -TERM "$pid" 2>/dev/null || rc=1
        fi
    done
    deadline=$((SECONDS + 20))
    for actor in "${actors[@]}"; do
        pid=${jobs[$actor]-}
        [[ $pid ]] || continue
        while same_child "$pid" "${births[$actor]-}" && ((SECONDS < deadline)); do sleep .1; done
        if same_child "$pid" "${births[$actor]-}"; then
            kill -KILL "$pid" 2>/dev/null || :
            rc=1
            local reap_by=$((SECONDS + 2))
            while same_child "$pid" "${births[$actor]-}" && ((SECONDS < reap_by)); do sleep .1; done
        fi
        if kill -0 "$pid" 2>/dev/null; then rc=1; continue; fi
        wait "$pid" || rc=1
        unset 'jobs[$actor]'
    done
    return "$rc"
}
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    stop_all || rc=1
    if ((rc)); then printf 'Trial failed in %s. Evidence retained at %s\n' "$phase" "$run" >&2; fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

start() {
    local actor=$1 port=${ports[$1]} log=$run/$phase-$1 pid address deadline
    shift
    closed "$port"
    (ulimit -f 262144; exec "${clean[@]}" "$@") >"$log.out" 2>"$log.err" &
    pid=$!
    jobs[$actor]=$pid
    local child_state child_parent child_birth
    child_stat "$pid" && [[ $child_parent == "$launcher_pid" ]] || fail "lost $actor during launch"
    births[$actor]=$child_birth
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        same_child "$pid" "${births[$actor]}" || fail "$actor exited before readiness"
        if [[ -s $log.out ]] && IFS= read -r -n 32 address <"$log.out"; then
            [[ $address == "127.0.0.1:$port" ]] || fail "$actor announced an unexpected listener"
            if dial "$port" 2>/dev/null && same_child "$pid" "${births[$actor]}"; then return; fi
        fi
        sleep .1
    done
    fail "$actor readiness expired"
}
operator() {
    local tag=$1
    shift
    (ulimit -f 262144; exec timeout -k 2s 20s "${clean[@]}" "$forge" "$@") \
        >"$run/$tag.out" 2>"$run/$tag.err" || fail "$tag command failed"
    [[ ! -s $run/$tag.err ]] || fail "$tag command emitted diagnostics"
}
prepare() {
    local actor=$1 pin
    shift
    mkdir -- "$run/$actor"
    operator "pin-$actor" prepare-member "$@" "$run/$actor"
    pin=$(<"$run/pin-$actor.out")
    [[ $(wc -c <"$run/pin-$actor.out") == 65 && $pin =~ ^[0-9a-f]{64}$ &&
        $pin =~ [1-9a-f] && ! ${seen[$pin]+x} ]] || fail "invalid or duplicate pin for $actor"
    seen[$pin]=1
    pins[$actor]=$pin
}
member() { printf '%d=%s' "${ports[$1]}" "${pins[$1]}"; }
start_cas() {
    start "$1" FORGE_LARGE_BLOBS=1 FORGE_LARGE_INVENTORY=1 FORGE_REQUIRE_EXISTING_STORE=1 \
        FORGE_MAX_BYTES=134217728 "$forge" "$run/$1" "${ports[$1]}"
}
start_bound() {
    local slot
    for slot in 0 1; do
        start "ac$slot" "$forge" disposable-actions "$layout" "${ports[ac$slot]}" "$run/ac$slot"
    done
    for slot in 0 1; do
        start "edge$slot" "$forge" disposable-live-edge "$layout" "$state" "${ports[edge$slot]}" --spool "$run/spool$slot"
    done
}
live_processes() {
    local actor
    for actor in "${actors[@]}"; do
        same_child "${jobs[$actor]}" "${births[$actor]}" && dial "${ports[$actor]}" 2>/dev/null ||
            fail "$actor did not stay live"
        printf '%s\t%s\t%s\n' "$actor" "${jobs[$actor]}" "${births[$actor]}"
    done
}
placement() {
    local label=$1 expected=$2 stage=$3 owners=$4 moved=$5 got
    [[ $(wc -c <"$run/$label.out") -le 4096 && $(wc -l <"$run/$label.out") == 1 ]] ||
        fail "$label expected one bounded placement report"
    got=$(<"$run/$label.out")
    [[ $got == \{*\} ]] || fail "$label invalid placement report"
    got=${got#\{} got=${got%\}}
    cmp -s <(printf '%s\n' "$got" | tr ',' '\n' | sort) <(
        printf '%s\n' "\"base_sha256\":\"$base_sha\"" "\"moved_buckets\":$moved" '"original_owners":1' \
            "\"phase\":\"$expected\"" "\"stage_sha256\":$stage" "\"target_owners\":$owners" '"total_buckets":65536' | sort
    ) || fail "$label placement evidence differs"
}
empty_candidate() {
    local payload=$run/cas1/payload.v1.seg
    [[ -f $payload && ! -L $payload && ! -s $payload ]] || fail 'added owner received payload bytes'
    stat -c '%d:%i %s %n' -- "$payload" >"$run/$1.candidate"
}

for actor in "${actors[@]}"; do closed "${ports[$actor]}"; done
timeout -k 2s 15s "${clean[@]}" "$bazel" --version >"$run/bazel-version" 2>&1
grep -Fxq 'bazel 7.6.1' "$run/bazel-version" || fail 'expected Bazel 7.6.1'
sha256sum -- "$forge" "$bazel" >"$run/executables.sha256"
write_large_fixture
prepare cas0 --large
start_cas cas0
for actor in ac0 ac1; do prepare "$actor"; done
operator layout disposable-large-layout "$layout" "$(member cas0)" "$(member ac0),$(member ac1)"
sha256sum -- "$layout" >"$run/layout.sha256"
read -r base_sha _ <"$run/layout.sha256"
for slot in 0 1; do operator "bind-$slot" disposable-bind "$layout" "${ports[ac$slot]}" "$run/ac$slot"; done
operator init disposable-live-init "$layout" "$state"
operator base-status disposable-live-status "$layout" "$state"
placement base-status base null 1 0
start_bound
build seed edge0
build base-hit edge1

phase=prepare
prepare cas1 --large
start_cas cas1
empty_candidate before-prepare
live_processes >"$run/before-prepare.pids"
operator prepared disposable-live-prepare "$layout" "$state" "$(member cas1)"
# Bind the reported transition to the actual candidate port and pin.
printf 'forge-disposable-live-stage-v1\nbase %s\nadd %s\n' "$base_sha" "$(member cas1)" >"$run/stage-body"
read -r seal _ < <(sha256sum <"$run/stage-body")
{ cat "$run/stage-body"; printf 'sha256 %s\n' "$seal"; } >"$run/expected.stage"
read -r stage _ < <(sha256sum <"$run/expected.stage")
placement prepared prepared "\"$stage\"" 2 32768
build prepared-hit edge0
phase=activate
operator active disposable-live-activate "$layout" "$state" "$stage"
placement active active "\"$stage\"" 2 32768
build active-hit edge1
empty_candidate after-active
cmp -s -- "$run/before-prepare.candidate" "$run/after-active.candidate" || fail 'candidate payload file changed identity'
live_processes >"$run/after-active.pids"
cmp -s -- "$run/before-prepare.pids" "$run/after-active.pids" || fail 'a service restarted during append'

phase=reopen
stop_all || fail 'services did not stop cleanly for reopen'
start_cas cas0
start_cas cas1
start_bound
operator reopened disposable-live-status "$layout" "$state"
cmp -s -- "$run/active.out" "$run/reopened.out" || fail 'reopened placement differs from active'
build cold-edge0 edge0
build cold-edge1 edge1
empty_candidate after-reopen
cmp -s -- "$run/before-prepare.candidate" "$run/after-reopen.candidate" || fail 'candidate payload file changed identity'
phase=fresh-target
add_fresh_target
original="$run/cas0/payload.v1.seg"
base_bytes=$(stat -c '%s' -- "$original")
read -r base_digest _ < <(sha256sum <"$original")
build fresh-upload edge0
verify_fresh_extent "$workspace/bazel-bin/fresh.bin"
# The client also uploads the Action and Command by their own digests.
# Permit a small append on the original disk. Preserve its entire old
# prefix and rule out a second copy of this nonrepeating output.
final_bytes=$(stat -c '%s' -- "$original")
((base_bytes > 0 && final_bytes >= base_bytes && final_bytes - base_bytes <= 65536 &&
    final_bytes < fresh_size)) || fail 'unexpected original payload size after fresh build'
prefix=$(head -c "$base_bytes" -- "$original" | sha256sum)
[[ ${prefix%% *} == "$base_digest" ]] || fail 'fresh upload changed the original payload prefix'
printf 'before_bytes\tafter_bytes\tappended_bytes\n%s\t%s\t%s\n' \
    "$base_bytes" "$final_bytes" "$((final_bytes - base_bytes))" >"$run/original.extent.tsv"
sha256sum -- "$original" "$run/cas1/payload.v1.seg" >"$run/payloads.after-upload.sha256"
build fresh-hit edge1
sha256sum --check --status "$run/payloads.after-upload.sha256" ||
    fail 'read-only hit changed an owner payload'
sha256sum --check --status "$run/layout.sha256" "$run/executables.sha256" || fail 'trial inputs changed'
phase=cleanup
stop_all || fail 'services did not stop cleanly'
printf 'FORGE_DISPOSABLE_LARGE_GROWTH_PASS %s\n' "$run"
