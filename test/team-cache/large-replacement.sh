#!/bin/bash
# Installed large owner replacement. See docs/TEAM_CACHE.md for the preregistered
# disposable data mount. Use an updated kit with large prepare-replacement.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_NET_OFFLINE=true
unset CDPATH FORGE_TEAM_PROFILE
die() { printf 'installed large replacement: %s\n' "$*" >&2; exit 1; }

[[ $# == 4 && $1 == --disposable-user ]] ||
    die "usage: $0 --disposable-user ABS_BAZEL ABS_QUORUM_AUDIT ABS_EVIDENCE_PARENT"
[[ $(uname -s) == Linux && $EUID != 0 && -d $HOME && -O $HOME ]] ||
    die 'use a disposable unprivileged Linux account'
[[ $4 == /* && -d $4 && -O $4 && ! -L $4 ]] || die 'expected a private evidence parent'
bazel=$2
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
checkout=$(cd -- "$here/../.." && pwd -P)
entry=$checkout/team-cache
bin=$HOME/.local/bin
root=$HOME/.local/state/forge-team-cache
config=$root/quorum.conf
forge=$bin/forge-service
kit=$HOME/.local/libexec/forge-team-cache
unit=forge-team-owner@2.service
pool=forge-team-pool.service
store=$root/owner-2
port=19102
other_port=19007

"$checkout/deploy/team/forge-team-cache" "$root" "$bin" volume-check
for path in "$HOME" "${root%/*}" "$4"; do
    free=$(df -Pk -- "$path" | awk 'END { print $4 }')
    [[ $free =~ ^[0-9]+$ ]] && ((free >= 4194304)) || die "need 4 GiB free on $path"
done
run=$(mktemp -d "$4/forge-installed-replacement.XXXXXXXX")
run=$(realpath -e -- "$run")
stopped_seed=$run/seed
mkdir "$stopped_seed" "$run/coordinator" "$run/other-router"
started=0
router_pid=
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [[ -n $router_pid ]]; then
        kill -TERM "$router_pid" 2>/dev/null || :
        wait "$router_pid" || :
    fi
    if ((started)); then
        timeout -k 2s 145s "$entry" stop >"$run/stop.out" 2>"$run/stop.err" || rc=1
    fi
    printf 'Installed replacement evidence retained in %s\n' "$run"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 143' TERM HUP
trap 'exit 130' INT

# Reuse the real installer, seeded fixture, golden hashes, and original warm
# hit. The baseline runner returns with all team units stopped.
bash "$here/large.sh" --disposable-user "$bazel" "$3" "$stopped_seed" >"$run/baseline.log" 2>&1
shopt -s nullglob
seeds=("$stopped_seed"/forge-installed-large.*)
[[ ${#seeds[@]} == 1 ]] || die 'expected a single completed baseline'
seed=${seeds[0]}
owner_id=$(stat -c '%d:%i' -- "$store")
backup=$(mktemp -d "$root/.replacement-evidence.XXXXXXXX")
printf '%s\n' "$backup" >"$run/volume-path"
[[ $(stat -c %d -- "$backup") == "$(stat -c %d -- "$store")" ]] || die 'keep both volumes on the enrolled filesystem'

control() { timeout -k 2s 45s systemctl --user "$@"; }
kit_run() { timeout -k 2s 45s "$kit" "$root" "$bin" "$@"; }
quorum() {
    local budget=$1 verb=$2
    shift 2
    local -a spool=()
    if [[ ${coordinator-} ]]; then spool=(FORGE_CLUSTER_SPOOL_DIR="$coordinator"); fi
    timeout -k 2s "$budget" env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
        "${spool[@]}" "$forge" "$verb" "$config" "$@"
}
listener() { timeout -k 1s 3s ss -H -ltn "sport = :$1"; }
owner_stopped() {
    local slot=$1 state sockets
    sockets=$(listener "$((19100 + slot))")
    state=$(control show "forge-team-owner@$slot.service" -p ActiveState,MainPID,ControlPID,Job --all)
    state=$'\n'$state$'\n'
    [[ -z $sockets && $state == *$'\nActiveState=inactive\n'* &&
        $state == *$'\nMainPID=0\n'* && $state == *$'\nControlPID=0\n'* &&
        ( $state == *$'\nJob=\n'* || $state == *$'\nJob=0\n'* || $state == *$'\nJob=0 '* ) ]] ||
        die "owner $slot did not stop"
}
stop_owner() {
    control stop "forge-team-owner@$1.service"
    owner_stopped "$1"
}
wait_listener() {
    local target=$1 deadline=$((SECONDS + 25)) sockets
    while ((SECONDS < deadline)); do
        sockets=$(listener "$target")
        if [[ $sockets == *"127.0.0.1:$target "* ]]; then return; fi
        sleep .2
    done
    die "missing loopback listener $target"
}
move() {
    kit_run volume-check
    [[ -d $1 && -O $1 && ! -L $1 && ! -e $2 && ! -L $2 ]] || die 'refusing nonexclusive volume rename'
    mv -nT -- "$1" "$2"
    [[ ! -e $1 && ! -L $1 && -d $2 && ! -L $2 ]] || die 'volume rename did not complete'
    timeout -k 1s 15s sync -f -- "$root"
}
hit() (
    local phase=$1 ingress=$2 out
    cd "$seed/project"
    (ulimit -f 262144; timeout -k 2s 300s env -i PATH=/usr/bin:/bin LC_ALL=C \
        HOME="$seed/bazel-home" TMPDIR="$seed/bazel-tmp" "$bazel" --ignore_all_rc_files --batch \
        --host_jvm_args=-Xmx512m --output_user_root="$seed/bazel-user" --output_base="$run/$phase" \
        build --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
        --remote_cache="grpc://127.0.0.1:$ingress" --noremote_upload_local_results \
        --noremote_cache_compression --noexperimental_remote_cache_async --remote_download_outputs=all \
        --execution_log_json_file="$run/$phase.json" //:fixture) >"$run/$phase.log" 2>&1
    local scan=0
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$phase.log" || scan=$?
    [[ $scan == 1 ]] || die "unclean $phase build"
    out=$(realpath -e bazel-bin)
    [[ $out == "$run/$phase/"* && $(stat -c %s -- "$out/artifact.bin") == 134217728 &&
        $(stat -c %s -- "$out/companion.txt") == 31 && -f $out/artifact.bin && -f $out/companion.txt && ! -L $out/artifact.bin && ! -L $out/companion.txt ]] ||
        die "unexpected $phase outputs"
    (cd "$out" && sha256sum -c "$seed/expected.sha256") >"$run/$phase.hashes"
    timeout -k 1s 15s "$forge" explain "$seed/cold.json" "$run/$phase.json" >"$run/$phase.explain"
    grep -Eq '^Records before/after: 1/1 ' "$run/$phase.explain"
    grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$run/$phase.explain"
)
capacity_pin() {
    local report=$1
    grep -oE "\"expected_member\":\"[0-9a-f]{64}\",\"port\":$port[,}]" "$report" |
        cut -d '"' -f 4
}
capacity_ok() {
    local phase=$1 pin=$2
    quorum 25 quorum-capacity >"$run/$phase.capacity"
    grep -Fq '"complete":true,' "$run/$phase.capacity"
    [[ $(capacity_pin "$run/$phase.capacity") == "$pin" ]] || die "unexpected $phase pin"
}
inventory() {
    local phase=$1 kind
    for kind in receipts actions; do
        quorum 25 quorum-inventory "$kind" 16 - >"$run/$phase.$kind"
        grep -Fq '"next_cursor":null' "$run/$phase.$kind"
        sed -E 's/"(generation|placement_revision|revision)":[0-9]+/"\1":0/g' \
            "$run/$phase.$kind" >"$run/$phase.$kind.rows"
    done
}
team_invocations() {
    local service id
    for service in "$pool" forge-team-voter@{1,2,3}.service forge-team-owner@{1,2,3}.service; do
        id=$(control show "$service" -p InvocationID --value)
        [[ $id =~ ^[0-9a-f]{32}$ && $id =~ [1-9a-f] ]] || die "missing invocation for $service"
        printf '%s\n' "$id"
    done
}

started=1
timeout -k 2s 145s "$entry" start >"$run/restart.out" 2>"$run/restart.err"
grep -Fxq grpc://127.0.0.1:19000 "$run/restart.out"
pool_id=$(control show "$pool" -p InvocationID --value)
[[ $pool_id =~ ^[0-9a-f]{32}$ && $pool_id =~ [1-9a-f] ]]
cmp "$seed/cold.status" <(quorum 25 quorum-status)
inventory before

stop_owner 2
rc=0
quorum 25 quorum-capacity >"$run/lost.capacity" 2>"$run/lost.capacity.err" || rc=$?
[[ $rc == 1 ]] && grep -Fq '"complete":false,' "$run/lost.capacity" || die 'expected a partial capacity sample'
old_pin=$(capacity_pin "$run/lost.capacity")
[[ $old_pin =~ ^[0-9a-f]{64}$ && $old_pin =~ [1-9a-f] &&
    $old_pin == "$(capacity_pin "$seed/cold.capacity")" ]] || die 'lost slot pin differs from the original placement'
revision=$(sed -nE 's/.*"revision":([0-9]+),.*/\1/p' "$seed/cold.status")
[[ $revision =~ ^[1-9][0-9]*$ ]]
grep -Fq "\"revision\":$revision," "$run/lost.capacity"
grep -Fq '"generation":1,' "$run/lost.capacity"
hit outage 19000
quorum 25 quorum-status >"$run/outage.status"
cmp "$seed/cold.status" "$run/outage.status"
owner_stopped 2
move "$store" "$backup/original"
kit_run prepare-replacement 2 >"$run/candidate.pin" 2>"$run/candidate.err"
IFS= read -r new_pin <"$run/candidate.pin"
[[ $new_pin =~ ^[0-9a-f]{64}$ && $new_pin =~ [1-9a-f] ]] &&
    printf '%s\n' "$new_pin" | cmp -s - "$run/candidate.pin" || die 'expected one canonical candidate pin'
if grep -Fq -- "$new_pin" "$seed/cold.pins"; then die 'candidate reused an original pin'; fi
candidate_id=$(stat -c '%d:%i' -- "$store")
[[ $candidate_id != "$owner_id" ]]
control start "$unit"
wait_listener "$port"

# Prove a refused selection leaves the old placement reversible. Never reuse
# this cutback after selection or after an ambiguous command failure.
rc=0
quorum 25 quorum-replace 1 "$port" "$old_pin" "$new_pin" >"$run/refused.out" 2>"$run/refused.err" || rc=$?
[[ $rc == 1 && ! -s $run/refused.out ]] &&
    grep -Fq 'large quorum routers and copy workers require FORGE_CLUSTER_SPOOL_DIR' "$run/refused.err" ||
    die 'selection without coordinator scratch did not refuse as expected'
quorum 25 quorum-status >"$run/refused.status"
cmp "$seed/cold.status" "$run/refused.status"
stop_owner 2
move "$store" "$backup/candidate"
move "$backup/original" "$store"
[[ $(stat -c '%d:%i' -- "$store") == "$owner_id" ]]
control start "$unit"
wait_listener "$port"
capacity_ok rolled-back "$old_pin"
quorum 25 quorum-status >"$run/rolled-back.status"
cmp "$seed/cold.status" "$run/rolled-back.status"

stop_owner 2
move "$store" "$backup/original"
sha256sum "$backup/original/"{payload.v1.seg,index.large.v1.redb} >"$run/original.sha256"
move "$backup/candidate" "$store"
[[ $(stat -c '%d:%i' -- "$store") == "$candidate_id" ]]
control start "$unit"
wait_listener "$port"
coordinator=$run/coordinator quorum 150 quorum-replace 1 "$port" "$old_pin" "$new_pin" \
    >"$run/rebuild.out" 2>"$run/rebuild.err"
receipt_totals=$(grep -oE '"size":"[0-9]+"' "$run/before.receipts" |
    cut -d '"' -f 4 | awk '{ bytes += $1 } END { printf "%d %.0f\n", NR, bytes }')
read -r receipt_count logical_bytes <<<"$receipt_totals"
((receipt_count >= 2 && logical_bytes >= 134217759)) || die 'seeded inventory lost the large outputs'
printf 'state=active generation=2 covered=%s scanned=%s verified=%s logical_bytes=%s\n' \
    "$receipt_count" "$receipt_count" "$receipt_count" "$logical_bytes" |
    cmp -s - "$run/rebuild.out" || die 'rebuild coverage differs from the seeded inventory'
spool_entries=$(find "$run/coordinator" -mindepth 1 -maxdepth 1 -print -quit)
[[ -z $spool_entries ]] || die 'coordinator scratch is not empty after rebuild'

stop_owner 2
control start "$unit"
wait_listener "$port"
capacity_ok reopened "$new_pin"
grep -oE '"expected_member":"[0-9a-f]{64}"' "$run/reopened.capacity" >"$run/reopened.pins"
sed "s/$old_pin/$new_pin/" "$seed/cold.pins" >"$run/expected.pins"
cmp "$run/expected.pins" "$run/reopened.pins"
quorum 25 quorum-status >"$run/reopened.status"
grep -Fq '"state":"active",' "$run/reopened.status"
grep -Fq '"generation":2,' "$run/reopened.status"
grep -Fq '"groups":[[19101,19102,19103]],' "$run/reopened.status"
grep -Fq '"acks":2,' "$run/reopened.status"
grep -Fq '"repairs":0,' "$run/reopened.status"
grep -Fq '"worker_revision":null}' "$run/reopened.status"
inventory after
cmp "$run/before.receipts.rows" "$run/after.receipts.rows"
cmp "$run/before.actions.rows" "$run/after.actions.rows"
[[ $(control show "$pool" -p InvocationID --value) == "$pool_id" ]]
team_invocations >"$run/before-cold-restart.invocations"

# A fresh ingress with RAM disabled has never read the original data.
# With both surviving owners offline, the new pinned owner must serve it.
[[ -z $(listener "$other_port") ]] || die 'independent router port is occupied'
timeout -k 2s 350s env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
    FORGE_CLUSTER_SPOOL_DIR="$run/other-router" "$forge" quorum-router "$config" "$other_port" \
    >"$run/other-router.out" 2>"$run/other-router.err" &
router_pid=$!
ready_deadline=$((SECONDS + 25))
until grep -Fxq "127.0.0.1:$other_port" "$run/other-router.out" 2>/dev/null; do
    ((SECONDS < ready_deadline)) && kill -0 "$router_pid" || die 'independent router did not become ready'
    sleep .2
done
wait_listener "$other_port"
stop_owner 1
stop_owner 3
hit rebuilt "$other_port"
owner_stopped 1
owner_stopped 3

# Reopen all persisted roles through the source installer. Require a clean
# listener gap, new systemd invocations, and the same committed catalog cut.
kill -TERM "$router_pid"
wait "$router_pid" || :
router_pid=
timeout -k 2s 145s "$entry" stop >"$run/cold-restart.stop" 2>"$run/cold-restart.stop.err"
for stopped_port in 19000 "$other_port" {19101..19103} {2379..2384}; do
    sockets=$(listener "$stopped_port")
    [[ -z $sockets ]] || die "listener $stopped_port survived the full stop"
done
timeout -k 2s 145s "$entry" start >"$run/cold-restart.start" 2>"$run/cold-restart.start.err"
grep -Fxq grpc://127.0.0.1:19000 "$run/cold-restart.start"
team_invocations >"$run/cold-restart.invocations"
paste "$run/before-cold-restart.invocations" "$run/cold-restart.invocations" |
    awk 'NF != 2 || $1 == $2 {exit 1} END {if (NR != 7) exit 1}' || die 'expected seven fresh invocations'
[[ $(stat -c '%d:%i' -- "$store") == "$candidate_id" ]] || die 'cold restart changed the replacement directory'
capacity_ok cold-restart "$new_pin"
grep -oE '"expected_member":"[0-9a-f]{64}"' "$run/cold-restart.capacity" >"$run/cold-restart.pins"
cmp "$run/expected.pins" "$run/cold-restart.pins"
hit cold-restart 19000
quorum 25 quorum-status >"$run/cold-restart.status"
cmp "$run/reopened.status" "$run/cold-restart.status"
inventory cold-restart
cmp "$run/after.receipts.rows" "$run/cold-restart.receipts.rows"
cmp "$run/after.actions.rows" "$run/cold-restart.actions.rows"
sha256sum -c "$seed/bootstrap.sha256"
sha256sum -c "$run/original.sha256"
[[ $(stat -c '%d:%i' -- "$backup/original") == "$owner_id" ]]
printf '%s\n' 'Installed large replacement passed full cold restart and installed-endpoint Bazel replay.'
printf '%s\n' 'Installed large replacement passed old-pin rollback and new-pin-only Bazel replay.'
