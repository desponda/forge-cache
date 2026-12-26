#!/bin/bash
# Installed large append acceptance. Requires the large prepare-extra kit and growth binary.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_NET_OFFLINE=true
unset CDPATH FORGE_TEAM_PROFILE
die() { printf 'installed large growth: %s\n' "$*" >&2; exit 1; }

[[ $# == 4 && $1 == --disposable-user ]] ||
    die "usage: $0 --disposable-user ABS_BAZEL ABS_QUORUM_AUDIT ABS_EVIDENCE_PARENT"
[[ $(uname -s) == Linux && $EUID != 0 && -d $HOME && -O $HOME ]] ||
    die 'use a disposable unprivileged Linux account'
login=$(getent passwd "$EUID") || die 'cannot verify the user manager home'
IFS=: read -r _ _ _ _ _ login_home _ <<<"$login"
[[ $HOME == "$login_home" && $(realpath -e -- "$HOME") == "$HOME" ]] ||
    die 'HOME must be the canonical account home'
for file in "$2" "$3"; do
    [[ $file == /* && -f $file && -x $file ]] || die "expected an absolute executable: $file"
done
[[ $4 == /* && -d $4 && -O $4 && ! -L $4 ]] || die 'expected a private evidence parent'

bazel=$2 audit=$3
checkout=$(cd -- "$(dirname -- "$0")/../.." && pwd -P)
entry=$checkout/team-cache
root=$HOME/.local/state/forge-team-cache
bin=$HOME/.local/bin
service=$bin/forge-service
pool=forge-team-pool.service
kit=$HOME/.local/libexec/forge-team-cache
extra=forge-team-extra.target
extra_link=$HOME/.config/systemd/user/forge-team-backend.target.wants/$extra
units=$HOME/.config/systemd/user
for path in "$root" "$service" "$kit" "$extra_link" "$units/$pool" "$units/$extra" \
    "$units/forge-team-backend.target" "$units/forge-team-owner@.service" "$units/forge-team-voter@.service"; do
    [[ ! -e $path && ! -L $path ]] || die 'a prior or partial team installation exists'
done
for volume in "$HOME" "$4"; do
    free_kib=$(df -Pk -- "$volume" | awk 'END {print $4}')
    [[ $free_kib =~ ^[0-9]+$ ]] && ((free_kib >= 4194304)) ||
        die "need 4 GiB free on $volume, excluding the reused Cargo target"
done
run=$(mktemp -d "$4/forge-installed-growth.XXXXXXXX")
run=$(realpath -e -- "$run")
started=0
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    if ((started)); then
        timeout -k 2s 145s "$entry" stop >"$run/cleanup.out" 2>"$run/cleanup.err" || rc=1
    fi
    printf 'Installed growth evidence retained in %s\n' "$run"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 143' TERM HUP
trap 'exit 130' INT

start() {
    local phase=$1
    started=1
    timeout -k 2s 480s "$entry" start >"$run/$phase.start" 2>"$run/$phase.start.err"
    [[ $(cat "$run/$phase.start") == grpc://127.0.0.1:19000 ]]
}
stop() {
    local phase=$1
    timeout -k 2s 145s "$entry" stop >"$run/$phase.stop" 2>"$run/$phase.stop.err"
    started=0
}
voters() {
    local phase=$1 port
    timeout -k 1s 12s env -i PATH=/usr/bin:/bin LC_ALL=C "$HOME/.local/bin/etcdctl" \
        --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 \
        --dial-timeout=2s --command-timeout=5s endpoint health \
        >"$run/$phase.voters" 2>"$run/$phase.voters.err" ||
        die "$phase did not confirm all three voter endpoints"
    for port in 2379 2381 2383; do
        grep -Fq "http://127.0.0.1:$port is healthy: successfully committed proposal" \
            "$run/$phase.voters" "$run/$phase.voters.err" ||
            die "$phase did not confirm voter $port"
    done
}

build() (
    local phase=$1 upload=$2 file out scan=0 code=0
    cd "$run/project"
    [[ ! -e $run/$phase && ! -L $run/$phase ]] || die "output base already exists for $phase"
    (ulimit -f 262144; timeout -k 2s 300s env -i PATH=/usr/bin:/bin LC_ALL=C \
        HOME="$run/bazel-home" TMPDIR="$run/bazel-tmp" "$bazel" --ignore_all_rc_files --batch \
        --host_jvm_args=-Xmx512m --output_user_root="$run/bazel-user" --output_base="$run/$phase" \
        build --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
        --remote_cache=grpc://127.0.0.1:19000 "$upload" --noremote_cache_compression \
        --noexperimental_remote_cache_async --remote_download_outputs=all \
        --action_env=FORGE_GROWTH_RUSTC="$rustc" \
        --execution_log_json_file="$run/$phase.json" //:fixture) >"$run/$phase.log" 2>&1 || code=$?
    [[ $code == 0 ]] || die "$phase Bazel exited with $code"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$phase.log" || scan=$?
    [[ $scan == 1 ]] || die "could not verify a clean $phase build"
    out=$(realpath -e bazel-bin)
    [[ $out == "$run/$phase/"* ]] || die 'unexpected Bazel output base'
    for file in "$out"/{artifact.bin,companion.txt}; do
        [[ -f $file && ! -L $file ]] || die "$phase output is missing or is a symlink"
    done
    (cd "$out" && sha256sum -c "$run/expected.sha256") >"$run/$phase.digests"
)

control() { timeout -k 2s 45s systemctl --user "$@"; }
quorum() {
    local seconds=$1 verb=$2
    shift 2
    local -a scratch=()
    if [[ $verb == quorum-grow && ${copy_scratch-} ]]; then
        scratch=(FORGE_CLUSTER_SPOOL_DIR="$copy_scratch")
    fi
    timeout -k 2s "$seconds" env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
        "${scratch[@]}" "$service" "$verb" "$root/quorum.conf" "$@"
}

hit() {
    local phase=$1
    voters "$phase-before"
    build "$phase" --noremote_upload_local_results
    voters "$phase-after"
    timeout -k 2s 15s "$service" explain "$run/cold.json" "$run/$phase.json" >"$run/$phase.explain"
    grep -Eq '^Records before/after: 1/1 ' "$run/$phase.explain"
    grep -Fxq 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$run/$phase.explain"
    grep -Fxq 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$run/$phase.explain"
}

status() {
    local phase=$1 generation=$2 state=$3 groups=$4 destination=$5 field
    quorum 25 quorum-status >"$run/$phase.status"
    for field in "\"state\":\"$state\"" "\"generation\":$generation" '"acks":2' '"repairs":0' \
        "\"groups\":$groups" "\"destination\":$destination"; do
        # These fields in quorum-status precede another field. Include the
        # delimiter so generation 20 cannot match generation 2.
        grep -Fq -- "$field," "$run/$phase.status" || die "unexpected $phase status ($field)"
    done
}

inventory() {
    local phase=$1 kind
    for kind in receipts actions; do
        quorum 25 quorum-inventory "$kind" 16 - >"$run/$phase.$kind"
        sed -E 's/"(generation|placement_revision|revision)":[0-9]+/"\1":0/g' \
            "$run/$phase.$kind" >"$run/$phase.$kind.rows"
    done
}
same_rows() {
    cmp "$run/cold.receipts.rows" "$run/$1.receipts.rows"
    cmp "$run/cold.actions.rows" "$run/$1.actions.rows"
}
pins() {
    local phase=$1 count=$2
    quorum 25 quorum-capacity >"$run/$phase.capacity"
    grep -Fq '"complete":true' "$run/$phase.capacity"
    grep -oE '"expected_member":"[0-9a-f]{64}"' "$run/$phase.capacity" >"$run/$phase.pins"
    [[ $(wc -l <"$run/$phase.pins") == "$count" && $(sort -u "$run/$phase.pins" | wc -l) == "$count" ]]
}

invocations() {
    local count=$1 unit id slot
    local -a units=("$pool")
    for ((slot=1; slot<=count; slot++)); do units+=("forge-team-owner@$slot.service"); done
    for unit in "${units[@]}"; do
        id=$(control show "$unit" --property=InvocationID --value)
        [[ $id =~ ^[0-9a-f]{32}$ && $id != 00000000000000000000000000000000 ]] ||
            die "missing live invocation for $unit"
        printf '%s\n' "$id"
    done
}

volumes() {
    stat -c '%d:%i' -- "$root"/owner-{1,2,3,4,5,6} \
        "$root"/owner-{1,2,3,4,5,6}/{payload.v1.seg,index.large.v1.redb} \
        "$root"/router-scratch/worker-{0,1}
}

listener() { timeout -k 1s 3s ss -H -ltn "sport = :$((19100 + $1))"; }
owner_closed() {
    local slot=$1 sockets
    sockets=$(listener "$slot")
    [[ -z $sockets ]] || die "owner $slot still has a listener"
}
close_owner() {
    control stop "forge-team-owner@$1.service"
    owner_closed "$1"
}
ready_owner() {
    local slot=$1 sockets deadline=$((SECONDS + 20)) port=$((19100 + $1))
    while ((SECONDS < deadline)); do
        sockets=$(listener "$slot")
        if [[ $sockets == *"127.0.0.1:$port"* ]]; then return; fi
        sleep .2
    done
    die "owner $slot did not become ready"
}

check_isolated_owner() {
    local slot=$1 phase=$2 peer pin rc=0
    for peer in 1 2 3 4 5 6; do
        if [[ $peer != "$slot" ]]; then owner_closed "$peer"; fi
    done
    pin=${prepared_pins[slot-4]}
    quorum 25 quorum-capacity >"$run/$phase.capacity" 2>"$run/$phase.capacity.err" || rc=$?
    [[ $rc == 1 ]] && grep -Fq '"complete":false' "$run/$phase.capacity" &&
        grep -Fq "$(printf '"expected_member":"%s","port":%s,"status":"ok"' "$pin" "$((19100+slot))")" \
            "$run/$phase.capacity" &&
        [[ $(grep -oF '"status":"ok"' "$run/$phase.capacity" | wc -l) -eq 1 ]] ||
        die "$phase did not confirm only owner $slot at its provisioned pin"
}

rustc=$(rustc --print sysroot)/bin/rustc
[[ $rustc == /* && -x $rustc ]] || die 'expected an executable native rustc in the sysroot'
magic=$(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]')
[[ $magic == 7f454c46 ]] && grep -aFq 'A-server.jar' "$bazel" ||
    die 'use a standalone Linux Bazel executable'
mkdir "$run/project" "$run/coordinator" "$run/bazel-home" "$run/bazel-tmp"
[[ $(timeout -k 1s 20s env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/bazel-home" \
    "$bazel" --ignore_all_rc_files --version) == 'bazel 7.6.1' ]] ||
    die 'expected standalone Bazel 7.6.1'
cp -- "$checkout/test/try-forge/large/artifact.rs" "$run/project/artifact.rs"
printf 'workspace(name = "forge_installed_large_growth")\n' >"$run/project/WORKSPACE"
cat >"$run/project/BUILD" <<'BUILD'
genrule(
    name = "fixture",
    srcs = ["artifact.rs"],
    outs = ["artifact.bin", "companion.txt"],
    cmd = """
      tmp=$$(mktemp -d)
      trap 'rm -rf -- "$$tmp"' EXIT
      "$${FORGE_GROWTH_RUSTC}" --edition 2024 -C opt-level=2 "$(location artifact.rs)" -o "$$tmp/artifactgen"
      "$$tmp/artifactgen" "$(@D)/artifact.bin" "$(@D)/companion.txt"
    """,
)
BUILD
cat >"$run/expected.sha256" <<'DIGESTS'
bbb10cc5eeae8eb20b4cf6474af9a94c4c1304b87d17eb23a611960db85df43c  artifact.bin
3b37dfc249b1f6a13a981414097b13e374ab17df591eecb8f0b71d595e3dcfa5  companion.txt
DIGESTS

triple=19104,19105,19106
source_groups='[[19101,19102,19103]]'
all_groups='[[19101,19102,19103],[19104,19105,19106]]'
# The fixture digests have zero-based placement-v1 ranks 24915 and 46584.
# With weights [1,2] the old group retains ranks 0 through 21844.
weight=2
FORGE_TEAM_PROFILE=large start first
voters initial
grep -Fxq forge-team-cache-large-v1 "$root/bootstrap.complete"
sha256sum "$root/quorum.conf" >"$run/bootstrap.sha256"
status initial 1 active "$source_groups" null
inventory initial
timeout -k 2s 10s "$audit" large-action empty "$run/initial.status" "$run/initial.receipts" "$run/initial.actions"
pins initial 3
invocations 3 >"$run/first.invocations"
build cold --remote_upload_local_results
voters cold
status cold 1 active "$source_groups" null
inventory cold
timeout -k 2s 10s "$audit" large-action seeded "$run/cold.status" "$run/cold.receipts" "$run/cold.actions"

timeout -k 2s 145s "$kit" "$root" "$bin" prepare-extra >"$run/prepare-extra.out" 2>"$run/prepare-extra.err"
mapfile -t prepared_rows <"$run/prepare-extra.out"
# The kit prints the pre-provisioning status before the three pin rows.
[[ ${#prepared_rows[@]} == 4 && ${prepared_rows[0]} == "$(cat "$run/cold.status")" ]] ||
    die 'expected unchanged status and three provisioned pins'
declare -a prepared_pins=()
for slot in 4 5 6; do
    line=${prepared_rows[slot-3]}
    port=$((19100+slot))
    [[ $line =~ ^slot=$slot\ port=$port\ pin=([0-9a-f]{64})$ ]] ||
        die "invalid provisioned pin for owner $slot"
    prepared_pins+=("${BASH_REMATCH[1]}")
done
control enable --now "$extra" >"$run/extra-start.out" 2>"$run/extra-start.err"
for slot in 4 5 6; do ready_owner "$slot"; done
# Missing coordinator scratch must fail before publishing any prepare.
rc=0
quorum 25 quorum-grow 1 "$weight" "$triple" >"$run/no-scratch.out" 2>"$run/no-scratch.err" || rc=$?
[[ $rc == 1 && ! -s $run/no-scratch.out ]] &&
    grep -Fq 'large quorum routers and copy workers require FORGE_CLUSTER_SPOOL_DIR' "$run/no-scratch.err" ||
    die 'grow did not refuse a missing coordinator spool'
quorum 25 quorum-status >"$run/no-scratch.status"
cmp "$run/cold.status" "$run/no-scratch.status"

quorum 45 quorum-prepare 1 "$weight" "$triple" >"$run/prepare.out" 2>"$run/prepare.err"
status prepared 1 copying "$source_groups" "[$triple]"
grep -Eq "\"weight\":$weight([,}])" "$run/prepared.status"
quorum 25 quorum-capacity >"$run/prepared.capacity"
copy_scratch="$run/coordinator" quorum 140 quorum-grow 1 "$weight" "$triple" >"$run/grow.out" 2>"$run/grow.err"
status expanded 2 active "$all_groups" null
inventory expanded
same_rows expanded
pins expanded 6
printf '"expected_member":"%s"\n' "${prepared_pins[@]}" >"$run/provisioned.pins"
tail -n 3 "$run/expanded.pins" >"$run/expanded-appended.pins"
cmp "$run/provisioned.pins" "$run/expanded-appended.pins"
head -n 3 "$run/expanded.pins" >"$run/expanded-original.pins"
cmp "$run/initial.pins" "$run/expanded-original.pins"
volumes >"$run/expanded.volumes"
invocations 6 >"$run/expanded.invocations"
head -n 4 "$run/expanded.invocations" >"$run/expanded-original.invocations"
cmp "$run/first.invocations" "$run/expanded-original.invocations"
hit expanded-hit

stop expanded
start reopened
voters reopened
sha256sum -c "$run/bootstrap.sha256"
status reopened 2 active "$all_groups" null
inventory reopened
same_rows reopened
pins reopened 6
cmp "$run/expanded.pins" "$run/reopened.pins"
volumes >"$run/reopened.volumes"
cmp "$run/expanded.volumes" "$run/reopened.volumes"
invocations 6 >"$run/reopened.invocations"
paste "$run/expanded.invocations" "$run/reopened.invocations" |
    awk 'NF != 2 || $1 == $2 {exit 1} END {if (NR != 7) exit 1}'
# Exclude historical copies. Each fresh build has exactly one owner available
# and the installed large pool has no payload RAM cache.
for slot in 1 2 3 4 5 6; do close_owner "$slot"; done
for slot in 4 5 6; do
    control start "forge-team-owner@$slot.service"
    ready_owner "$slot"
    check_isolated_owner "$slot" "owner-$slot-before"
    hit "reopened-owner-$slot"
    check_isolated_owner "$slot" "owner-$slot-after"
    close_owner "$slot"
done
stop reopened
printf '%s\n' 'Installed large expansion passed exact Bazel reads from each reopened appended owner.'
