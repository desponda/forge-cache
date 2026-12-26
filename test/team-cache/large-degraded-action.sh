#!/bin/bash
# Real Bazel publication through an opt-in router beside the strict installed pool.
set -euo pipefail
umask 077
export LC_ALL=C CARGO_NET_OFFLINE=true
unset CDPATH FORGE_TEAM_PROFILE FORGE_LARGE_ACTION_ACKS
die() { printf 'installed degraded action: %s\n' "$*" >&2; exit 1; }

[[ $# == 4 && $1 == --disposable-user ]] ||
    die "usage: $0 --disposable-user ABS_BAZEL ABS_QUORUM_AUDIT ABS_EVIDENCE_PARENT"
[[ $(uname -s) == Linux && $EUID != 0 && -d $HOME && -O $HOME ]] ||
    die 'use a disposable unprivileged Linux account'
[[ $4 == /* && -d $4 && -O $4 && ! -L $4 ]] || die 'expected a private evidence parent'
for tool in "$2" "$3"; do [[ $tool == /* && -x $tool ]] || die "expected absolute executable: $tool"; done
bazel=$2 audit=$3
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
checkout=$(cd -- "$here/../.." && pwd -P)
entry=$checkout/team-cache
bin=$HOME/.local/bin
root=$HOME/.local/state/forge-team-cache
config=$root/quorum.conf
forge=$bin/forge-service
pool=forge-team-pool.service
ingress=19007
state_dir=$root/owner-2
artifact=d311f2e9cf93e8a39968d5cff44cc2ddb7b8f71a673e3286e7e943cca1fb8206
artifact_size=16777222
log_hash=f4efd9e388a12b73f9d16beb93e2bf40cb27d77f4371ee93775009961f90072f
log_size=22
source "$checkout/test/guest/quorum-growth/debt.sh"

"$checkout/deploy/team/forge-team-cache" "$root" "$bin" volume-check
for path in "$HOME" "${root%/*}" "$4"; do
    free=$(df -Pk -- "$path" | awk 'END { print $4 }')
    [[ $free =~ ^[0-9]+$ ]] && ((free >= 4194304)) || die "need 4 GiB free on $path"
done
run=$(mktemp -d "$4/forge-installed-degraded-action.XXXXXXXX")
run=$(realpath -e -- "$run")
mkdir "$run/seed" "$run/router-scratch" "$run/project" "$run/debt"
started=0 router_pid=
stop_router() {
    if [[ -n $router_pid ]]; then
        kill -TERM "$router_pid" 2>/dev/null || :
        wait "$router_pid" || :
        router_pid=
    fi
}
team() { timeout -k 2s 145s "$entry" "$1" >"$run/$2.$1" 2>"$run/$2.$1.err"; }
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    stop_router
    if ((started)); then team stop cleanup || rc=1; fi
    printf 'Installed degraded action evidence retained in %s\n' "$run"
    exit "$rc"
}
trap 'printf "installed degraded action failed at line %s\n" "$LINENO" >&2' ERR
trap cleanup EXIT
trap 'exit 143' HUP TERM
trap 'exit 130' INT

bash "$here/large.sh" --disposable-user "$bazel" "$audit" "$run/seed" >"$run/seed.log" 2>&1
shopt -s nullglob
seeds=("$run/seed"/forge-installed-large.*)
[[ ${#seeds[@]} == 1 ]] || die 'expected one stopped installed seed'
seed=${seeds[0]}
checksum=$(sha256sum "$config")
fingerprint=${checksum%% *}

control() { timeout -k 2s 45s systemctl --user "$@"; }
quorum() {
    local verb=$1
    shift
    timeout -k 1s 10s env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
        "$forge" "$verb" "$config" "$@"
}
listener() { timeout -k 1s 3s ss -H -ltn "sport = :$1"; }
owner_stopped() {
    local slot=$1 sockets status
    sockets=$(listener "$((19100 + slot))")
    status=$(control show "forge-team-owner@$slot.service" -p ActiveState,MainPID --all)
    [[ -z $sockets && $'\n'$status$'\n' == *$'\nActiveState=inactive\n'* &&
        $'\n'$status$'\n' == *$'\nMainPID=0\n'* ]] || die "owner $slot is still running"
}
stop_owner() {
    control stop "forge-team-owner@$1.service"
    owner_stopped "$1"
}
pool_invocation() {
    local id
    id=$(control show "$pool" -p InvocationID --value)
    [[ $id =~ ^[0-9a-f]{32}$ && $id =~ [1-9a-f] ]] || die 'missing pool invocation'
    printf '%s\n' "$id"
}

cp -- "$seed/project/WORKSPACE" "$run/project/WORKSPACE"
cat >"$run/project/BUILD" <<'BUILD'
genrule(
    name = "fixture",
    srcs = ["variant"],
    outs = ["artifact.bin"],
    cmd = "(if grep -qx fresh $(location variant); then head -c 16777216 /dev/zero; fi) > $@ && " +
          "cat $(location variant) >> $@ && " +
          "printf 'forge-degraded-log-v1\n' && printf 'forge-degraded-log-v1\n' >&2",
)
BUILD
build() (
    local phase=$1 port=$2 upload=$3 hits=$4 local_runs=$5 dir warn=0
    cd "$run/project"
    [[ ! -e $run/$phase && ! -L $run/$phase ]] || die "output base already exists for $phase"
    (ulimit -f 262144; timeout -k 2s 150s env -i PATH=/usr/bin:/bin LC_ALL=C \
        HOME="$seed/bazel-home" TMPDIR="$seed/bazel-tmp" "$bazel" --ignore_all_rc_files --batch \
        --host_jvm_args=-Xmx512m --output_user_root="$seed/bazel-user" --output_base="$run/$phase" \
        build --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
        --remote_cache="grpc://127.0.0.1:$port" "$upload" --noremote_cache_compression \
        --noexperimental_remote_cache_async --remote_download_outputs=all \
        --execution_log_json_file="$run/$phase.json" //:fixture) >"$run/$phase.log" 2>&1
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)' "$run/$phase.log" || warn=$?
    [[ $warn == 1 ]] || die "unclean $phase Bazel build"
    dir=$(realpath -e bazel-bin)
    [[ $dir == "$run/$phase/"* && -f $dir/artifact.bin && ! -L $dir/artifact.bin ]] ||
        die "unexpected $phase output"
    if [[ $phase == warmup ]]; then
        cmp "$run/project/variant" "$dir/artifact.bin"
    else
        [[ $(stat -c %s -- "$dir/artifact.bin") == "$artifact_size" ]]
        (cd "$dir" && sha256sum -c "$run/artifact.sha256") >"$run/$phase.hashes"
    fi
    timeout -k 1s 15s "$forge" explain "$seed/cold.json" "$run/$phase.json" >"$run/$phase.explain"
    grep -Eq '^Records before/after: 1/1 ' "$run/$phase.explain"
    grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $local_runs | remote executions: 0 | unknown outcomes: 0" "$run/$phase.explain"
)
inventory() {
    local phase=$1 kind
    for kind in receipts actions; do
        quorum quorum-inventory "$kind" 16 - >"$run/$phase.$kind"
        grep -Fq '"next_cursor":null' "$run/$phase.$kind"
        grep -oE '\{[^{}]*"sha256":"[0-9a-f]{64}"[^{}]*\}' "$run/$phase.$kind" |
            sort >"$run/$phase.$kind.rows"
    done
}
field() { sed -nE "s/.*\"$2\":\"?([0-9a-f]+)\"?[,}].*/\1/p" <<<"$1"; }
receipt() { grep -F "\"sha256\":\"$1\"" "$2" | grep -F "\"size\":\"$3\""; }
debt_range() {
    timeout -k 1s 8s env -i PATH=/usr/bin:/bin LC_ALL=C "$bin/etcdctl" \
        --endpoints=http://127.0.0.1:2379,http://127.0.0.1:2381,http://127.0.0.1:2383 \
        --dial-timeout=2s --command-timeout=5s --write-out=json \
        get /forge/v1/d --prefix --consistency=l --limit=8
}
debt_pair() {
    debt_expect_pair "$1" "$2" "$run/debt"
}
assert_debt() {
    local phase=$1 limit=$2 expected=$3
    debt_range >"$run/$phase.debt"
    debt_range_rows "$run/$phase.debt" "$limit" >"$run/$phase.debt.rows"
    awk 'NR > 1 {print $1, $2}' "$run/$phase.debt.rows" | sort >"$run/$phase.debt.actual"
    sort "$expected" | cmp -s - "$run/$phase.debt.actual" || die "incorrect $phase debt ledger"
}
healthy() {
    local phase=$1
    quorum quorum-capacity >"$run/$phase.capacity"
    grep -Fq '"complete":true,' "$run/$phase.capacity"
    grep -oE '"expected_member":"[0-9a-f]{64}"' "$run/$phase.capacity" >"$run/$phase.pins"
    cmp "$seed/cold.pins" "$run/$phase.pins"
}

started=1
team start initial
grep -Fxq grpc://127.0.0.1:19000 "$run/initial.start"
original_pool=$(pool_invocation)
original_store=$(stat -c '%d:%i' -- "$state_dir")
printf 'warmup\n' >"$run/project/variant"
build warmup 19000 --remote_upload_local_results 0 1
quorum quorum-status >"$run/warmup.status"
grep -Fq '"repairs":0,' "$run/warmup.status"
inventory warmup
receipt "$log_hash" "$run/warmup.receipts.rows" "$log_size" >"$run/prewarmed-log"
[[ $(wc -l <"$run/prewarmed-log") -eq 1 ]] || die 'expected one healthy common log receipt'
printf 'fresh\n' >"$run/project/variant"
printf '%s  artifact.bin\n' "$artifact" >"$run/artifact.sha256"

stop_owner 2
sockets=$(listener "$ingress")
[[ -z $sockets ]] || die 'opt-in router port is occupied'
# Cold dial disk owner 2 while it is absent. The normal pool stays in its
# installed environment, and repair can also run there.
timeout -k 2s 240s env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2 \
    FORGE_LARGE_ACTION_ACKS=2 FORGE_CLUSTER_SPOOL_DIR="$run/router-scratch" \
    "$forge" quorum-router "$config" "$ingress" >"$run/router.out" 2>"$run/router.err" &
router_pid=$!
deadline=$((SECONDS + 25))
until grep -Fxq "127.0.0.1:$ingress" "$run/router.out"; do
    kill -0 "$router_pid" 2>/dev/null && ((SECONDS < deadline)) || die 'opt-in router did not become ready'
    sleep .2
done
build published "$ingress" --remote_upload_local_results 0 1
owner_stopped 2
[[ $(pool_invocation) == "$original_pool" ]] || die 'installed pool restarted during the outage'
inventory published
for kind in receipts actions; do
    comm -23 "$run/warmup.$kind.rows" "$run/published.$kind.rows" >"$run/removed.$kind"
    [[ ! -s $run/removed.$kind ]] || die "prior $kind changed during publication"
    comm -13 "$run/warmup.$kind.rows" "$run/published.$kind.rows" >"$run/new.$kind"
done
[[ $(wc -l <"$run/new.actions") -eq 1 ]] || die 'expected one new published action'
action=$(cat "$run/new.actions")
action_hash=$(field "$action" sha256)
action_size=$(field "$action" size)
action_revision=$(field "$action" mod_revision)
[[ $action_hash =~ ^[0-9a-f]{64}$ && $action_size =~ ^[1-9][0-9]*$ &&
    $action_revision =~ ^[1-9][0-9]*$ ]] || die 'invalid published action identity'
# Output and known common log are the only expected distinct dependencies.
[[ $(field "$action" dependency_count) == 2 &&
    $(field "$action" dependency_bytes) == $((artifact_size + log_size)) &&
    $(field "$action" closure_sha256) == cf3e82cb72df3217d1b8f334cb6c675b43c067b1d89380bacb14f601b4e8a833 ]] ||
    die 'published action has the wrong dependency closure'

artifact_row=$(receipt "$artifact" "$run/new.receipts" "$artifact_size")
artifact_revision=$(field "$artifact_row" mod_revision)
[[ $artifact_revision =~ ^[1-9][0-9]*$ && $artifact_revision -lt $action_revision ]] ||
    die 'artifact receipt did not precede its action'
# Bazel can also publish its exact Action and a small Command. Keep that
# control explicit rather than assuming an upload produces only one row.
: >"$run/ticket.expected"
auxiliaries=0 action_blob=0 tickets=0
while IFS= read -r row; do
    hash=$(field "$row" sha256)
    size=$(field "$row" size)
    [[ $hash =~ ^[0-9a-f]{64}$ && $size =~ ^[1-9][0-9]{0,8}$ ]] || die 'invalid receipt pair'
    if [[ $hash != "$artifact" ]]; then
        ((size <= 4096)) || die 'unexpected new large receipt'
        auxiliaries=$((auxiliaries + 1))
        if [[ $hash == "$action_hash" && $size == "$action_size" ]]; then action_blob=1; fi
    fi
    printf -v pair '%s%016x' "$hash" "$size"
    debt_pair "2f666f7267652f76312f642f$pair" "$fingerprint" >>"$run/ticket.expected"
    tickets=$((tickets + 1))
done <"$run/new.receipts"
((auxiliaries <= 2 && (auxiliaries == 0 || action_blob == 1))) || die 'unexpected Bazel auxiliary receipts'
printf -v log_pair '%s%016x' "$log_hash" "$log_size"
debt_pair "2f666f7267652f76312f642f$log_pair" "$fingerprint" >>"$run/ticket.expected"
tickets=$((tickets + 1))
printf -v count '%016x' "$tickets"
debt_pair 2f666f7267652f76312f64656274 "$count" >>"$run/ticket.expected"
assert_debt published "$((tickets + 1))" "$run/ticket.expected"
quorum quorum-status >"$run/published.status"
before_actions=$(field "$(cat "$run/warmup.status")" actions)
before_objects=$(field "$(cat "$run/warmup.status")" objects)
[[ $before_actions =~ ^[1-9][0-9]*$ && $before_objects =~ ^[1-9][0-9]*$ ]] ||
    die 'missing warmup accounting'
sed -e "s/\"actions\":$before_actions,/\"actions\":$((before_actions + 1)),/" \
    -e "s/\"objects\":$before_objects,/\"objects\":$((before_objects + 1 + auxiliaries)),/" \
    -e "s/\"repairs\":0,/\"repairs\":$tickets,/" "$run/warmup.status" |
    cmp -s - "$run/published.status" || die 'publication changed the placement or unexpected accounting'
printf -v pair '%s%016x' "$artifact" "$artifact_size"
key=$(debt_bytes "2f666f7267652f76312f642f$pair" | base64 -w0)
awk -v key="$key" -v receipt="$artifact_revision" -v action="$action_revision" '
    $1 == key && $3 == receipt && $4 > receipt && $4 < action {found++}
    END {exit !(found == 1)}
' "$run/published.debt.rows" || die 'artifact ticket was not refreshed by publication'

build outage-hit 19000 --noremote_upload_local_results 1 0
owner_stopped 2
[[ $(pool_invocation) == "$original_pool" ]] || die 'installed pool restarted before the cross-router hit'
stop_router
control start forge-team-owner@2.service
deadline=$((SECONDS + 120))
until quorum quorum-health >"$run/repaired.health" 2>"$run/repaired.health.err" &&
      timeout -k 1s 5s "$audit" large-health "$run/repaired.health" >"$run/repaired.audit"; do
    ((SECONDS < deadline)) || die 'repair did not converge on the original owner'
    sleep 1
done
[[ $(stat -c '%d:%i' -- "$state_dir") == "$original_store" ]] || die 'owner did not strictly reopen its original directory'
healthy repaired
debt_pair 2f666f7267652f76312f64656274 0000000000000000 >"$run/zero.expected"
assert_debt repaired 1 "$run/zero.expected"

# There is no RAM on this pool and uploads are disabled. With both other
# owners down, exact materialization requires the repaired pin's bytes.
stop_owner 1
stop_owner 3
build repaired-only 19000 --noremote_upload_local_results 1 0
owner_stopped 1
owner_stopped 3

team stop cold
started=0
for port in 19000 "$ingress" {19101..19103} {2379..2384}; do
    sockets=$(listener "$port")
    [[ -z $sockets ]] || die "listener $port survived the full stop"
done
started=1
team start cold
grep -Fxq grpc://127.0.0.1:19000 "$run/cold.start"
[[ $(pool_invocation) != "$original_pool" ]] || die 'pool did not cold reopen'
healthy cold
build cold-hit 19000 --noremote_upload_local_results 1 0
inventory cold
for kind in receipts actions; do cmp "$run/published.$kind.rows" "$run/cold.$kind.rows"; done
assert_debt cold 1 "$run/zero.expected"
sha256sum -c "$seed/bootstrap.sha256"
team stop final
started=0
printf '%s\n' 'Installed large degraded ActionCache passed strict-pool outage hit, repaired-owner readback, and cold replay.'
