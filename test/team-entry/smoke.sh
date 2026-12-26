#!/bin/sh
# Exercise the entrypoint as a user. The checkout, home, tools and bus are private doubles.
set -eu
umask 077
here=$(CDPATH= cd -- "$(dirname "$0")" && pwd -P)
source=$(CDPATH= cd -- "${1:-"$here/../.."}" && pwd -P)
[ -x "$source/team-cache" ] || {
    printf 'missing executable entrypoint at %s/team-cache\n' "$source" >&2
    exit 1
}
[ "$(uname -s)" = Linux ] && [ "$(id -u)" -ne 0 ] || {
    printf '%s\n' 'run the team entrypoint fixture as an unprivileged Linux user' >&2
    exit 1
}
runner=$(command -v timeout)
root=$(mktemp -d /tmp/forge-team-entry.XXXXXXXX)
root=$(realpath "$root")
pending=
cleanup() {
    if [ -n "$pending" ]; then
        kill -TERM "$pending" 2>/dev/null || :
        wait "$pending" 2>/dev/null || :
    fi
    rm -rf -- "$root"
}
trap cleanup 0
trap 'exit 1' HUP INT TERM

fail() {
    printf '%s: %s\n' "${fixture##*/}" "$*" >&2
    if [ -f "$fixture/events" ]; then cat "$fixture/events" >&2; fi
    if [ -f "$fixture/stdout" ]; then cat "$fixture/stdout" >&2; fi
    if [ -f "$fixture/stderr" ]; then cat "$fixture/stderr" >&2; fi
    exit 1
}

mock() {
    {
        printf '#!/bin/sh\nfixture=%s\n' "$fixture"
        cat "$here/mock.sh"
    } >"$1"
    chmod 700 "$1"
}

case_setup() {
    fixture=$root/$1
    checkout=$fixture/checkout
    home=$fixture/home
    units=$home/.config/systemd/user
    state=$home/.local/state/forge-team-cache
    mkdir -p "$checkout/native/service" "$checkout/deploy" "$home/.local/bin" \
        "$units" "$fixture/bin" "$fixture/runtime" "$fixture/tmp"
    cp "$source/team-cache" "$checkout/team-cache"
    cp "$source/native/service/Cargo.toml" "$source/native/service/Cargo.lock" "$checkout/native/service/"
    cp -R "$source/deploy/team" "$checkout/deploy/team"
    for tool in systemctl journalctl systemd-analyze cargo rustc git uname ss cc ar forge-double; do
        mock "$fixture/bin/$tool"
    done
    mock "$checkout/deploy/team/forge-team-cache"
    mock "$home/.local/bin/etcd"
    mock "$home/.local/bin/etcdctl"
    printf 'original unrelated unit\n' >"$units/unrelated.service"
    cp "$units/unrelated.service" "$fixture/unrelated.original"
    : >"$fixture/active-unrelated"
    : >"$fixture/events"
    mode normal
}

mode() { printf '%s\n' "$1" >"$fixture/mode"; }

run() (
    cd "$checkout" || exit 1
    exec "$runner" -k 2 20 env -i HOME="$home" USER=forge-entry-fixture \
        PATH="$fixture/bin:/usr/bin:/bin" LC_ALL=C TMPDIR="$fixture/tmp" \
        XDG_RUNTIME_DIR="$fixture/runtime" XDG_CONFIG_HOME="$home/.config" \
        XDG_STATE_HOME="$home/.local/state" CARGO_NET_OFFLINE=true \
        DBUS_SESSION_BUS_ADDRESS="unix:path=$fixture/no-user-bus" \
        DBUS_SYSTEM_BUS_ADDRESS="unix:path=$fixture/no-system-bus" \
        FORGE_TEAM_PROFILE="${team_profile-}" \
        ./team-cache "$@"
)

succeeds() {
    run "$@" >"$fixture/stdout" 2>"$fixture/stderr" || fail "$* unexpectedly failed"
    no_unexpected
}

refuses() {
    diagnostic=$1
    shift
    code=0
    run "$@" >"$fixture/stdout" 2>"$fixture/stderr" || code=$?
    [ "$code" -ne 0 ] || fail "$* unexpectedly succeeded"
    [ "$code" -ne 124 ] && [ "$code" -ne 137 ] || fail "$* exceeded the fixture deadline"
    grep -Eiq -- "$diagnostic" "$fixture/stderr" || fail "missing $diagnostic diagnostic for $*"
    no_unexpected
}

no_unexpected() {
    if grep -q '^unexpected:' "$fixture/events"; then fail 'unexpected stub invocation'; fi
}

unchanged_unrelated() {
    cmp -s "$fixture/unrelated.original" "$units/unrelated.service" || fail 'unrelated unit changed'
    [ -f "$fixture/active-unrelated" ] || fail 'unrelated unit stopped'
}

stopped() {
    for unit in backend pool owner@1 owner@2 owner@3 voter@1 voter@2 voter@3; do
        [ ! -e "$fixture/active-$unit" ] || fail "stop returned with $unit still active"
    done
}

before() {
    first=$(grep -n -m 1 -E -- "$1" "$fixture/events" | cut -d: -f1)
    second=$(grep -n -m 1 -E -- "$2" "$fixture/events" | cut -d: -f1)
    [ -n "$first" ] && [ -n "$second" ] && [ "$first" -lt "$second" ] ||
        fail "expected $1 before $2"
}

no_provision() {
    [ ! -e "$state" ] || fail 'prerequisite failure created state'
    if grep -Eq '^(kit:(bootstrap|enroll)|systemctl:start:)' "$fixture/events"; then
        fail 'prerequisite failure started work'
    fi
    unchanged_unrelated
}

mutations() {
    grep -E '^(kit:(bootstrap|enroll)|systemctl:(start|stop|enable|disable|daemon-reload):)' \
        "$fixture/events" || :
}

case_setup help
mode not-linux
succeeds --help
for verb in start status stop; do
    grep -Eq "(^|[^a-z])$verb([^a-z]|$)" "$fixture/stdout" || fail "help omits $verb"
done
[ ! -s "$fixture/events" ] || fail 'help touched a prerequisite or service'
refuses 'usage|unknown|command' unknown
refuses 'usage|argument|takes' start unexpected
no_provision

case_setup os
mode not-linux
refuses 'Linux' start
no_provision

for missing in etcd etcdctl; do
    case_setup "missing-$missing"
    rm "$home/.local/bin/$missing"
    refuses "$missing" start
    no_provision
done

for wrong in etcd etcdctl; do
    case_setup "wrong-$wrong"
    mode "wrong-$wrong"
    refuses '3\.7\.5|version' start
    no_provision
done

case_setup no-manager
mode no-manager
refuses 'systemd|systemctl|user manager|bus' start
no_provision

case_setup cargo-fails
mode cargo-fails
refuses 'cargo|build|Forge' start
[ ! -s "$fixture/stdout" ] || fail 'Cargo failure produced endpoint output'
grep -Fq 'Preparing the release service with Cargo.' "$fixture/stderr" || fail 'missing Cargo phase'
if grep -Fq 'Waiting for the team endpoint' "$fixture/stderr"; then fail 'reported startup after Cargo failed'; fi
no_provision

case_setup rustc-fails
mode rustc-fails
refuses 'rustc could not start.*working native Rust toolchain' start
[ ! -s "$fixture/stdout" ] && [ ! -e "${state%/*}" ] || fail 'rustc failure created state or endpoint output'
if grep -q '^cargo:' "$fixture/events"; then fail 'Cargo ran after rustc failed'; fi
no_provision

case_setup verify-fails
mode verify-fails
refuses 'verif|systemd' start
no_provision

case_setup reload-fails
mode reload-fails
refuses 'reload|systemd|systemctl' start
if grep -Eq '^(kit:enroll|systemctl:start:)' "$fixture/events"; then
    fail 'enrollment or unit startup followed a failed reload'
fi
unchanged_unrelated

case_setup occupied-port
mode occupied
refuses 'port.*occupied|listener' start
no_provision

case_setup foreign-unit
mode foreign-unit
refuses 'refusing.*unit|outside' start
no_provision

case_setup conflicting-unit
printf 'already present and unrelated to this checkout\n' >"$units/forge-team-pool.service"
cp "$units/forge-team-pool.service" "$fixture/conflict.original"
refuses 'refus|mismatch|exist|conflict|overwrite' start
cmp -s "$fixture/conflict.original" "$units/forge-team-pool.service" || fail 'clobbered a conflicting unit'
no_provision

case_setup extra-dependency
mode extra-dependency
refuses 'unexpected fresh backend dependency' start
no_provision

case_setup existing-bootstrap
mkdir "$home/.local/state" "$state"
printf 'preserve this bootstrap even without a complete root\n' >"$state/quorum.conf"
cp "$state/quorum.conf" "$fixture/config.original"
refuses 'bootstrap|state|quorum\.conf|exist' start
cmp -s "$fixture/config.original" "$state/quorum.conf" || fail 'existing bootstrap changed'
if grep -Eq '^(kit:(bootstrap|enroll)|systemctl:start:)' "$fixture/events"; then
    fail 'incomplete root was retried or started'
fi

case_setup bootstrap-fails
mode bootstrap-fails
refuses 'bootstrap|provision' start
[ -f "$state/owner-1/preserve" ] && [ ! -e "$state/quorum.conf" ] ||
    fail 'failed bootstrap did not preserve its original partial root'
if grep -Eq '^(kit:enroll|systemctl:start:)' "$fixture/events"; then
    fail 'follow-on work ran after bootstrap failed'
fi

case_setup fresh
mode gated
run start >"$fixture/stdout" 2>"$fixture/stderr" &
pending=$!
attempt=0
while [ ! -f "$fixture/polling" ] && [ "$attempt" -lt 200 ]; do
    kill -0 "$pending" 2>/dev/null || fail 'start returned without waiting for endpoint readiness'
    sleep 0.02
    attempt=$((attempt + 1))
done
[ -f "$fixture/polling" ] || fail 'no readiness observation'
[ -f "$fixture/active-pool" ] || fail 'readiness gate did not observe the started pool'
[ ! -s "$fixture/stdout" ] || fail 'wrote to stdout before endpoint readiness'
: >"$fixture/release"
wait "$pending" || fail 'gated startup failed after readiness became available'
pending=
no_unexpected
printf '%s\n' 'grpc://127.0.0.1:19000' | cmp -s - "$fixture/stdout" || fail 'start stdout differs from the ready endpoint'
printf '%s\n' \
    'team-cache: Checking systemd and local prerequisites.' \
    'team-cache: Preparing the release service with Cargo. A first build can take a while.' \
    'team-cache: Preparing the initial team stores and pinned roster.' \
    'team-cache: Waiting for the team endpoint and health checks.' >"$fixture/progress.expected"
grep '^team-cache:' "$fixture/stderr" >"$fixture/progress.observed"
cmp -s "$fixture/progress.expected" "$fixture/progress.observed" || fail 'first-start progress differs'
if grep -q '^kit:volume-check$' "$fixture/events"; then fail 'guard-off start checked for a dedicated mount'; fi
before '^etcd:version$' '^kit:bootstrap$'
before '^etcdctl:version$' '^kit:bootstrap$'
before '^cargo:build .*--locked' '^kit:bootstrap$'
before '^kit:bootstrap$' '^systemctl:start:.*forge-team-backend\.target'
before '^systemctl:start:.*forge-team-backend\.target' '^kit:enroll$'
before '^kit:enroll$' '^systemctl:start:.*forge-team-pool\.service'
[ -s "$state/quorum.conf" ] && [ -s "$state/owner-1/preserve" ] || fail 'incomplete root'
cmp -s "$fixture/bin/forge-double" "$home/.local/bin/forge-service" || fail 'installed a different service binary'
cp "$state/quorum.conf" "$fixture/config.original"
cp "$state/owner-1/preserve" "$fixture/owner.original"
for unit in "$source/deploy/team/"*.target "$source/deploy/team/"*.service; do
    cmp -s "$unit" "$units/${unit##*/}" || fail "missing or altered ${unit##*/}"
done
unchanged_unrelated

mode normal
prior=$(mutations)
succeeds status
grep -Fxq 'mock team status, health and capacity' "$fixture/stdout" || fail 'status omitted the kit report'
[ "$(mutations)" = "$prior" ] || fail 'status mutated the running installation'
succeeds summary
grep -Fxq 'Capacity observation: complete' "$fixture/stdout" || fail 'summary omitted the installed service report'
if grep -q 'mock team status' "$fixture/stdout"; then fail 'summary emitted the scriptable status report'; fi
[ "$(mutations)" = "$prior" ] || fail 'summary mutated the running installation'
succeeds status
grep -Fxq 'mock team status, health and capacity' "$fixture/stdout" || fail 'summary changed later status output'
succeeds start
printf '%s\n' 'grpc://127.0.0.1:19000' | cmp -s - "$fixture/stdout" || fail 'repeat start stdout differs from the ready endpoint'
if grep -Fq 'Preparing the initial team stores' "$fixture/stderr"; then fail 'repeat start announced fresh provisioning'; fi
[ "$(grep -c '^kit:bootstrap$' "$fixture/events")" -eq 1 ] || fail 'repeat start bootstrapped again'
[ "$(grep -c '^kit:enroll$' "$fixture/events")" -eq 1 ] || fail 'repeat start enrolled again'
cmp -s "$fixture/config.original" "$state/quorum.conf" || fail 'repeat start replaced the bootstrap'
mode stop-gated
run stop >"$fixture/stdout" 2>"$fixture/stderr" &
pending=$!
attempt=0
while kill -0 "$pending" 2>/dev/null && [ ! -f "$fixture/stop-polling" ] && [ "$attempt" -lt 400 ]; do
    sleep 0.02
    attempt=$((attempt + 1))
done
if [ -f "$fixture/stop-polling" ]; then
    [ -f "$fixture/draining" ] && [ ! -e "$fixture/active-backend" ] ||
        fail 'stop gate did not observe services draining after the target stopped'
    kill -0 "$pending" 2>/dev/null || fail 'stop returned before the draining services stopped'
    : >"$fixture/stop-release"
fi
wait "$pending" || fail 'stop unexpectedly failed'
pending=
contract_status=0
(stopped) || contract_status=1
no_unexpected
cmp -s "$fixture/config.original" "$state/quorum.conf" || fail 'stop changed the bootstrap'
cmp -s "$fixture/owner.original" "$state/owner-1/preserve" || fail 'stop changed the owner store'
unchanged_unrelated
prior=$(mutations)
code=0
run status >"$fixture/stdout" 2>"$fixture/stderr" || code=$?
[ "$code" -ne 0 ] || fail 'stopped status unexpectedly succeeded'
[ "$code" -ne 124 ] && [ "$code" -ne 137 ] || fail 'stopped status exceeded the fixture deadline'
no_unexpected
[ "$(mutations)" = "$prior" ] || fail 'status restarted the stopped cache'

mode normal
succeeds start
grep -Fxq 'grpc://127.0.0.1:19000' "$fixture/stdout" || fail 'restarted cache lacks the ready endpoint'
[ "$(grep -c '^kit:bootstrap$' "$fixture/events")" -eq 1 ] || fail 'restart bootstrapped again'
[ "$(grep -c '^kit:enroll$' "$fixture/events")" -eq 1 ] || fail 'restart enrolled again'
cmp -s "$fixture/config.original" "$state/quorum.conf" || fail 'restart replaced the bootstrap'
cmp -s "$fixture/owner.original" "$state/owner-1/preserve" || fail 'restart changed the owner store'
succeeds stop
stopped

case_setup stale-status
succeeds start
grep -q '^readiness:pool$' "$fixture/events" || fail 'missing previous readiness observation'
[ -f "$fixture/active-pool" ] && [ -f "$fixture/active-backend" ] || fail 'incomplete stale-status setup'
# Only the pool exits. Its earlier readiness remains in the stub journal.
rm "$fixture/active-pool"
prior=$(mutations)
refuses 'team pool is inactive' status
grep -Fxq 'mock team status, health and capacity' "$fixture/stdout" || fail 'catalog and owners were not healthy in the stale-status case'
if grep -Fxq 'grpc://127.0.0.1:19000' "$fixture/stdout"; then fail 'status announced the stopped endpoint'; fi
[ "$(mutations)" = "$prior" ] || fail 'status changed units after the pool exited'
refuses 'team pool is inactive' summary
grep -Fxq 'Capacity observation: complete' "$fixture/stdout" || fail 'summary lost healthy detached backend diagnostics'
if grep -Fxq 'grpc://127.0.0.1:19000' "$fixture/stdout"; then fail 'summary announced the stopped endpoint'; fi
[ "$(mutations)" = "$prior" ] || fail 'summary changed units after the pool exited'
succeeds stop
stopped

case_setup summary-race
succeeds start
prior=$(mutations)
mode summary-partial
refuses 'lack a complete capacity observation' summary
grep -Fxq 'Capacity observation: incomplete' "$fixture/stdout" || fail 'partial summary omitted its report'
grep -Fxq 'Port 19102: transport error' "$fixture/stdout" || fail 'partial summary omitted the failed owner'
[ "$code" -eq 1 ] || fail 'summary discarded the observer exit status'
for failure in summary-invocation-changes summary-pool-exits; do
    mode "$failure"
    refuses 'invocation or readiness changed during the summary check' summary
    grep -Fxq 'Capacity observation: complete' "$fixture/stdout" || fail "summary lost diagnostics during $failure"
    [ "$(mutations)" = "$prior" ] || fail "summary mutated the installation during $failure"
done
succeeds stop
stopped

case_setup status-race
succeeds start
prior=$(mutations)
for failure in invocation-changes unready exits-during-check; do
    mode "$failure"
    refuses 'invocation|readiness|inactive' status
    grep -Fxq 'mock team status, health and capacity' "$fixture/stdout" ||
        fail "status lost backend diagnostics during $failure"
    [ "$(mutations)" = "$prior" ] || fail "status mutated the installation during $failure"
done
mode normal
succeeds stop
stopped

case_setup health-fails
mode health-fails
refuses 'health|capacity|check' start
if grep -Fq 'grpc://127.0.0.1:19000' "$fixture/stdout"; then fail 'announced a failed health check'; fi

case_setup changed-invocation
mode invocation-changes
refuses 'invocation|readiness' start
if grep -Fq 'grpc://127.0.0.1:19000' "$fixture/stdout"; then fail 'trusted the previous pool invocation'; fi

case_setup enroll-fails
mode enroll-fails
refuses 'enroll|quorum|bootstrap' start
before '^systemctl:start:.*forge-team-backend\.target' '^kit:enroll$'
before '^kit:enroll$' '^systemctl:stop:.*forge-team-backend\.target'
if grep -Eq '^systemctl:start:.*forge-team-pool\.service' "$fixture/events"; then
    fail 'pool started after a failed enrollment'
fi
stopped
grep -Fxq 'partial quorum bootstrap' "$state/quorum.conf" || fail 'discarded ambiguous enrollment state'
unchanged_unrelated

case_setup large-bootstrap-fails
team_profile=large
mode bootstrap-fails
refuses 'bootstrap|provision' start
cp "$state/owner-1/preserve" "$fixture/preserved"
prior=$(mutations)
mode normal
refuses 'state is missing or incomplete' start
[ "$(mutations)" = "$prior" ] || fail 'large restart retried an incomplete bootstrap'
cmp "$fixture/preserved" "$state/owner-1/preserve" || fail 'large retry changed the preserved root'
[ ! -e "$state/bootstrap.complete" ] && [ ! -e "$state/quorum.conf" ] || fail 'retry enrolled incomplete state'
team_profile=

volume_marker=.forge-team-data-volume
enroll_volume() {
    mkdir -p "${state%/*}"
    printf '%s\n' '2876102b-56af-4ad5-b35e-27d9d39d968a' >"$home/.local/bin/$volume_marker"
    cp "$home/.local/bin/$volume_marker" "${state%/*}/$volume_marker"
}
no_install_work() {
    [ ! -s "$fixture/stdout" ] || fail 'data-volume refusal printed an endpoint'
    if grep -Eq '^(cargo:|kit:(bootstrap|enroll)|systemctl:(daemon-reload|start):)' "$fixture/events"; then
        fail 'data-volume refusal allowed build, provisioning or service startup'
    fi
}
case_setup mount-missing
printf '%s\n' '2876102b-56af-4ad5-b35e-27d9d39d968a' >"$home/.local/bin/$volume_marker"
mode mount-unavailable
refuses 'required data volume is unavailable' start
[ ! -e "${state%/*}" ] || fail 'missing mount created state parent'
no_install_work

case_setup mount-policy-interrupted
enroll_volume
mv "$home/.local/bin/$volume_marker" "$fixture/operator-copy"
refuses 'required data volume is unavailable' start
no_install_work
[ ! -e "$state" ] || fail 'lone volume marker allowed provisioning'

case_setup mount-lost-during-build
enroll_volume
mode mount-lost-during-build
refuses 'required data volume is unavailable' start
before '^kit:volume-check$' '^cargo:build'
[ ! -e "$home/.local/bin/forge-service" ] && [ ! -e "$state" ] || fail 'published service or state after mount loss'
if grep -Eq '^(kit:(bootstrap|enroll)|systemctl:(daemon-reload|start):)' "$fixture/events"; then
    fail 'mounted preflight was trusted after the build'
fi

case_setup mount-swapped-during-build
enroll_volume
mode mount-swapped-during-build
refuses 'required data volume changed while preparing' start
[ "$(grep -c '^kit:volume-check$' "$fixture/events")" -eq 2 ] || fail 'mount swap did not reach the second check'
[ ! -e "$home/.local/bin/forge-service" ] && [ ! -e "$state" ] || fail 'published service or state on replacement'
[ ! -e "$fixture/original-state-parent/forge-team-cache" ] || fail 'provisioned the detached state parent'
if grep -Eq '^(kit:(bootstrap|enroll)|systemctl:(daemon-reload|start):)' "$fixture/events"; then
    fail 'matching marker allowed a different state parent after the build'
fi

case_setup mount-stopped
enroll_volume
team_profile=large
succeeds start
before '^kit:volume-check$' '^cargo:build'
succeeds stop
stopped
cp "$state/quorum.conf" "$fixture/config.original"
cp "$state/owner-1/preserve" "$fixture/owner.original"
: >"$fixture/events"
mode mount-unavailable
refuses 'required data volume is unavailable' start
no_install_work
mode normal
succeeds start
[ "$(grep -c '^kit:volume-check$' "$fixture/events")" -ge 3 ] || fail 'mount was not rechecked on reopen'
if grep -Eq '^kit:(bootstrap|enroll)$' "$fixture/events"; then fail 'mounted restart provisioned again'; fi
cmp "$fixture/config.original" "$state/quorum.conf"
cmp "$fixture/owner.original" "$state/owner-1/preserve"
succeeds stop
stopped

case_setup enrolled-root-missing
enroll_volume
team_profile=large
succeeds start
succeeds stop
stopped
mv "$state" "$fixture/original-root"
cp "$fixture/original-root/quorum.conf" "$fixture/config.original"
cp "$fixture/original-root/owner-1/preserve" "$fixture/owner.original"
: >"$fixture/events"
refuses 'installed team state root is missing' start
grep -qx 'kit:volume-check' "$fixture/events" || fail 'missing root skipped the enrolled mount check'
no_install_work
[ ! -e "$state" ] || fail 'missing root was re-created on the enrolled mount'
cmp "$fixture/config.original" "$fixture/original-root/quorum.conf"
cmp "$fixture/owner.original" "$fixture/original-root/owner-1/preserve"
stopped
mv "$fixture/original-root" "$state"
succeeds start
if grep -Eq '^kit:(bootstrap|enroll)$' "$fixture/events"; then fail 'restored root provisioned again'; fi
cmp "$fixture/config.original" "$state/quorum.conf"
cmp "$fixture/owner.original" "$state/owner-1/preserve"
succeeds stop
team_profile=

case_setup enrolled-state-parent-missing
succeeds start
succeeds stop
stopped
mv "${state%/*}" "$fixture/original-state-parent"
: >"$fixture/events"
refuses 'installed team state root is missing' start
no_install_work
[ ! -e "${state%/*}" ] || fail 'missing state parent was re-created'

case_setup mount-observation-live
enroll_volume
succeeds start
succeeds status
succeeds summary
cp "$state/quorum.conf" "$fixture/config.original"
rm "${state%/*}/$volume_marker"
for fault in missing mismatched; do
    if [ "$fault" = mismatched ]; then
        printf '%s\n' '5e510287-fde1-4fc8-91fa-f75ce459cded' >"${state%/*}/$volume_marker"
    fi
    : >"$fixture/events"
    for observation in status summary; do
        refuses 'required data-volume marker is missing or different' "$observation"
        [ ! -s "$fixture/stdout" ] || fail "$observation emitted a report with a $fault marker"
    done
    if grep -q '^forge:quorum-summary' "$fixture/events"; then fail 'summary bypassed the mount policy'; fi
    [ -f "$fixture/active-pool" ] && [ -f "$fixture/active-backend" ] ||
        fail 'observation stopped the live installation'
    [ -z "$(mutations)" ] || fail 'observation mutated the installation'
    cmp "$fixture/config.original" "$state/quorum.conf"
done
succeeds stop
stopped
cmp "$fixture/config.original" "$state/quorum.conf"

case_setup status-mount-missing
enroll_volume
succeeds start
succeeds stop
stopped
mv "${state%/*}" "$fixture/original-state-parent"
mode mount-unavailable
for observation in status summary; do
    : >"$fixture/events"
    refuses 'stub data-volume verification failed' "$observation"
    grep -qx 'kit:volume-check' "$fixture/events" || fail 'observation did not diagnose the mount'
    if grep -Eq '^kit:(check|summary)$' "$fixture/events"; then fail 'observation invoked the quorum'; fi
    no_install_work
    [ ! -e "${state%/*}" ] || fail 'observation re-created the missing mountpoint'
done

case_setup mount-bootstrap-interrupted
enroll_volume
mode bootstrap-fails
refuses 'bootstrap failed' start
cp "$state/owner-1/preserve" "$fixture/owner.original"
: >"$fixture/events"
mode normal
refuses 'state is missing or incomplete' start
grep -qx 'kit:volume-check' "$fixture/events" || fail 'partial rerun skipped mount validation'
no_install_work
cmp "$fixture/owner.original" "$state/owner-1/preserve"
[ ! -e "$state/bootstrap.complete" ] && [ ! -e "$state/quorum.conf" ] ||
    fail 'interrupted guarded bootstrap was adopted'
team_profile=

case_setup standard-then-large
succeeds start
succeeds stop
stopped
cp "$state/quorum.conf" "$fixture/config.original"
prior=$(mutations)
team_profile=large
refuses 'requested profile does not match' start
[ "$(mutations)" = "$prior" ] || fail 'large opt-in repurposed standard state'
cmp "$fixture/config.original" "$state/quorum.conf" || fail 'large opt-in rewrote the standard bootstrap'
grep -Fxq forge-team-cache-v1 "$state/bootstrap.complete" || fail 'standard marker changed'
team_profile=

case_setup large
team_profile=large
succeeds start
printf '%s\n' 'grpc://127.0.0.1:19000' | cmp -s - "$fixture/stdout" || fail 'large start stdout differs from the ready endpoint'
grep -Fq 'Preparing the initial team stores' "$fixture/stderr" || fail 'large start omitted fresh provisioning progress'
grep -Fxq forge-team-cache-large-v1 "$state/bootstrap.complete" || fail 'large installer lost the profile'
succeeds stop
stopped
team_profile=standard
prior=$(mutations)
refuses 'requested profile does not match' start
[ "$(mutations)" = "$prior" ] || fail 'profile mismatch mutated the installation'
team_profile=
mv "$state/router-scratch/worker-0" "$fixture/retained-scratch"
ln -s "$fixture/retained-scratch" "$state/router-scratch/worker-0"
refuses 'missing or invalid installed scratch directory' start
[ "$(mutations)" = "$prior" ] || fail 'invalid scratch mutated the installation'
rm "$state/router-scratch/worker-0"
mv "$fixture/retained-scratch" "$state/router-scratch/worker-0"
succeeds start
printf '%s\n' 'grpc://127.0.0.1:19000' | cmp -s - "$fixture/stdout" || fail 'large restart stdout differs from the ready endpoint'
if grep -Fq 'Preparing the initial team stores' "$fixture/stderr"; then fail 'large restart announced fresh provisioning'; fi
succeeds status
[ "$(grep -c '^kit:bootstrap$' "$fixture/events")" -eq 1 ] || fail 'large restart bootstrapped again'
[ "$(grep -c '^kit:enroll$' "$fixture/events")" -eq 1 ] || fail 'large restart enrolled again'
succeeds stop
stopped

[ "$contract_status" -eq 0 ] || exit "$contract_status"
printf '%s\n' 'team-cache offline entrypoint checks passed'
