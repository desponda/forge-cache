#!/usr/bin/env bash
set -euo pipefail
umask 077

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/start.sh"
if [[ $(uname -s) == Darwin ]]; then
    sha256sum() { shasum -a 256 "$@"; }
    # macOS has no procfs. Model process observations for the live fake
    # children here; the recycled-PID fixture supplies a different birth.
    child_stat() {
        builtin kill -0 "$1" 2>/dev/null || return 1
        child_state=S child_parent=$launcher_pid child_birth=$1
    }
fi

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
refuse() {
    if "$@"; then printf 'unexpected acceptance by %s\n' "$1" >&2; exit 1; fi
}

expected=(19001 19002 19003 19004)
roster=$scratch/placement.v1
write_roster() {
    local digest
    printf '%s\n' "${roster_header:-forge-disposable-sha256-v1}" "$@" >"$roster"
    digest=$(sha256sum <"$roster")
    printf 'sha256 %s\n' "${digest%% *}" >>"$roster"
}
rows=()
for slot in 0 1 2 3; do
    rows+=("${expected[$slot]} $(printf '%064x' "$((slot + 1))")")
done

write_roster "${rows[@]}"
read_roster "$roster" "${expected[@]}"
[[ ${pins[*]} == "$(printf '%064x %064x %064x %064x' 1 2 3 4)" ]]
refuse read_roster "$roster" 20001 20002 20003 20004
refuse read_roster "$roster" 19002 19001 19003 19004
write_roster "${rows[@]:0:3}" "19004 ${rows[0]#19001 }"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}"
printf '\n' >>"$roster"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}"
printf '\0' >>"$roster"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}"
sed 's/sha256 ./sha256 g/' "$roster" >"$scratch/tampered"
refuse read_roster "$scratch/tampered" "${expected[@]}"
ln -s "$roster" "$scratch/linked"
refuse read_roster "$scratch/linked" "${expected[@]}"

roster_header='forge-disposable-sha256-v2 3'
retired_a="retired 2 $(printf '%064x' 5)"
retired_b="retired 2 $(printf '%064x' 6)"
write_roster "${rows[@]}" "$retired_a" "$retired_b"
read_roster "$roster" "${expected[@]}"
[[ $roster_generation == 3 ]]
[[ ${pins[*]} == "$(printf '%064x %064x %064x %064x' 1 2 3 4)" ]]
refuse read_roster "$roster" 20001 20002 20003 20004
write_roster "${rows[@]}" "$retired_a"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}" "$retired_a" "$retired_a"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}" "retired 2 $(printf '%064x' 1)" "$retired_b"
refuse read_roster "$roster" "${expected[@]}"
write_roster "${rows[@]}" "$retired_a" "retired 4 $(printf '%064x' 6)"
refuse read_roster "$roster" "${expected[@]}"
roster_header='forge-disposable-sha256-v2 03'
write_roster "${rows[@]}" "$retired_a" "$retired_b"
refuse read_roster "$roster" "${expected[@]}"

history=()
for ((pin=5; pin<=260; pin++)); do
    history+=("retired 0 $(printf '%064x' "$pin")")
done
roster_header='forge-disposable-sha256-v2 257'
write_roster "${rows[@]}" "${history[@]}"
read_roster "$roster" "${expected[@]}"
[[ $roster_generation == 257 ]]
roster_header='forge-disposable-sha256-v2 258'
write_roster "${rows[@]}" "${history[@]}" "retired 0 $(printf '%064x' 261)"
refuse read_roster "$roster" "${expected[@]}"

for slot in 0 1 2 3; do
    mkdir -- "$scratch/owner-$slot"
    touch -- "$scratch/owner-$slot/"{payload.v1.seg,index.v1.redb}
done
existing_owners "$scratch"
rm -- "$scratch/owner-2/index.v1.redb"
refuse existing_owners "$scratch"
[[ ! -e $scratch/owner-2/index.v1.redb ]]
ln -s "$scratch/owner-1/index.v1.redb" "$scratch/owner-2/index.v1.redb"
refuse existing_owners "$scratch"
rm -- "$scratch/owner-2/"{payload.v1.seg,index.v1.redb}
rmdir -- "$scratch/owner-2"
refuse existing_owners "$scratch"
[[ ! -e $scratch/owner-2 ]]

# The Rust command owns validation. A plausible report with a failed
# process status cannot let the launcher start a router or publish readiness.
(
    cat >"$scratch/fake-forge" <<'FAKE'
#!/bin/bash
[[ $# == 3 && $1 == disposable-capacity && $3 == --require-writable ]] || exit 2
printf '%s\n' '{"complete":true,"copies":1,"observed_owners":4}'
[[ $2 == success ]]
FAKE
    chmod +x "$scratch/fake-forge"
    timeout() {
        [[ $1 == -k && $2 == 2s && $3 == 10s ]] || return 2
        shift 3
        "$@"
    }
    clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
    accepted=$(check_capacity "$scratch/fake-forge" success) || exit 3
    [[ -z $accepted ]] || exit 4
    if check_capacity "$scratch/fake-forge" failure >"$scratch/failed-ready" \
        2>"$scratch/failed-ready.err"; then
        exit 99
    fi
    exit 98
) || [[ $? == 1 ]]
[[ ! -s $scratch/failed-ready ]]
grep -q 'enrolled writable owner pins' "$scratch/failed-ready.err"

# Simulate a child exiting after its own readiness, while the router
# was starting. Do not announce the address for a partial startup.
(
    launcher_pid=${BASHPID:-$}
    router_pid=200 router_birth=200
    owner_pids=(101 102 103 104) owner_births=(101 102 103 104)
    child_stat() {
        child_parent=$launcher_pid child_state=S child_birth=$1
        case $1 in
            "$gone") return 1 ;;
            "$reused") child_birth=999 ;;
        esac
    }
    gone= reused=
    [[ $(announce_router 19000) == 127.0.0.1:19000 ]]
    for pid in "${owner_pids[@]}" "$router_pid"; do
        for state in gone reused; do
            gone= reused=
            printf -v "$state" '%s' "$pid"
            refuse announce_router 19000 >"$scratch/premature"
            [[ ! -s $scratch/premature ]]
        done
    done
)
# Exercise real child signals without starting Forge or binding any ports.
# Trace TERM dispatch so simultaneous shutdown cannot pass by scheduler luck.
(
    ready_dir=$(mktemp -d "$scratch/children.XXXXXXXX")
    clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
    launcher_pid=${BASHPID:-$$}
    router_pid= router_birth= launching=0 stop_requested=0
    owner_pids=() owner_births=()
    trap cleanup EXIT
    launch owner 19001 /bin/bash -c '
        trap "printf stopped >\"\$1\"; exit" TERM
        printf "127.0.0.1:19001\n"
        while :; do sleep .1; done
    ' bash "$scratch/owner-stopped"
    launch router 19000 /bin/bash -c '
        trap "printf drained >\"\$1\"; exit" TERM
        printf "127.0.0.1:19000\n"
        while :; do sleep .1; done
    ' bash "$scratch/router-drained"
    kill() {
        if [[ $1 == -TERM && $2 == "${owner_pids[0]}" && ! -f $scratch/router-drained ]]; then
            printf 'owner was signalled before router drain\n' >"$scratch/early-owner-stop"
        fi
        builtin kill "$@"
    }
    printf '%s\n' "$router_pid" "${owner_pids[0]}" >"$scratch/pids"
)
[[ $(cat "$scratch/router-drained") == drained ]]
[[ $(cat "$scratch/owner-stopped") == stopped ]]
[[ ! -e $scratch/early-owner-stop ]]
while IFS= read -r pid; do
    refuse kill -0 "$pid" 2>/dev/null
done <"$scratch/pids"
# An owner may stop while the launcher keeps serving. Its PID can later
# identify another process. Intercept a stale TERM without signaling anyone.
(
    ready_dir=$(mktemp -d "$scratch/departed.XXXXXXXX")
    clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
    launcher_pid=${BASHPID:-$$}
    router_pid= router_birth= launching=0 stop_requested=0
    owner_pids=() owner_births=()
    trap cleanup EXIT
    launch owner 19001 /bin/bash -c '
        trap "exit 0" TERM
        printf "127.0.0.1:19001\n"
        while :; do sleep .1; done
    '
    departed=${owner_pids[0]}
    builtin kill -TERM "$departed"
    deadline=$((SECONDS + 5))
    while builtin kill -0 "$departed" 2>/dev/null; do
        ((SECONDS < deadline)) || exit 1
        sleep .1
    done
    child_stat() {
        [[ $1 == "$departed" ]] || return 1
        child_state=S child_parent=$launcher_pid child_birth=recycled
    }
    kill() {
        if [[ $1 == -TERM && $2 == "$departed" ]]; then
            printf 'TERM sent to a departed owner\n' >"$scratch/stale-owner-term"
            return 0
        fi
        builtin kill "$@"
    }
)
[[ ! -e $scratch/stale-owner-term ]] || {
    cat "$scratch/stale-owner-term" >&2
    exit 1
}
printf '%s\n' FORGE_DISPOSABLE_START_FIXTURES_PASS
