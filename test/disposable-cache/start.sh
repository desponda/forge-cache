#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C
unset CDPATH

usage() {
    cat <<'HELP'
Usage: start.sh --new /absolute/private/cache [BASE_PORT]
       start.sh --resume /absolute/private/cache [BASE_PORT]

Set FORGE_SERVICE to the service executable, or put forge-service on PATH.
Requires Linux, Bash 4.4+, coreutils, flock, and ss.
The default base is 19000. The router uses the base and the four standard
owners use the next four ports, all on IPv4 loopback. Resume requires the
original base and the currently enrolled stores. Use a fresh path for --new.
This foreground launcher prints 127.0.0.1:PORT after pinned startup checks.
Point Bazel at grpc://127.0.0.1:PORT. Stop with Ctrl-C or SIGTERM.
An interrupted initialization is preserved for inspection.

To replace a lost disk, stop the launcher and fence the old owner and mount.
Verify the new mount, then run prepare-member only on its fresh owner path.
Keep the router stopped and start the candidate and survivors manually at
their enrolled ports with FORGE_REQUIRE_EXISTING_STORE=1 and
FORGE_PREFILL_SOURCE=1. Keep the candidate isolated from writes. Use the
current roster generation (1 for v1) and sha256sum of the full placement.v1:
  forge-service disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN
SLOT is zero-based. After confirmation, stop the manually started owners and
run --resume with the same root and base. Resume never prepares a blank disk.
HELP
}

die() { printf 'disposable launcher: %s\n' "$*" >&2; exit 1; }
absent() { [[ ! -e $1 && ! -L $1 ]]; }
owned_dir() { [[ -d $1 && ! -L $1 && -O $1 ]]; }
owned_file() { [[ -f $1 && ! -L $1 && -O $1 ]]; }

store_pair() {
    owned_dir "$1" && owned_file "$1/payload.v1.seg" && owned_file "$1/index.v1.redb"
}

existing_owners() {
    local slot
    for slot in 0 1 2 3; do
        store_pair "$1/owner-$slot" || return 1
    done
}

valid_pin() { [[ $1 =~ ^[0-9a-f]{64}$ && $1 =~ [1-9a-f] ]]; }

# Read the bounded canonical roster. Rust checks its database binding,
# validates the transition, and pins every owner RPC.
read_roster() {
    local file=$1 slot port pin row checksum line last generation seen=' '
    shift
    local -a rows=()
    owned_file "$file" || return 1
    while IFS= read -r row; do rows+=("$row"); done < <(head -c 32769 -- "$file")
    ((${#rows[@]} >= 6)) || return 1
    if [[ ${rows[0]} == forge-disposable-sha256-v1 ]]; then
        generation=1
    elif [[ ${rows[0]} =~ ^forge-disposable-sha256-v2\ ([1-9][0-9]{0,2})$ ]]; then
        generation=${BASH_REMATCH[1]}
        ((generation >= 2 && generation <= 257)) || return 1
    else
        return 1
    fi
    ((${#rows[@]} == generation + 5)) || return 1
    last=$((${#rows[@]} - 1))

    pins=()
    for slot in 0 1 2 3; do
        port=$1
        shift
        row=${rows[$((slot + 1))]}
        pin=${row#"$port "}
        [[ $row == "$port $pin" && $seen != *" $pin "* ]] && valid_pin "$pin" || return 1
        seen+="$pin "
        pins+=("$pin")
    done
    for ((line=5; line<last; line++)); do
        [[ ${rows[line]} =~ ^retired\ [0-3]\ ([0-9a-f]{64})$ ]] || return 1
        pin=${BASH_REMATCH[1]}
        [[ $seen != *" $pin "* ]] && valid_pin "$pin" || return 1
        seen+="$pin "
    done
    checksum=$(printf '%s\n' "${rows[@]:0:last}" | sha256sum) || return 1
    [[ ${rows[last]} == "sha256 ${checksum%% *}" ]] &&
        cmp -s -- "$file" <(printf '%s\n' "${rows[@]}") || return 1
    roster_generation=$generation
}

check_capacity() {
    # Capacity opens the authority exclusively. This must run before the
    # router starts. Forge validates report coverage and writability.
    timeout -k 2s 10s "${clean[@]}" "$1" disposable-capacity "$2" --require-writable >/dev/null ||
        die 'all four enrolled writable owner pins must pass the capacity check'
}

check_ports() {
    local port listeners
    for port do
        listeners=$(timeout -k 1s 2s ss -Hltn "sport = :$port") ||
            die "could not inspect port $port"
        [[ -z $listeners ]] || die "port $port is occupied"
    done
}

child_stat() {
    local pid=$1 stat
    local -a fields
    IFS= read -r stat 2>/dev/null <"/proc/$pid/stat" || return 1
    [[ ${stat%% *} == "$pid" ]] || return 1
    # The suffix after the last ") " starts at proc stat field 3.
    read -r -a fields <<<"${stat##*) }"
    ((${#fields[@]} >= 20)) && [[ ${fields[19]} =~ ^[0-9]+$ ]] || return 1
    child_state=${fields[0]} child_parent=${fields[1]} child_birth=${fields[19]}
}

same_child() {
    local child_state child_parent child_birth
    child_stat "$1" &&
        [[ $child_parent == "$launcher_pid" && $child_birth == "$2" && $child_state != [ZXx] ]]
}

wait_for_exit() {
    local pid=$1 birth=$2 deadline=$3 child_state child_parent child_birth
    while same_child "$pid" "$birth" && ((SECONDS < deadline)); do sleep .1; done
    if same_child "$pid" "$birth"; then
        printf 'disposable launcher: service %s did not drain; forcing shutdown\n' "$pid" >&2
        kill -KILL "$pid" 2>/dev/null || :
        deadline=$((SECONDS + 2))
        while same_child "$pid" "$birth" && ((SECONDS < deadline)); do sleep .1; done
        if ! kill -0 "$pid" 2>/dev/null; then wait "$pid" || :; fi
        return 1
    fi
    # If procfs cannot establish the state of a live PID, do not block on it.
    if ! child_stat "$pid" && kill -0 "$pid" 2>/dev/null; then return 1; fi
    wait "$pid"
}

cleanup() {
    local rc=$? pid birth deadline slot
    trap - EXIT
    trap '' HUP INT TERM
    # An admitted router request can still need an owner during gRPC drain.
    if [[ -n $router_pid ]]; then
        if same_child "$router_pid" "$router_birth"; then kill -TERM "$router_pid" 2>/dev/null || :; fi
        wait_for_exit "$router_pid" "$router_birth" "$((SECONDS + 35))" || rc=1
    fi
    for slot in "${!owner_pids[@]}"; do
        pid=${owner_pids[slot]} birth=${owner_births[slot]}
        if same_child "$pid" "$birth"; then kill -TERM "$pid" 2>/dev/null || :; fi
    done
    deadline=$((SECONDS + 35))
    for slot in "${!owner_pids[@]}"; do
        wait_for_exit "${owner_pids[slot]}" "${owner_births[slot]}" "$deadline" || rc=1
    done
    rm -rf -- "$ready_dir"
    exit "$rc"
}

on_signal() {
    if ((launching)); then
        stop_requested=$1
    else
        exit "$1"
    fi
}

launch() {
    local role=$1 port=$2 deadline line child child_state child_parent child_birth
    shift 2
    : >"$ready_dir/$port"
    launching=1
    "${clean[@]}" "$@" >"$ready_dir/$port" &
    child=$!
    child_stat "$child" && [[ $child_parent == "$launcher_pid" ]] ||
        die "could not identify service on port $port"
    if [[ $role == router ]]; then
        router_pid=$child router_birth=$child_birth
    else
        owner_pids+=("$child")
        owner_births+=("$child_birth")
    fi
    launching=0
    if ((stop_requested)); then exit "$stop_requested"; fi
    local expected_birth=$child_birth
    deadline=$((SECONDS + 20))
    while ((SECONDS < deadline)); do
        same_child "$child" "$expected_birth" || die "service on port $port exited before readiness"
        if IFS= read -r line <"$ready_dir/$port"; then
            [[ $line == "127.0.0.1:$port" ]] || die "unexpected readiness on port $port"
            same_child "$child" "$expected_birth" || die "service on port $port exited at readiness"
            return 0
        fi
        sleep .1
    done
    die "service on port $port did not become ready"
}

announce_router() {
    local slot
    for slot in 0 1 2 3; do
        same_child "${owner_pids[$slot]}" "${owner_births[$slot]}" || return 1
    done
    same_child "$router_pid" "$router_birth" || return 1
    printf '127.0.0.1:%s\n' "$1"
}

main() {
    if [[ $# == 1 && $1 == --help ]]; then usage; return; fi
    if [[ $# != 2 && $# != 3 ]]; then usage >&2; exit 2; fi
    local mode=$1 root=$2 base=${3-19000} leaf parent forge slot port output
    local -a ports prepared=()
    case $mode in --new|--resume) ;; *) usage >&2; exit 2 ;; esac
    [[ $(uname -s) == Linux && $EUID != 0 ]] || die 'requires unprivileged Linux'
    ((BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 4))) ||
        die 'requires Bash 4.4 or later'
    for tool in timeout flock realpath sha256sum ss; do
        command -v "$tool" >/dev/null || die "missing $tool"
    done
    [[ $base =~ ^[1-9][0-9]{3,4}$ ]] && ((base >= 1024 && base <= 65531)) ||
        die 'base port must be in 1024..65531'
    ports=("$((base + 1))" "$((base + 2))" "$((base + 3))" "$((base + 4))")
    forge=$(command -v -- "${FORGE_SERVICE:-forge-service}") &&
        forge=$(realpath -e -- "$forge") && [[ -f $forge && -x $forge ]] ||
        die 'set FORGE_SERVICE to the Forge service executable'

    leaf=${root##*/}
    [[ $root == /* && -n $leaf && $leaf != . && $leaf != .. && $root != *$'\n'* ]] ||
        die 'expected an absolute named cache path'
    parent=${root%/*}
    [[ -n $parent ]] || parent=/
    [[ $(realpath -e -- "$parent") == "$parent" && -d $parent ]] ||
        die 'cache parent must exist at its canonical path'
    root=${parent%/}/$leaf
    check_ports "$base" "${ports[@]}"
    if [[ $mode == --new ]]; then
        absent "$root" && mkdir -m 700 -- "$root" || die 'new cache path must be absent'
    fi
    owned_dir "$root" && [[ $(stat -c %a -- "$root") == 700 ]] ||
        die 'expected the original owned mode-0700 cache directory'
    exec 9<"$root"
    flock -n 9 && [[ /proc/self/fd/9 -ef $root ]] || die 'cache directory locked or changed'
    local authority=$root/authority
    if [[ $mode == --resume ]]; then
        store_pair "$authority" && read_roster "$authority/placement.v1" "${ports[@]}" ||
            die 'original authority or its four owner ports do not match; preserve this cache'
        existing_owners "$root" || die 'original owner store missing; restore it before resuming'
    fi

    launcher_pid=$BASHPID
    router_pid= router_birth= launching=0 stop_requested=0
    owner_pids=() owner_births=()
    local -a clean=(env -i PATH=/usr/bin:/bin LC_ALL=C)
    ready_dir=$(mktemp -d "${TMPDIR:-/tmp}/forge-disposable-start.XXXXXXXX")
    trap cleanup EXIT
    trap 'on_signal 130' INT
    trap 'on_signal 143' HUP TERM

    if [[ $mode == --new ]]; then
        mkdir -- "$authority"
        for slot in 0 1 2 3; do
            mkdir -- "$root/owner-$slot"
            output=$(timeout -k 2s 20s "${clean[@]}" "$forge" prepare-member "$root/owner-$slot") ||
                die "owner $slot preparation failed; preserve this cache"
            [[ $output =~ ^[0-9a-f]{64}$ && $output =~ [1-9a-f] ]] || die "invalid pin for owner $slot"
            prepared+=("$output")
        done
    fi
    for slot in 0 1 2 3; do
        port=${ports[$slot]}
        launch owner "$port" FORGE_REQUIRE_EXISTING_STORE=1 FORGE_PREFILL_SOURCE=1 \
            "$forge" "$root/owner-$slot" "$port"
    done
    if [[ $mode == --new ]]; then
        timeout -k 2s 20s "${clean[@]}" "$forge" disposable-init "$authority" "${ports[@]}" >&2 ||
            die 'enrollment failed; preserve this cache'
        read_roster "$authority/placement.v1" "${ports[@]}" &&
            [[ $roster_generation == 1 && "${pins[*]}" == "${prepared[*]}" ]] || die 'enrollment differs from prepared owner pins'
    fi
    check_capacity "$forge" "$authority"
    launch router "$base" "$forge" disposable-router "$authority" "$base"
    announce_router "$base" || die 'service exited during startup'

    # If an owner exits during service, the router and surviving owners can
    # continue. The launcher never restarts a child or recreates a store.
    wait "$router_pid" || die 'router exited with an error'
    die 'router exited'
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
