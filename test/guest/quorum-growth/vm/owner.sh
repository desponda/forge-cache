#!/bin/sh
# Isolated guest role, with lifecycle helpers sourced by the sibling voter.sh.
# /data is the assigned ext4 volume. /host is a fresh read-only launcher share.
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin

shared=/host
receipt=/data/.quorum-growth-role
guard=/data/.quorum-growth-lock
pid= born= logger= logger_born= scratch=

fail() { printf 'QUORUM_VM_FAIL role=%s slot=%s %s\n' "${role:-?}" "${slot:-?}" "$*" >&2; exit 1; }
exists() { [ -e "$1" ] || [ -L "$1" ]; }
regular() { [ -f "$1" ] && [ ! -L "$1" ]; }
directory() { [ -d "$1" ] && [ ! -L "$1" ]; }

seconds() {
    IFS=' ' read -r uptime _ </proc/uptime || return 1
    now=${uptime%%.*}
    case "$now" in ''|*[!0-9]*) return 1 ;; esac
    printf '%s\n' "$now"
}

child() {
    { IFS= read -r child_stat <"/proc/$1/stat"; } 2>/dev/null || return 1
    [ "${child_stat%% *}" = "$1" ] || return 1
    set -- ${child_stat##*) }
    [ "$#" -ge 20 ] && [ "$2" = "$$" ] || return 1
    state=$1 birth=${20}
    case "$birth" in ''|*[!0-9]*) return 1 ;; esac
}

live() {
    [ -n "$1" ] && [ -n "$2" ] && child "$1" && [ "$birth" = "$2" ] || return 1
    case "$state" in Z|X|x) return 1 ;; esac
}

exited() {
    exit_end=$(seconds) || return 1
    exit_end=$((exit_end + $3))
    while live "$1" "$2"; do
        [ "$(seconds)" -lt "$exit_end" ] || return 1
        sleep .1
    done
    # Never wait on a currently live process whose identity changed.
    if child "$1"; then
        [ "$birth" = "$2" ] || return 1
    fi
    status=0
    wait "$1" 2>/dev/null || status=$?
}

cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    clean=1
    if [ -n "$pid" ]; then
        if live "$pid" "$born"; then kill -KILL "$pid" 2>/dev/null || :; fi
        exited "$pid" "$born" 2 || clean=0
    fi
    if [ -n "$logger" ]; then
        if live "$logger" "$logger_born"; then kill -KILL "$logger" 2>/dev/null || :; fi
        exited "$logger" "$logger_born" 2 || clean=0
    fi
    if [ "$result" -ne 0 ] && [ -n "$scratch" ]; then
        for file in daemon.log ctl.err; do
            [ ! -s "$scratch/$file" ] || tail -c 2048 "$scratch/$file" >&2 || :
        done
    fi
    if [ "$clean" = 1 ]; then
        [ -z "$scratch" ] || rm -rf -- "$scratch" || result=1
        rmdir "$guard" || result=1
    else
        printf 'QUORUM_VM_FAIL role=%s slot=%s child cleanup timed out\n' "$role" "$slot" >&2
        result=1
    fi
    exit "$result"
}

fresh_volume() (
    set +f
    for entry in /data/* /data/.[!.]* /data/..?* /data/lost+found/* /data/lost+found/.[!.]* /data/lost+found/..?*; do
        if [ "$entry" = /data/lost+found ]; then directory "$entry" || exit 1
        else ! exists "$entry" || exit 1
        fi
    done
)

boot_id() {
    case "$1" in ????????-????-????-????-????????????) ;; *) return 1 ;; esac
    case "$1" in *[!0-9a-f-]*|00000000-0000-0000-0000-000000000000) return 1 ;; esac
    hex=$(printf '%s' "$1" | tr -d -)
    [ "${#hex}" = 32 ]
}

write_receipt() {
    pending=$(mktemp /data/.quorum-growth.XXXXXX)
    printf 'quorum-growth-vm-v1 role=%s slot=%s\nstate=%s\nboot=%s\n' \
        "$role" "$slot" "$1" "$boot" >"$pending"
    mv "$pending" "$receipt"
    timeout -k 1 5 sync || fail 'cannot sync the volume receipt'
}

prepare() {
    started=$(seconds) || fail 'cannot read guest uptime'
    deadline=$((started + 330))
    awk '
        $2 == "/data" {data++; if ($3 == "ext4" && $4 ~ /(^|,)rw(,|$)/) rw++}
        $2 ~ /^\/data\// {bad=1}
        $2 == "/host" {share++; if ($3 == "virtiofs" && $4 ~ /(^|,)ro(,|$)/) shared++}
        END {exit !(data == 1 && rw == 1 && !bad && share == 1 && shared == 1)}
    ' /proc/mounts || fail 'requires dedicated ext4 /data and read-only virtiofs /host'
    ! exists "$shared/stop" ||
        fail 'stale phase marker'
    IFS= read -r boot </proc/sys/kernel/random/boot_id
    boot_id "$boot" || fail 'invalid guest boot ID'
    if [ "$phase" = fresh ]; then
        fresh_volume || fail 'fresh /data is not empty'
    else
        regular "$receipt" && [ "$(wc -c <"$receipt")" -le 128 ] ||
            fail 'missing or oversized volume receipt'
        {
            IFS= read -r layout && IFS= read -r completed && IFS= read -r previous ||
                fail 'invalid volume receipt'
            if IFS= read -r extra || [ -n "${extra-}" ]; then fail 'extra volume receipt data'; fi
        } <"$receipt"
        [ "$layout" = "quorum-growth-vm-v1 role=$role slot=$slot" ] &&
            [ "$completed" = state=complete ] || fail 'wrong slot or incomplete prior phase'
        case "$previous" in boot=*) previous=${previous#boot=} ;; *) fail 'missing prior boot ID' ;; esac
        boot_id "$previous" && [ "$previous" != "$boot" ] || fail 'reopen requires a new boot'
        if regular "$shared/outage-mode"; then
            printf 'OUTAGE_DISK role=%s slot=%s previous=%s\n' "$role" "$slot" "$previous"
        fi
    fi
    mkdir "$guard" || fail 'volume already has an active or unresolved run'
    trap cleanup EXIT
    trap 'fail "received a termination signal"' HUP INT TERM
    scratch=$(mktemp -d /run/quorum-growth.XXXXXX)
}

check_routes() {
    routes4=$(ip -4 route show) && routes6=$(ip -6 route show) ||
        fail 'cannot inspect guest routes'
    printf '%s\n' "$routes4" | awk -v subnet="$subnet" '
        NF == 0 {next}
        $0 ~ /(^|[[:space:]])via([[:space:]]|$)/ {bad=1}
        $1 == subnet || $1 == "127.0.0.0/8" {next}
        {bad=1}
        END {exit bad}' || fail 'unexpected IPv4 route'
    printf '%s\n' "$routes6" | awk '
        NF == 0 {next}
        $0 ~ /(^|[[:space:]])via([[:space:]]|$)/ {bad=1}
        $1 == "fe80::/64" || $1 == "::1" || $1 == "::1/128" {next}
        {bad=1}
        END {exit bad}' || fail 'unexpected IPv6 route'
}

configure_link() {
    [ -d /sys/class/net/eth0 ] || fail 'missing eth0'
    (
        set +f
        for nic in /sys/class/net/*; do
            case "${nic##*/}" in lo|eth0) ;; *) exit 1 ;; esac
        done
    ) || fail 'unexpected guest NIC'
    check_routes
    addresses=$(ip -4 addr show)
    present=$(printf '%s\n' "$addresses" | awk -v address="$address/$prefix" '
        $1 == "inet" && $2 == address && $NF == "eth0" {owned++; next}
        $1 == "inet" && $2 != "127.0.0.1/8" {bad=1}
        END {if (bad || owned > 1) exit 1; print owned+0}') || fail 'unexpected guest address'
    ip link set lo up
    ip link set eth0 up
    [ "$present" = 1 ] || ip addr add "$address/$prefix" dev eth0
    check_routes
}

start_daemon() {
    fifo=$scratch/log.pipe
    mkfifo "$fifo"
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    : >"$scratch/daemon.log"
    # Write each captured byte as it arrives so a small readiness line is
    # visible even when the daemon has not flushed a full utility buffer.
    # Keep the 8 KiB workload limit. A closing voter can continue
    # logging failed leader transfers after its peers have stopped.
    capture=8193
    if [ "$role" = voter ]; then capture=$((capture + 16384)); fi
    (dd bs=1 count="$capture" of="$scratch/daemon.log" 2>/dev/null; exec cat >/dev/null) <"$fifo" &
    logger=$!
    if child "$logger"; then logger_born=$birth; fi
    env -i LC_ALL=C TMPDIR=/run "$@" >"$fifo" 2>&1 &
    pid=$!
    if child "$pid"; then born=$birth; fi
    trap 'fail "received a termination signal"' HUP INT TERM
    [ "$interrupted" = 0 ] || fail 'interrupted during child registration'
    live "$pid" "$born" || fail 'daemon exited during startup'
    live "$logger" "$logger_born" || fail 'log reader exited during startup'
}

budget() {
    live "$pid" "$born" || fail 'daemon exited unexpectedly'
    [ "$(seconds)" -lt "$deadline" ] || fail 'phase time budget exhausted'
    [ "$(wc -c <"$scratch/daemon.log")" -le 8192 ] || fail 'daemon log exceeded 8 KiB'
}

ready_and_wait() {
    budget
    ! exists "$shared/stop" || fail 'stop arrived before readiness'
    # The launcher observes this on the console. Guests cannot change
    # the executable image or another machine's readiness evidence.
    printf '%s_READY slot=%s phase=%s boot=%s endpoint=%s\n' "$label" "$slot" "$phase" "$boot" "$endpoint"
    while :; do
        budget
        regular "$shared/stop" && break
        ! exists "$shared/stop" || fail 'invalid stop marker'
        sleep .2
    done
}

stop_daemon() {
    live "$pid" "$born" || fail 'daemon exited before requested stop'
    before_stop=$(wc -c <"$scratch/daemon.log")
    [ "$before_stop" -le 8192 ] || fail 'daemon log exceeded 8 KiB before shutdown'
    kill -TERM "$pid" || fail 'cannot send SIGTERM'
    exited "$pid" "$born" 18 || fail 'daemon did not exit after SIGTERM'
    daemon_status=$status
    pid=
    exited "$logger" "$logger_born" 2 || fail 'daemon log reader did not drain'
    logger=
    [ "$status" = 0 ] || fail 'daemon log reader failed'
    total=$(wc -c <"$scratch/daemon.log")
    if [ "$role" = voter ]; then
        [ "$((total - before_stop))" -le 16384 ] || fail 'voter shutdown log exceeded 16 KiB'
    else
        [ "$total" -le 8192 ] || fail 'owner log exceeded 8 KiB'
    fi
    printf '%s_LOG slot=%s active_bytes=%s shutdown_bytes=%s\n' \
        "$label" "$slot" "$before_stop" "$((total - before_stop))"
    case "$role:$daemon_status" in owner:0|voter:0|voter:143) ;; *)
        fail "daemon exit $daemon_status after SIGTERM" ;;
    esac
    write_receipt complete
    printf '%s_COMPLETE slot=%s phase=%s boot=%s status=%s\n' \
        "$label" "$slot" "$phase" "$boot" "$daemon_status"
}

# A second daemon on the same boot must use the strict reopen path.
# Keep the original running receipt until final shutdown.
run_role() {
    action=$1
    case "$role:$slot:$phase" in
        owner:6:fresh|voter:3:fresh)
            if exists "$shared/outage-mode"; then
                regular "$shared/outage-mode" && [ ! -s "$shared/outage-mode" ] ||
                    fail 'invalid outage mode marker'
                . "$shared/outage.sh"
                outage_arm
            fi
            ;;
    esac
    write_receipt running
    "$action" "$phase"
    if [ "${outage_state-}" = armed ]; then
        outage_ready_and_wait "$action"
    else
        ready_and_wait
    fi
    stop_daemon
}

start_owner() {
    if [ "$1" = fresh ]; then
        existing=0
        mkdir /data/store
    else
        existing=1
        directory /data/store && regular /data/store/index.v1.redb &&
            [ -s /data/store/index.v1.redb ] && regular /data/store/payload.v1.seg ||
            fail 'strict reopen requires the original owner index and segment'
    fi
    local_verify=0
    if [ -f /host/traffic-plan ] && [ "$slot" -ge 4 ]; then
        # Keep the receiver binary and settings identical across both arms.
        local_verify=1
    fi
    start_daemon FORGE_REQUIRE_EXISTING_STORE="$existing" FORGE_PREFILL_SOURCE=1 \
        FORGE_LOCAL_VERIFY="$local_verify" \
        FORGE_MAX_BYTES=67108864 FORGE_MAX_OBJECTS=1024 FORGE_MAX_PARTS=4096 \
        /host/forge-service guest-owner /data/store "$port"
    listen_end=$(( $(seconds) + 20 ))
    until grep -Fxq "$endpoint" "$scratch/daemon.log"; do
        budget
        [ "$(seconds)" -lt "$listen_end" ] || fail 'owner readiness deadline'
        sleep .1
    done
}

owner_main() {
    role=owner label=OWNER
    [ "$#" = 2 ] || fail 'usage: sh owner.sh SLOT fresh|reopen'
    slot=$1 phase=$2
    case "$slot" in [1-6]) ;; *) fail 'owner slot must be 1..6' ;; esac
    case "$phase" in fresh|reopen) ;; *) fail 'invalid phase' ;; esac
    address=192.0.2.$((2 + 4*(slot-1)))
    subnet=192.0.2.$((4*(slot-1)))/30 prefix=30
    port=$((19100 + slot))
    endpoint=$address:$port
    [ -x /host/forge-service ] || fail 'missing /host/forge-service'
    prepare
    configure_link
    run_role start_owner
}

case "${0##*/}" in
    voter.sh) ;; # Source the lifecycle helpers only.
    *) owner_main "$@" ;;
esac
