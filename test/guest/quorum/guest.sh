#!/bin/sh
# Entrypoint for the disposable seven-guest quorum fixture.
set -efu
umask 077
export LC_ALL=C
export PATH=/bin:/sbin:/usr/bin:/usr/sbin:/host

fail() { printf 'QUORUM_GUEST_FAIL id=%s %s\n' "${id:-?}" "$*" >&2; exit 1; }
bounded() { timeout -k 2 "$@"; }

check_launcher_signals() {
    for flag in go down1 stopped1 down2 stopped2 restore restored stop_owner owner_stopped restart_owner owner_restored finish; do
        [ ! -e "/host/$flag" ] && [ ! -L "/host/$flag" ] || fail "stale launcher signal $flag"
    done
}

boot_id() {
    case "$1" in ????????-????-????-????-????????????) ;; *) return 1 ;; esac
    case "$1" in *[!0-9a-f-]*|00000000-0000-0000-0000-000000000000) return 1 ;; esac
    hex=$(printf '%s' "$1" | tr -d -)
    [ "${#hex}" = 32 ]
}

routes() {
    routes4=$(ip -4 route show) && routes6=$(ip -6 route show) || fail 'cannot inspect guest routes'
    printf '%s\n' "$routes4" | awk -v guest="$id" '
        NF == 0 {next}
        /(^|[[:space:]])via([[:space:]]|$)/ {bad=1}
        guest == 1 && ($1 ~ /^192\.0\.2\.(0|4|8)\/30$/ || $1 == "198.51.100.0/24") {next}
        guest >= 2 && guest <= 4 && $1 == sprintf("192.0.2.%d/30", 4*(guest-2)) {next}
        guest >= 5 && $1 == "198.51.100.0/24" {next}
        $1 == "127.0.0.0/8" {next}
        {bad=1}
        END {exit bad}' || fail 'unexpected IPv4 route'
    printf '%s\n' "$routes6" | awk '
        NF == 0 {next}
        /(^|[[:space:]])via([[:space:]]|$)/ {bad=1}
        $1 == "fe80::/64" || $1 == "::1" || $1 == "::1/128" {next}
        {bad=1}
        END {exit bad}' || fail 'unexpected IPv6 route'
}

configure_links() {
    count=0
    router_nics=
    set +f
    for net in /sys/class/net/eth*; do
        [ -d "$net" ] && IFS= read -r mac <"$net/address" || fail 'missing lab NIC'
        eth=${net##*/}
        case "${mac##*:}" in [0-9a-f][0-9a-f]) ;; *) fail 'invalid NIC index';; esac
        ip link set "$eth" up
        case "$id:${mac##*:}" in
            1:00)
                for octet in 1 5 9; do ip addr add "192.0.2.$octet/30" dev "$eth"; done
                router_nics=${router_nics}0 ;;
            1:*)
                ip addr add 198.51.100.1/24 dev "$eth"
                router_nics=${router_nics}1 ;;
            [234]:*) ip addr add "192.0.2.$((2+4*(id-2)))/30" dev "$eth" ;;
            [567]:*) ip addr add "198.51.100.$((id-3))/24" dev "$eth" ;;
        esac
        count=$((count + 1))
    done
    set -f
    case "$id:$count:$router_nics" in 1:2:01|1:2:10|[2-7]:1:) ;; *) fail 'wrong NIC roster';; esac
    ip link set lo up
    routes
    # Match the evidence reader's IPv4 stanza, including interface order.
    # Keep each original line for serial output once the stanza validates.
    addresses=$(ip -4 addr show)
    reported=$(printf '%s\n' "$addresses" | awk '$1 == "inet" {sub(/^[[:space:]]*/, ""); print}')
    case "$id" in
        1) links=$(printf 'inet 192.0.2.%s/30 scope global eth0\n' 1 5 9
                   printf 'inet 198.51.100.1/24 scope global eth1\n') ;;
        [234]) links=$(printf 'inet 192.0.2.%s/30 scope global eth0' "$((2+4*(id-2)))") ;;
        [567]) links=$(printf 'inet 198.51.100.%s/24 scope global eth0' "$((id-3))") ;;
    esac
    expected=$(printf 'inet 127.0.0.1/8 scope host lo\n%s' "$links")
    [ "$reported" = "$expected" ] || fail 'unexpected IPv4 address roster or interface order'
    ipv6=$(ip -6 addr show)
    printf '%s\n' "$ipv6" | awk '
        $1 == "inet6" && $2 != "::1/128" && $2 !~ /^fe[89ab][0-9a-f]:/ {bad=1}
        END {exit bad}' || fail 'unexpected IPv6 address'
}

mount_data() {
    bounded 15 mount -t ext4 -o "$1,noatime" /dev/vda /data
    mounted=1
    mode=${1%%,*}
    awk -v mode="$mode" '
        $2 ~ /^\/data\// {bad=1}
        $2 == "/data" {
            total++
            if ($1 == "/dev/vda" && $3 == "ext4" &&
                $4 ~ ("(^|,)" mode "(,|$)") && $4 ~ /(^|,)noatime(,|$)/) correct++
        }
        END {exit !(total == 1 && correct == 1 && !bad)}' /proc/mounts ||
        fail 'expected the private /dev/vda ext4 mount'
}

unmount_data() {
    bounded 15 umount /data || fail 'cannot unmount the guest volume'
    mounted=0
}

directory() { [ -d "$1" ] && [ ! -L "$1" ]; }
payload() { [ -f "$1" ] && [ ! -L "$1" ] && [ -s "$1" ]; }

check_volume() {
    if [ "$phase" = fresh ]; then
        set +f
        for entry in /data/* /data/.[!.]* /data/..?*; do
            [ "$entry" != /data/lost+found ] || { directory "$entry" || fail 'invalid lost+found'; continue; }
            [ ! -e "$entry" ] && [ ! -L "$entry" ] || fail 'fresh volume is not empty'
        done
        set -f
        return
    fi
    payload "$identity" || fail 'missing durable volume receipt'
    [ "$(wc -c <"$identity")" -le 128 ] || fail 'oversized volume receipt'
    {
        IFS= read -r layout && IFS= read -r state && IFS= read -r last || fail 'invalid volume receipt'
        if IFS= read -r extra || [ -n "${extra-}" ]; then fail 'extra volume receipt data'; fi
    } <"$identity"
    [ "$layout" = "quorum-guest-v1 id=$id role=$role slot=$slot" ] &&
        [ "$state" = state=complete ] || fail 'wrong slot or incomplete prior phase'
    case "$last" in boot=*) previous=${last#boot=} ;; *) fail 'missing volume boot identity' ;; esac
    boot_id "$previous" && [ "$previous" != "$boot" ] || fail 'expected a fresh boot of the retained volume'
    case "$role" in
        router)
            payload /data/quorum.conf && payload /data/initial &&
                bounded 5 cmp -s /data/initial /data/quorum.conf || fail 'missing or changed router configuration' ;;
        owner)
            directory /data/store && payload /data/store/index.v1.redb &&
                payload /data/store/payload.v1.seg || fail 'missing existing owner payload or index' ;;
        voter)
            for entry in /data/etcd /data/etcd/member /data/etcd/member/snap /data/etcd/member/wal; do
                directory "$entry" || fail 'missing existing voter directory'
            done
            payload /data/etcd/member/snap/db && payload /data/quorum-voter.identity ||
                fail 'missing existing voter backend or member receipt'
            [ ! -e /data/.quorum-voter-lock ] && [ ! -L /data/.quorum-voter-lock ] ||
                fail 'voter has an unresolved lock'
            [ "$(wc -c </data/quorum-voter.identity)" -le 256 ] &&
                awk -v expected="slot=$slot" 'END {exit !(NR == 5 && $0 == expected)}' /data/quorum-voter.identity ||
                fail 'voter member receipt has the wrong slot'
            set +f
            wal_found=0
            for wal in /data/etcd/member/wal/*.wal; do
                if payload "$wal"; then wal_found=1; break; fi
            done
            set -f
            [ "$wal_found" = 1 ] || fail 'missing existing voter WAL' ;;
    esac
}

write_identity() {
    receipt=$(mktemp /data/.quorum-guest.XXXXXX)
    printf 'quorum-guest-v1 id=%s role=%s slot=%s\nstate=%s\nboot=%s\n' \
        "$id" "$role" "$slot" "$1" "$boot" >"$receipt"
    mv "$receipt" "$identity"
    bounded 20 sync || fail 'cannot sync the volume receipt'
}

cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    if [ -n "$child" ]; then
        kill -TERM "$child" 2>/dev/null || :
        wait "$child" 2>/dev/null || :
    fi
    if [ "$mounted" = 1 ]; then bounded 15 umount /data || result=1; fi
    rmdir "$guard" || result=1
    exit "$result"
}

[ "$#" = 0 ] || fail 'run.sh takes no arguments'
[ "$(id -u)" = 0 ] || fail 'requires the initrd root account'
IFS= read -r cmdline </proc/cmdline
id= groups=
for arg in $cmdline; do
    case "$arg" in
        forgeid=[1-7]) [ -z "$id" ] || fail 'repeated forgeid'; id=${arg#*=} ;;
        forgegroups=2) [ -z "$groups" ] || fail 'repeated forgegroups'; groups=2 ;;
        forgeid=*|forgegroups=*) fail 'invalid lab boot argument' ;;
    esac
done
case "$id" in
    1) role=router slot=1; tools='forge-service quorum-probe quorum-audit etcdctl' ;;
    [234]) role=owner slot=$((id-1)); tools='forge-service quorum-probe' ;;
    [567]) role=voter slot=$((id-4)); tools='etcd etcdctl' ;;
    *) fail 'requires forgeid=1..7' ;;
esac
boot=$(cat /proc/sys/kernel/random/boot_id)
boot_id "$boot" || fail 'invalid guest boot ID'
awk '$2=="/host" {total++; if ($4 ~ /(^|,)ro(,|$)/) ro++}
     END {exit !(total==1 && ro==1)}' /proc/mounts || fail 'expected read-only /host'
payload /host/settings && [ "$(wc -c </host/settings)" -le 8 ] || fail 'invalid phase settings'
{
    IFS= read -r phase || fail 'settings need one newline-terminated phase'
    if IFS= read -r extra || [ -n "${extra-}" ]; then fail 'extra phase settings'; fi
} </host/settings
case "$phase" in fresh|reopen) ;; *) fail 'expected fresh or reopen';; esac
check_launcher_signals
[ -f "/host/$role.sh" ] && [ -r "/host/$role.sh" ] || fail "missing $role.sh"
for tool in $tools; do [ -f "/host/$tool" ] && [ -x "/host/$tool" ] || fail "missing $tool"; done

guard=/tmp/.forge-quorum-entry
mkdir "$guard" || fail 'another guest entrypoint is active or unresolved'
mounted=0 child= identity=/data/.quorum-guest.identity
trap cleanup EXIT
trap 'fail "received a termination signal"' HUP INT TERM

for module in virtio_blk virtio_net ext4; do bounded 10 modprobe "$module"; done
routes
configure_links
awk '$2=="/data" || $2 ~ /^\/data\// {bad=1} END {exit bad}' /proc/mounts ||
    fail '/data is already mounted'
[ -b /dev/vda ] && [ ! -L /dev/vda ] || fail 'expected the assigned virtio block device'
mkdir -p /data
directory /data || fail 'invalid mount point'
mount_data ro,noload
check_volume
unmount_data
mount_data rw
check_volume
write_identity running

# The router's existing boot line gates go. Refuse flags that appeared
# during setup before announcing the router to the launcher.
if [ "$role" = router ]; then check_launcher_signals; fi
printf 'id=%s groups=2 boot=%s\n' "$id" "$boot"
printf '%s\n' "$addresses" | grep 'inet '
if [ "$role" = router ]; then set -- "$phase"; else set -- "$slot" "$phase"; fi
timeout -k 5 300 env -i PATH="/host:$PATH" LC_ALL=C sh "/host/$role.sh" "$@" &
child=$!
status=0
wait "$child" || status=$?
child=
[ "$status" = 0 ] || fail "$role exited with status $status"
write_identity complete
unmount_data
