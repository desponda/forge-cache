#!/bin/sh
# Run with no arguments on the cold-boot control guest, after the launcher
# observes six owner and three voter ready markers. The launcher owns their
# shutdown and may publish /host/stop after our terminal success line.
# The control guest's links and retained ext4 /data are already configured.
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin

fail() { printf 'QUORUM_GROWTH_REOPEN_FAIL %s\n' "$*" >&2; exit 1; }
config=/data/catalog.conf
a=18101 b=18102
case "$#:${1-}" in
    0:|1:guest-batch-first|1:guest-stream-first) ;;
    *) fail 'usage: sh reopen.sh [guest-batch-first|guest-stream-first]' ;;
esac
ack_env= pooled=0
# Pin the independent oracle to the selected fixture, never to observed totals.
first=0 last=255 count=256 moved=128 routes=512 copies=768
routed_bytes=67108864 direct_bytes=100663296
if [ -e /host/outage-mode ] || [ -L /host/outage-mode ]; then
    [ -f /host/outage-mode ] && [ ! -L /host/outage-mode ] && [ ! -s /host/outage-mode ] ||
        fail 'invalid /host/outage-mode'
    [ -f /host/settings ] && [ ! -L /host/settings ] &&
        [ "$(wc -c </host/settings)" -eq 7 ] && [ "$(cat /host/settings)" = reopen ] ||
        fail 'outage verification requires the reopen phase'
    ack_env=FORGE_MIRROR_ACKS=2
    # ID 255 plus eight writes during the combined outage. Each blob is 128 KiB.
    first=255 last=263 count=9 moved=7 routes=18 copies=27
    routed_bytes=2359296 direct_bytes=3538944
fi
if [ -e /host/pooled-mode ] || [ -L /host/pooled-mode ]; then
    [ -n "$ack_env" ] && [ "$#" -eq 0 ] && [ -f /host/pooled-mode ] &&
        [ ! -L /host/pooled-mode ] && [ ! -s /host/pooled-mode ] || fail 'invalid /host/pooled-mode'
    pooled=1 a=19000 b=19000
fi
awk '$2 == "/data" {count++; if ($3 == "ext4") ext4++}
     END {exit !(count == 1 && ext4 == 1)}' /proc/mounts ||
    fail 'expected the retained ext4 control volume at /data'
[ -f "$config" ] && [ ! -L "$config" ] && [ "$(wc -c <"$config")" -eq 205 ] ||
    fail 'missing original one-group catalog configuration'
for tool in forge-service quorum-growth-probe etcdctl; do
    [ -f "/host/$tool" ] && [ -x "/host/$tool" ] || fail "missing /host/$tool"
done
IFS= read -r boot </proc/sys/kernel/random/boot_id
case "$boot" in ????????-????-????-????-????????????) ;; *) fail 'missing current boot identity' ;; esac
case "$boot" in *[!0-9a-f-]*|00000000-0000-0000-0000-000000000000) fail 'invalid current boot identity' ;; esac
fingerprint() {
    hash=$(sha256sum "$config") || return 1
    printf '%s\n' "${hash%% *}"
}
config_before=$(fingerprint) || fail 'cannot hash the persisted configuration'

scratch=$(mktemp -d /run/quorum-growth-reopen.XXXXXX)
pa= pb= ba= bb=
child() {
    { IFS= read -r fields <"/proc/$1/stat"; } 2>/dev/null || return 1
    [ "${fields%% *}" = "$1" ] || return 1
    set -- ${fields##*) }
    [ "$#" -ge 20 ] && [ "$2" = "$$" ] || return 1
    state=$1 birth=${20}
    case "$birth" in ''|*[!0-9]*) return 1 ;; esac
}
live() {
    [ -n "$1" ] && [ -n "$2" ] && child "$1" && [ "$birth" = "$2" ] || return 1
    case "$state" in X|x|Z) return 1 ;; esac
}
collect() {
    tries=0
    while live "$1" "$2"; do
        [ "$tries" -lt "$3" ] || return 1
        tries=$((tries+1))
        sleep .1
    done
    if child "$1"; then [ "$birth" = "$2" ] || return 1; fi
    status=0
    wait "$1" 2>/dev/null || status=$?
}
cleanup() {
    result=$?
    trap - EXIT
    trap '' HUP INT TERM
    if live "$pa" "$ba"; then kill -KILL "$pa" 2>/dev/null || :; fi
    if live "$pb" "$bb"; then kill -KILL "$pb" 2>/dev/null || :; fi
    if [ -n "$pa" ]; then collect "$pa" "$ba" 20 || result=1; fi
    if [ -n "$pb" ]; then collect "$pb" "$bb" 20 || result=1; fi
    if [ "$result" -ne 0 ]; then
        set +f
        for log in "$scratch"/router-*.out "$scratch"/*.err; do
            [ -s "$log" ] || continue
            printf '%s\n' "${log##*/}" >&2
            tail -c 1024 "$log" >&2 || :
        done
    fi
    rm -rf -- "$scratch" || result=1
    exit "$result"
}
trap cleanup EXIT
trap 'fail "received a termination signal"' HUP INT TERM

capture() (
    name=$1 limit=$2
    shift 2
    ulimit -f 16
    exec timeout -k 2 "$limit" env -i LC_ALL=C PATH="$PATH" TMPDIR=/run "$@" \
        >"$scratch/$name.out" 2>"$scratch/$name.err"
)
one_json() {
    awk 'NR != 1 || $0 !~ /^\{.*\}$/ {bad=1} END {exit !(NR == 1 && !bad)}' "$1"
}
check_fields() {
    file=$1
    shift
    one_json "$file" || return 1
    for expected in "$@"; do
        grep -Eq "$expected" "$file" || return 1
    done
}
status_revision() {
    capture "$1" 15 env ${ack_env:+"$ack_env"} /host/forge-service guest-quorum-status "$config" ||
        fail 'guest catalog status failed'
    report=$scratch/$1.out
    check_fields "$report" '"state":"active"[,}]' '"generation":2[,}]' \
        '"groups":\[\[19101,19102,19103\],\[19104,19105,19106\]\][,}]' \
        "\"objects\":$count[,}]" "\"actions\":$count[,}]" '"worker_revision":null[,}]' \
        '"destination":null[,}]' ||
        fail "catalog is not the expected committed two-group layout with $count objects and actions"
    if [ -n "$ack_env" ]; then
        check_fields "$report" '"acks":2[,}]' '"aborts":0[,}]' '"repairs":0[,}]' '"weight":null[,}]' ||
            fail 'invalid combined-outage catalog status'
    fi
    awk '{
        pattern = "\"revision\":[1-9][0-9]*[,}]"
        if (!match($0, pattern)) exit 1
        rev = substr($0, RSTART+11, RLENGTH-12)
        if (substr($0,RSTART+RLENGTH) ~ pattern) exit 1
        print rev
    }' "$report" || fail 'invalid published route revision'
}

# Read the same linearizable CONFIG revision as guest-quorum-status. Its
# committed route envelope carries the published weight and all six pins.
route_pins() {
    capture route 10 /host/etcdctl --endpoints=http://198.51.100.2:19201 \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get /forge/v1/config --consistency=l --limit=2 || fail 'cannot read committed CONFIG'
    one_json "$scratch/route.out" || fail 'invalid CONFIG response'
    encoded=$(awk -v revision="$1" '
        /"count":[[:space:]]*1[,}]/ && !/"more":[[:space:]]*true/ {
            rev = "\"mod_revision\"[[:space:]]*:[[:space:]]*" revision "[,}]"
            val = "\"value\"[[:space:]]*:[[:space:]]*\"[A-Za-z0-9+/=]+\""
            if (!match($0, rev) || substr($0,RSTART+RLENGTH) ~ /"mod_revision"/ ||
                !match($0, val) || substr($0,RSTART+RLENGTH) ~ /"value"/) exit 1
            data = substr($0,RSTART,RLENGTH)
            sub(/^[^:]*:[[:space:]]*"/, "", data)
            sub(/"$/, "", data)
            print data
            found=1
        }
        END {if (!found) exit 1}' "$scratch/route.out") || fail 'CONFIG revision or value disagrees with status'
    printf '%s' "$encoded" | base64 -d >"$scratch/route.bin" || fail 'invalid CONFIG encoding'
    [ "$(wc -c <"$scratch/route.bin")" -eq 358 ] || fail 'invalid committed CONFIG length'
    {
        od -An -v -tx1 "$config" | tr -d ' \n'
        printf '\n'
        od -An -v -tx1 "$scratch/route.bin" | tr -d ' \n'
        printf '\n'
    } | awk -v config_hash="$config_before" '
        function at(n, len) {return substr($0,2*n+1,2*len)}
        NR == 1 {
            if (length($0) != 410) exit 1
            for (i=0;i<3;i++) old[i]=at(73+34*i,32)
        }
        NR == 2 {
            if (length($0) != 716 || at(0,24) != "666f7267652d636174616c6f672d726f757465732d763100" ||
                at(24,32) != config_hash || at(56,4) != "02010000" ||
                at(60,8) != "0000000000000000" ||
                at(68,17) != "666f7267652d6d656d626572732d763200" ||
                at(85,8) != "0200000000000000" || at(93,1) != "01" ||
                at(94,8) != "a04aa14aa24a0100") exit 1
            for (i=0;i<6;i++) {
                pin=at(102+i*32,32)
                if (pin !~ /[1-9a-f]/ || seen[pin]++ || (i<3 && old[i] != pin)) exit 1
                printf "\"%s\"%s", pin, (i%3 == 2 ? "\n" : ",")
            }
            print at(326,32)
            valid=1
        }
        END {if (NR != 2 || !valid) exit 1}' >"$scratch/pins" ||
        fail 'CONFIG owner pins, bootstrap fingerprint, or published weight disagree'
    digest=$(head -c 326 "$scratch/route.bin" | sha256sum)
    [ "${digest%% *}" = "$(tail -n 1 "$scratch/pins")" ] || fail 'CONFIG checksum mismatch'
}

start_router() {
    port=$1
    interrupted=0
    trap 'interrupted=1' HUP INT TERM
    # Routers open the retained configuration read-only and have no local
    # store files. The size limit bounds their console capture.
    (
        ulimit -f 32
        if [ "$pooled" = 1 ]; then
            exec env -i LC_ALL=C PATH="$PATH" TMPDIR=/run "$ack_env" FORGE_FRONTEND_RAM_BYTES=33554432 \
                FORGE_FRONTEND_RAM_ADMISSION=second-hit /host/forge-service guest-quorum-pool "$config" "$port"
        fi
        exec env -i LC_ALL=C PATH="$PATH" TMPDIR=/run ${ack_env:+"$ack_env"} \
            /host/forge-service guest-quorum-router "$config" "$port"
    ) >"$scratch/router-$port.out" 2>&1 &
    launched=$! started=
    if child "$launched"; then started=$birth; fi
    if [ "$port" = "$a" ]; then pa=$launched ba=$started; else pb=$launched bb=$started; fi
    trap 'fail "received a termination signal"' HUP INT TERM
    [ "$interrupted" = 0 ] || fail 'interrupted during router startup'
    polls=0 cap=200
    if [ "$pooled" = 1 ]; then cap=320; fi
    while live "$launched" "$started" && [ "$polls" -lt "$cap" ]; do
        if grep -Fxq "127.0.0.1:$port" "$scratch/router-$port.out"; then
            live "$launched" "$started" || break
            return
        fi
        polls=$((polls+1))
        sleep .1
    done
    fail "router $port did not become ready"
}
routers_alive() {
    live "$pa" "$ba" && { [ "$pooled" = 1 ] || live "$pb" "$bb"; } || fail 'a router exited before verification finished'
}

if [ "$#" -eq 1 ]; then
    [ -n "$ack_env" ] || fail 'pending-loss reopen requires outage witnesses'
    . /host/reopen-pending.sh
    reopen_pending "$1"
    exit 0
fi

revision=$(status_revision status-before)
route_pins "$revision"
if [ -n "$ack_env" ]; then cp "$scratch/route.bin" "$scratch/route-before.bin"; fi
start_router "$a"
if [ "$pooled" = 1 ]; then
    capture routed 90 /host/quorum-growth-probe guest-pool verify "$first" "$count" ||
        fail 'pooled CAS, write status, or action readback failed'
else
    start_router "$b"
    capture routed 90 /host/quorum-growth-probe verify "$a" "$b" "$first" "$count" ||
        fail 'routed CAS, write status, or action readback failed'
fi
routers_alive
check_fields "$scratch/routed.out" '"schema":"forge-quorum-growth-probe-v1"[,}]' \
    '"event":"summary"[,}]' '"mode":"verify"[,}]' "\"first\":$first[,}]" "\"count\":$count[,}]" \
    "\"ports\":\\[$a,$b\\][,}]" "\"verified_items\":$count[,}]" \
    "\"verified_routes\":$routes[,}]" "\"verified_bytes\":$routed_bytes[,}]" '"passed":true[,}]' ||
    fail 'invalid routed verification receipt'

capture direct 90 /host/quorum-growth-probe guest-direct 1 "$first" "$count" ||
    fail 'direct owner readback failed'
routers_alive
# Direct verification reads the assigned triple for each digest. Historical
# copies cannot satisfy it.
check_fields "$scratch/direct.out" '"schema":"forge-quorum-growth-probe-v1"[,}]' \
    '"event":"summary"[,}]' '"mode":"guest-direct"[,}]' "\"first\":$first[,}]" "\"last\":$last[,}]" \
    '"weight":1[,}]' "\"count\":$count[,}]" "\"verified_items\":$count[,}]" "\"verified_copies\":$copies[,}]" \
    "\"verified_bytes\":$direct_bytes[,}]" "\"moved_items\":$moved[,}]" '"passed":true[,}]' \
    '"old_ports":\[19101,19102,19103\][,}]' '"new_ports":\[19104,19105,19106\][,}]' ||
    fail 'invalid direct verification receipt'
grep -Fq "\"old_owner_ids\":[$(head -n 1 "$scratch/pins")]" "$scratch/direct.out" &&
    grep -Fq "\"new_owner_ids\":[$(sed -n '2p' "$scratch/pins")]" "$scratch/direct.out" ||
    fail 'direct receipts disagree with the published owner identities'

[ "$(status_revision status-after)" = "$revision" ] &&
    cmp -s "$scratch/status-before.out" "$scratch/status-after.out" ||
    fail 'catalog changed during cold verification'
if [ -n "$ack_env" ]; then
    route_pins "$revision"
    cmp -s "$scratch/route-before.bin" "$scratch/route.bin" ||
        fail 'committed CONFIG changed during cold verification'
fi
[ "$(fingerprint)" = "$config_before" ] || fail 'persisted configuration changed during verification'
routers_alive
kill -TERM "$pa" && { [ "$pooled" = 1 ] || kill -TERM "$pb"; } || fail 'cannot request router shutdown'
polls=0 cap=320
if [ "$pooled" = 1 ]; then cap=360; fi
while live "$pa" "$ba" || live "$pb" "$bb"; do
    [ "$polls" -lt "$cap" ] || fail 'router shutdown deadline'
    polls=$((polls+1))
    sleep .1
done
collect "$pa" "$ba" 0 || fail "cannot collect router $a exit"
pa=
[ "$status" -eq 0 ] || fail "router $a exited $status after SIGTERM"
if [ "$pooled" = 0 ]; then
    collect "$pb" "$bb" 0 || fail "cannot collect router $b exit"
    pb=
    [ "$status" -eq 0 ] || fail "router $b exited $status after SIGTERM"
fi

cat "$scratch/status-before.out" "$scratch/routed.out" "$scratch/direct.out"
rm -rf -- "$scratch" || fail 'cannot remove verification scratch'
trap - EXIT HUP INT TERM
printf 'QUORUM_GROWTH_REOPEN_COMPLETE boot=%s config_sha256=%s catalog_revision=%s verified=%s routes=%s copies=%s moved=%s\n' \
    "$boot" "$config_before" "$revision" "$count" "$routes" "$copies" "$moved"
